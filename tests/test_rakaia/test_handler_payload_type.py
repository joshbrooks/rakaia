"""A handler that declares a dataclass is given one, and edits to it are drift (ADR 0011)."""

from __future__ import annotations

import itertools
import json
import textwrap
from dataclasses import dataclass, make_dataclass, replace
from decimal import Decimal
from enum import StrEnum

import pytest

from rakaia import (
    CollectingExecutor,
    HandlerDriftError,
    HandlerOverlapError,
    HandlerRegistry,
    ImpureHandlerWarning,
    InMemoryOutcomeStore,
    PayloadMismatchError,
    StreamMessage,
    StreamStore,
    UpcasterRegistry,
    Upsert,
    consume,
    register_handler,
    register_simple,
    register_upcaster,
    replay,
    replay_messages,
)
from rakaia.source_hash import hash_function_source


class Status(StrEnum):
    PAID = "PAID"


@dataclass(frozen=True)
class OrderPlaced:
    order_id: str
    status: Status
    total: Decimal


@dataclass(frozen=True)
class OrderPlacedV1:
    order_id: str


@dataclass(frozen=True)
class Node:
    next: Node | None


@pytest.fixture
def registry() -> HandlerRegistry:
    return HandlerRegistry()


def stream(*events: dict) -> StreamStore:
    store = StreamStore()
    store.create("orders", content_type="application/json")
    for event in events:
        store.append("orders", json.dumps(event).encode())
    return store


def run(store, registry, **kwargs):
    executor = CollectingExecutor()
    replay(store, "orders", executor, handler_registry=registry, **kwargs)
    return executor.effects


PLACED = {"kind": "placed", "order_id": "a", "status": "PAID", "total": "1.50"}


def test_the_handler_is_given_the_class_at_every_stage(registry):
    seen = []

    @register_simple("now", "orders", registry=registry, payload_type=OrderPlaced)
    def now(event: OrderPlaced) -> Upsert:
        seen.append(event)
        return Upsert("shop.Order", {"id": event.order_id}, {"total": event.total})

    @register_handler(
        "later", "orders", 0, stage=1, registry=registry, payload_type=OrderPlaced
    )
    def later(event: OrderPlaced, reader) -> None:
        seen.append((event, reader))

    reader = object()
    (effect,) = run(stream(PLACED), registry, reader=reader)

    placed = OrderPlaced("a", Status.PAID, Decimal("1.50"))
    assert seen == [placed, (placed, reader)]
    assert effect.defaults == {"total": Decimal("1.50")}


def test_routing_and_upcasting_happen_first_and_on_the_dict(registry):
    """So a class describes the newest shape, and only the events routed to it."""
    upcasters, seen = UpcasterRegistry(), []

    @register_upcaster("orders", 1, registry=upcasters)
    def rename(event: dict) -> dict:
        return {**event, "order_id": event["id"]} if "id" in event else event

    @register_simple(
        "placed",
        "placed",
        match_field="kind",
        registry=registry,
        payload_type=OrderPlacedV1,
    )
    def placed(event: OrderPlacedV1) -> None:
        seen.append(event)

    run(
        stream({"kind": "placed", "id": "a"}, {"kind": "other"}),
        registry,
        upcaster_registry=upcasters,
    )
    assert seen == [OrderPlacedV1("a")]


def test_two_versions_may_declare_different_classes(registry):
    seen = []

    @register_handler(
        "o", "orders", 0, 1, registry=registry, payload_type=OrderPlacedV1
    )
    def v1(event: OrderPlacedV1) -> None:
        seen.append(event)

    @register_handler("o", "orders", 1, registry=registry, payload_type=OrderPlaced)
    def v2(event: OrderPlaced) -> None:
        seen.append(event)

    run(stream({"order_id": "a"}, PLACED), registry)
    assert [type(event) for event in seen] == [OrderPlacedV1, OrderPlaced]


def test_an_event_that_does_not_fit_stops_a_replay_and_says_where(registry):
    @register_simple("now", "orders", registry=registry, payload_type=OrderPlaced)
    def now(event: OrderPlaced) -> None: ...

    with pytest.raises(PayloadMismatchError) as caught:
        run(stream(PLACED, {**PLACED, "total": True}), registry)
    assert caught.value.path == "OrderPlaced.total"
    assert caught.value.__notes__ == ["handler 'now', 'orders' at seq=1"]


def test_under_consume_it_follows_on_error_and_is_recorded_by_code(registry):
    seen, outcomes = [], InMemoryOutcomeStore()

    @register_simple("now", "orders", registry=registry, payload_type=OrderPlaced)
    def now(event: OrderPlaced) -> None:
        seen.append(event.order_id)

    def apply(message) -> None:
        replay_messages(
            [message], "orders", CollectingExecutor(), handler_registry=registry
        )

    store = stream({"order_id": "bad"}, PLACED)
    consume(store, "orders", apply, consumer="c", on_error="skip", outcomes=outcomes)
    assert seen == ["a"]
    assert [o.reasons for o in outcomes.latest("c", "orders")] == [
        ("payload_mismatch",)
    ]


@pytest.mark.parametrize("bad", [dict, Status])
def test_a_class_that_cannot_be_a_payload_is_refused_at_registration(registry, bad):
    with pytest.raises(TypeError, match="is not a dataclass"):
        registry.register("o", "orders", lambda _e: None, 0, payload_type=bad)
    assert registry.resolve("orders", 0) == []


# -- drift ---------------------------------------------------------------------

MODULE = """
from abc import ABC
from dataclasses import dataclass, field
from decimal import Decimal
from enum import StrEnum

SMALL = "small"
Money = Decimal
Maybe = str | None

class Size(StrEnum):
    BIG = "big"
    SMALL = SMALL

@dataclass(frozen=True)
class Line(ABC):
    sku: str

@dataclass(frozen=True)
class Base:
    kind: str

    def __post_init__(self):
        tidy_base(self)

FALLBACK = "none"

def make_tags():
    return ()

def tidy(order):
    return None

def tidy_base(order):
    return None

@dataclass(frozen=True)
class Order(Base):
    order_id: str
    lines: tuple[Line, ...]
    sizes: dict[str, Size | None]
    total: dict[str, Money | None] | None = None
    by: Maybe = None
    note: str = FALLBACK
    tags: tuple[str, ...] = field(default_factory=make_tags)

    def __post_init__(self):
        tidy(self)

def handler(event):
    return None
"""


_numbers = itertools.count()


def load(tmp_path, monkeypatch, source: str):
    """The module as a fresh process would import it."""
    name = f"payload_module_{next(_numbers)}"
    (tmp_path / f"{name}.py").write_text(textwrap.dedent(source))
    monkeypatch.syspath_prepend(str(tmp_path))
    return __import__(name)


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ("    order_id: str", "    order_id: int"),
        ("    sku: str", "    sku: str\n    price: int"),
        ('    BIG = "big"', '    BIG = "large"'),
        ("    kind: str", "    kind: str | None"),
        ('FALLBACK = "none"', 'FALLBACK = "nothing"'),
        ("    return ()", '    return ("new",)'),
        ("Money = Decimal", "Money = float"),
        ("Maybe = str | None", "Maybe = str"),
        (
            "def tidy_base(order):\n    return None",
            "def tidy_base(order):\n    return order",
        ),
        ('SMALL = "small"', 'SMALL = "little"'),
        ("def tidy(order):\n    return None", "def tidy(order):\n    return order"),
    ],
    ids=[
        "field",
        "nested class",
        "enum",
        "parent",
        "default",
        "default factory",
        "type named elsewhere",
        "optional named elsewhere",
        "helper of the parent",
        "enum value named elsewhere",
        "helper of post init",
    ],
)
def test_an_edit_to_anything_the_payload_is_made_of_is_drift(
    tmp_path, monkeypatch, old, new
):
    before = load(tmp_path, monkeypatch, MODULE)
    assert MODULE.count(old) == 1
    after = load(tmp_path, monkeypatch, MODULE.replace(old, new))

    registry = HandlerRegistry()
    version = registry.register(
        "h", "orders", before.handler, 0, payload_type=before.Order
    )
    edited = replace(version, fn=after.handler, payload_type=after.Order)
    monkeypatch.setattr(registry, "_versions", {("h", "orders"): [edited]})

    event = {"kind": "k", "order_id": "a", "lines": [], "sizes": {}}
    with pytest.raises(HandlerDriftError):
        run(stream(event), registry, on_drift="raise")


def test_the_module_a_class_lives_in_does_not_matter(tmp_path, monkeypatch):
    one, two = (load(tmp_path, monkeypatch, MODULE) for _ in range(2))
    assert hash_function_source(one.handler, one.Order) == hash_function_source(
        two.handler, two.Order
    )


def test_an_unedited_payload_is_not_drift(tmp_path, monkeypatch, registry, recwarn):
    module = load(tmp_path, monkeypatch, MODULE)
    registry.register("h", "orders", module.handler, 0, payload_type=module.Order)
    event = {"kind": "k", "order_id": "a", "lines": [], "sizes": {}}
    run(stream(event), registry, on_drift="raise")
    assert not recwarn.list


def test_the_drift_message_gives_the_hash_that_covers_the_class(registry, caplog):
    def shared(event) -> None: ...

    version = registry.register("o", "orders", shared, 0, payload_type=OrderPlaced)
    old = replace(version, source_hash="v2:old", reference_hash=None)
    registry._versions[("o", "orders")] = [old]
    run(stream(PLACED), registry)
    current = hash_function_source(shared, OrderPlaced)[:12]
    assert f"current={current}" in caplog.text


def test_a_class_that_contains_itself_is_covered(registry):
    def shared(event) -> None: ...

    registry.register("o", "orders", shared, 0, payload_type=Node)
    run(stream({"next": {"next": None}}), registry, on_drift="raise")


def test_installed_classes_are_told_apart_by_name():
    def shared(event) -> None: ...

    assert hash_function_source(shared, StreamMessage) != hash_function_source(shared)
    assert hash_function_source(shared, StreamMessage) != hash_function_source(
        shared, Upsert
    )


def test_a_class_without_source_warns_at_registration(registry):
    built = make_dataclass("Built", [("a", int)], frozen=True)
    with pytest.warns(ImpureHandlerWarning, match="Built: no source available"):
        registry.register("o", "orders", lambda _e: None, 0, payload_type=built)


def test_one_function_with_two_classes_is_checked_against_both(registry):
    """The ledger remembers hashes, and must not answer one with the other's."""

    def shared(event) -> None: ...

    registry.register("o", "orders", shared, 0, 1, payload_type=OrderPlacedV1)
    registry.register("o", "orders", shared, 1, payload_type=OrderPlaced)
    registry.register("plain", "orders", shared, 0)
    run(stream({"order_id": "a"}, PLACED), registry, on_drift="raise")


def test_registering_again_with_another_class_is_not_the_same_registration(registry):
    def shared(event) -> None: ...

    first = registry.register("o", "orders", shared, 0, payload_type=OrderPlaced)
    assert (
        registry.register("o", "orders", shared, 0, payload_type=OrderPlaced) is first
    )
    with pytest.raises(HandlerOverlapError):
        registry.register("o", "orders", shared, 0, payload_type=OrderPlacedV1)


PLAIN = """RATE = 3


def helper(x):
    return x * RATE


def plain(event):
    return helper(event["n"])
"""


def test_a_handler_given_a_dict_keeps_the_fingerprint_it_had(tmp_path, monkeypatch):
    """Recorded with the code before payload classes. If it moves, every handler
    already registered reports drift on the next replay."""
    module = load(tmp_path, monkeypatch, PLAIN)
    assert hash_function_source(module.plain) == (
        "v2:486c8eeab45765087816f460d28591e489472c1636b6b97bf62a00a8cd81542a"
    )
