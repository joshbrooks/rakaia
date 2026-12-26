"""An event written as a dataclass reaches a handler as an equal one (ADR 0011)."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from django_rakaia import (
    DjangoExecutor,
    DjangoStreamStore,
    append_event,
    fold_events,
    rebuild_and_verify,
    replay_stream,
)
from django_rakaia.envelope import SCRATCH_PATH
from rakaia import HandlerRegistry, PayloadMismatchError, Upsert

from .models import FinanceLine

pytestmark = pytest.mark.django_db(databases=["default", "overlay"])


@dataclass(frozen=True)
class LineFiled:
    id: str
    suku: str
    delta: int
    filed_at: datetime
    rate: Decimal = Decimal("1.10")


FILED = LineFiled("a", "s1", 5, datetime(2026, 12, 26, 10, 0, 0, 123456, UTC))
PLAIN = {
    "id": "a",
    "suku": "s1",
    "delta": 5,
    "filed_at": "2026-12-26T10:00:00.123456+00:00",
    "rate": "1.10",
}


def _row(line_id: str, suku: str, delta: int) -> Upsert:
    return Upsert(
        "test_django_rakaia.FinanceLine",
        {"submission_id": line_id},
        {"suku": suku, "delta": delta},
    )


def _typed(path: str, seen: list | None = None) -> HandlerRegistry:
    registry = HandlerRegistry()

    def handler(event: LineFiled) -> Upsert:
        if seen is not None:
            seen.append(event)
        return _row(event.id, event.suku, event.delta)

    registry.register("line", path, handler, 0, payload_type=LineFiled)
    return registry


def _by_key(path: str) -> HandlerRegistry:
    registry = HandlerRegistry()
    registry.register("line", path, lambda e: _row(e["id"], e["suku"], e["delta"]), 0)
    return registry


def test_what_was_appended_is_what_the_handler_is_given():
    """To the microsecond, which the Django encoder alone would have cut."""
    seen: list[LineFiled] = []
    store = DjangoStreamStore()
    result = append_event(store, "fin", FILED, label="filed")

    assert json.loads(result.message.data) == PLAIN
    replay_stream("fin", store=store, handler_registry=_typed("fin", seen))
    assert seen == [FILED]


def test_a_value_that_does_not_fit_is_refused_and_nothing_is_written():
    store = DjangoStreamStore()
    wrong = LineFiled("a", "s1", "5", FILED.filed_at)  # type: ignore[arg-type]
    with pytest.raises(PayloadMismatchError, match=r"LineFiled\.delta"):
        append_event(store, "fin", wrong, label="filed")
    assert not store.has("fin")


@dataclass(frozen=True)
class Routed:
    id: str
    kind: str = "filed"


def test_an_event_written_from_a_class_with_its_routing_field_is_routed():
    seen: list[Routed] = []
    registry = HandlerRegistry()

    def handler(event: Routed) -> None:
        seen.append(event)

    registry.register("r", "filed", handler, 0, match_field="kind", payload_type=Routed)
    store = DjangoStreamStore()
    append_event(store, "fin", Routed("a"), label="filed")
    replay_stream("fin", store=store, handler_registry=registry)
    assert seen == [Routed("a")]


def test_a_dict_is_stored_as_the_django_encoder_writes_it():
    payload = {"b": "é", "a": FILED.filed_at}
    result = append_event(DjangoStreamStore(), "fin", payload, label="filed")
    assert result.message.data == (b'{"b": "\\u00e9", "a": "2026-12-26T10:00:00.123Z"}')


def test_a_fold_takes_dataclasses_and_dicts_together():
    seen: list[LineFiled] = []
    fold_events(
        [FILED, {**PLAIN, "id": "b"}],
        _typed(SCRATCH_PATH, seen),
        start_seq=0,
        executor=DjangoExecutor(),
    )
    assert [event.id for event in seen] == ["a", "b"]
    assert seen[0] == FILED
    assert FinanceLine.objects.count() == 2


@pytest.mark.parametrize(
    ("live", "rebuilt"), [(_by_key, _typed), (_typed, _by_key)], ids=["to", "from"]
)
def test_a_class_and_a_dict_handler_build_the_same_rows(live, rebuilt):
    """Moving a handler to a class, or back, can be proved with a rebuild."""
    store = DjangoStreamStore()
    append_event(store, "fin", FILED, label="filed")
    append_event(store, "fin", {**PLAIN, "id": "b", "delta": -1}, label="filed")
    replay_stream("fin", store=store, handler_registry=live("fin"))

    report = rebuild_and_verify(
        "fin", into="overlay", live_models=[FinanceLine], registry=rebuilt("fin")
    )
    assert report.certified
    assert report.compared == 2
