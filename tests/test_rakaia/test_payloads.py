"""An event's dict becomes a frozen dataclass and comes back unchanged (ADR 0011)."""

from __future__ import annotations

import json
import traceback
import typing
from dataclasses import InitVar, dataclass, field
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum, Flag, IntEnum, StrEnum
from http import HTTPStatus
from typing import Any, Optional
from uuid import UUID

import pytest
from hypothesis import given
from hypothesis import strategies as st

from rakaia import PayloadMismatchError, decode_payload, encode_payload
from rakaia.payloads import check_payload_type


class Status(StrEnum):
    PAID = "PAID"
    OPEN = "OPEN"


class Level(IntEnum):
    LOW = 0
    HIGH = 1


@dataclass(frozen=True)
class Line:
    sku: str
    price: Decimal


@dataclass(frozen=True)
class Order:
    order_id: str
    status: Status
    level: Level
    count: int
    weight: float
    gift: bool
    total: Decimal
    placed_at: datetime
    due: date
    key: UUID
    lines: tuple[Line, ...]
    prices: dict[str, Decimal]
    note: str | None
    first: Line | None
    replaces: Order | None = None
    tags: tuple[str, ...] = field(default_factory=tuple)


EVENT: dict[str, Any] = {
    "order_id": "a",
    "status": "PAID",
    "level": 1,
    "count": 2,
    "weight": 1.5,
    "gift": True,
    "total": "9.90",
    "placed_at": "2026-12-26T10:11:12.123456+09:00",
    "due": "2026-12-27",
    "key": "12345678-1234-5678-1234-567812345678",
    "lines": [{"sku": "x", "price": "1.10"}, {"sku": "y", "price": 2}],
    "prices": {"x": "1"},
    "note": None,
    "first": None,
}


def test_an_event_becomes_the_class():
    order = decode_payload(Order, EVENT)
    assert order == Order(
        order_id="a",
        status=Status.PAID,
        level=Level.HIGH,
        count=2,
        weight=1.5,
        gift=True,
        total=Decimal("9.90"),
        placed_at=datetime(
            2026, 12, 26, 10, 11, 12, 123456, timezone(timedelta(hours=9))
        ),
        due=date(2026, 12, 27),
        key=UUID("12345678-1234-5678-1234-567812345678"),
        lines=(Line("x", Decimal("1.10")), Line("y", Decimal(2))),
        prices={"x": Decimal(1)},
        note=None,
        first=None,
    )
    assert type(order.status) is Status


def test_a_field_the_class_does_not_name_is_ignored():
    assert decode_payload(Line, {"sku": "x", "price": 1, "colour": "red"}) == Line(
        "x", Decimal(1)
    )


def test_a_decimal_from_a_json_number_is_the_number_that_was_written():
    assert decode_payload(Line, {"sku": "x", "price": 0.1}).price == Decimal("0.1")


@pytest.mark.parametrize(
    ("changed", "message"),
    [
        ({"order_id": 5}, "Order.order_id: expected text, got int"),
        ({"count": "2"}, "Order.count: expected a whole number, got str"),
        ({"count": True}, "Order.count: expected a whole number, got bool"),
        ({"count": 2.0}, "Order.count: expected a whole number, got float"),
        ({"weight": "1.5"}, "Order.weight: expected a number, got str"),
        ({"weight": True}, "Order.weight: expected a number, got bool"),
        ({"weight": float("nan")}, "Order.weight: expected a number, got float"),
        ({"weight": 10**400}, "Order.weight: expected a number, got int"),
        ({"gift": 1}, "Order.gift: expected true or false, got int"),
        ({"total": True}, "Order.total: expected a decimal, as text or a number, got"),
        ({"total": "NaN"}, "Order.total: expected a decimal"),
        ({"total": 10**5000}, "Order.total: expected a decimal"),
        ({"placed_at": "2026-12-26"}, "Order.placed_at: expected an ISO date and time"),
        ({"placed_at": 0}, "Order.placed_at: expected an ISO date and time, got int"),
        ({"due": "2026-12-26T10:00:00"}, "Order.due: expected an ISO date, got str"),
        ({"key": "nope"}, "Order.key: expected a UUID, got str"),
        ({"status": "LOST"}, "Order.status: expected one of 'PAID', 'OPEN', got some"),
        ({"level": True}, "Order.level: expected one of 0, 1, got bool"),
        ({"level": "1"}, "Order.level: expected one of 0, 1, got str"),
        ({"lines": {}}, "Order.lines: expected a list, got dict"),
        ({"lines": [{"sku": "x"}]}, "Order.lines[0].price: missing"),
        ({"lines": [3]}, "Order.lines[0]: expected an object, got int"),
        ({"prices": {"x": "?"}}, "Order.prices[*]: expected a decimal"),
        ({"prices": []}, "Order.prices: expected an object with text keys, got list"),
        ({"order_id": None}, "Order.order_id: expected text, got NoneType"),
        ({"tags": "abc"}, "Order.tags: expected a list, got str"),
        ({"tags": None}, "Order.tags: expected a list, got NoneType"),
        ({"replaces": {}}, "Order.replaces.order_id: missing"),
    ],
)
def test_a_value_that_does_not_fit_is_refused_and_named(changed, message):
    with pytest.raises(PayloadMismatchError) as caught:
        decode_payload(Order, EVENT | changed)
    assert str(caught.value).startswith(message)


def test_a_missing_field_without_a_default_is_refused_even_if_it_may_be_none():
    with pytest.raises(PayloadMismatchError, match=r"^Order\.note: missing$") as caught:
        decode_payload(Order, {k: v for k, v in EVENT.items() if k != "note"})
    assert (caught.value.path, caught.value.expected) == ("Order.note", "missing")


@pytest.mark.parametrize(
    "changed",
    [
        {"total": "taxpayer 12345"},
        {"due": "taxpayer 12345"},
        {"key": "taxpayer 12345"},
        {"status": "taxpayer 12345"},
        {"prices": {"taxpayer 12345": "?"}},
    ],
)
def test_the_value_is_nowhere_in_what_would_be_logged(changed):
    with pytest.raises(PayloadMismatchError) as caught:
        decode_payload(Order, EVENT | changed)
    exc = caught.value
    assert exc.__context__ is exc.__cause__ is None
    assert "12345" not in "".join(traceback.format_exception(exc))


def test_encoding_refuses_a_value_the_field_does_not_allow():
    @dataclass(frozen=True)
    class MoreLine(Line):
        colour: str = "red"

    order = decode_payload(Order, EVENT)
    for changed, where in [
        ({"count": "2"}, "Order.count"),
        ({"total": Decimal("NaN")}, "Order.total"),
        ({"due": datetime(2026, 1, 1, tzinfo=UTC)}, "Order.due"),
        ({"status": "PAID"}, "Order.status"),
        ({"lines": [Line("x", Decimal(1))]}, "Order.lines"),
        ({"first": MoreLine("x", Decimal(1))}, "Order.first"),
        ({"prices": {1: Decimal(1)}}, "Order.prices"),
    ]:
        with pytest.raises(PayloadMismatchError) as caught:
            encode_payload(Order(**{**vars(order), **changed}))
        assert caught.value.path == where


_line = st.builds(Line, st.text(), st.decimals(allow_nan=False, allow_infinity=False))
_when = st.datetimes(
    timezones=st.none()
    | st.just(UTC)
    | st.integers(-1439, 1439).map(lambda m: timezone(timedelta(minutes=m)))
)
_order = st.deferred(
    lambda: st.builds(
        Order,
        order_id=st.text(),
        status=st.sampled_from(Status),
        level=st.sampled_from(Level),
        count=st.integers(),
        weight=st.floats(allow_nan=False, allow_infinity=False),
        gift=st.booleans(),
        total=st.decimals(allow_nan=False, allow_infinity=False),
        placed_at=_when,
        due=st.dates(),
        key=st.uuids(),
        lines=st.lists(_line, max_size=3).map(tuple),
        prices=st.dictionaries(st.text(), _line.map(lambda x: x.price), max_size=3),
        note=st.none() | st.text(),
        first=st.none() | _line,
        replaces=st.none() | _order,
        tags=st.lists(st.text(), max_size=3).map(tuple),
    )
)


@given(_order)
def test_what_is_written_reads_back_equal_through_json(order):
    event = encode_payload(order)
    stored = json.dumps(event, allow_nan=False)
    read = decode_payload(Order, json.loads(stored))
    assert read == order
    assert repr(read.total) == repr(order.total)
    assert read.placed_at.utcoffset() == order.placed_at.utcoffset()
    assert encode_payload(read) == event


class _Bits(Flag):
    A = 1


class _Odd(Enum):
    A = (1, 2)


class _Yes(Enum):
    A = True


class _Http(Enum):
    A = HTTPStatus.OK


@dataclass
class _NotFrozen:
    a: str


def _with(hint: Any) -> type:
    cls = type("P", (), {"__annotations__": {"a": hint}, "__qualname__": "P"})
    return dataclass(frozen=True)(cls)


@pytest.mark.parametrize(
    "hint",
    [
        list[str],
        dict[int, str],
        dict,
        tuple,
        tuple[str, int],
        str | int,
        str | int | None,
        Any,
        object,
        bytes,
        _Bits,
        _Odd,
        _Yes,
        _Http,
        _NotFrozen,
        list[str] | None,
        "NotDefinedAnywhere",
        "Decimal.Misspelt",
        "not python",
        dict[str],  # type: ignore[misc]
        typing.Dict,  # noqa: UP006
    ],
)
def test_a_class_with_an_unsupported_field_is_refused_and_the_field_named(hint):
    with pytest.raises(TypeError, match=r"^P[. ]"):
        check_payload_type(_with(hint))


def test_only_a_frozen_dataclass_built_from_its_own_fields_will_do():
    @dataclass(frozen=True)
    class Computed:
        a: str
        b: str = field(init=False, default="")

    @dataclass(frozen=True)
    class Seeded:
        a: str
        seed: InitVar[int]

    for bad in (dict, _NotFrozen, Computed, Seeded):
        with pytest.raises(TypeError, match=bad.__qualname__.replace("<", ".")):
            check_payload_type(bad)


def test_what_is_not_a_class_is_refused_in_the_same_way():
    with pytest.raises(TypeError, match="Order is not a dataclass"):
        check_payload_type("Order")  # type: ignore[arg-type]


def test_a_class_refused_for_a_passing_reason_is_looked_at_again(monkeypatch):
    @dataclass(frozen=True)
    class Dated:
        due: "Later"  # noqa: F821, UP037

    with pytest.raises(TypeError, match="cannot be found"):
        check_payload_type(Dated)
    monkeypatch.setitem(globals(), "Later", object)
    with pytest.raises(TypeError, match="cannot be object"):
        check_payload_type(Dated)
    monkeypatch.setitem(globals(), "Later", date)
    check_payload_type(Dated)


def test_optional_may_be_spelt_either_way():
    assert decode_payload(_with(Optional[int]), {"a": None}).a is None  # type: ignore[attr-defined]  # noqa: UP045
