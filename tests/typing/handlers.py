"""How an app registers handlers, reducers and upcasters, as its type checker sees it.

Never run: `just typecheck` checks it. A line marked `pyright: ignore` must be an
error, and stops being accepted as soon as it is not.
"""
# pyright: reportUnnecessaryTypeIgnoreComment=error

import functools
from collections.abc import Iterator
from typing import Any, assert_type

from rakaia import (
    AnyEffect,
    Delete,
    Effect,
    ExternalEffect,
    HandlerRegistry,
    ProjectionReader,
    TouchedSubject,
    Upsert,
    register_handler,
    register_reducer,
    register_simple,
    register_upcaster,
)


@register_handler("order", "orders", 0)
def one_effect(event: dict[str, Any]) -> Upsert:
    return Upsert("shop.Order", {"id": event["id"]})


# A decorated handler is still the function that was written.
assert_type(one_effect({"id": 1}), Upsert)
one_effect("not an event")  # pyright: ignore[reportArgumentType]


@register_simple("lines", "orders")
def a_list_of_one_kind(event: dict[str, Any]) -> list[Upsert]:
    return [Upsert("shop.Line", {"id": n}) for n in event["lines"]]


@register_simple("cleanup", "orders", stage=1)
def with_a_reader(event: dict[str, Any], reader: ProjectionReader) -> Effect | None:
    return Delete("shop.Order", {}) if reader.get("shop.Order", id=1) else None


@register_simple("mail", "orders")
def a_generator(event: dict[str, Any]) -> Iterator[AnyEffect]:
    yield ExternalEffect("email", event)


@register_simple("nothing", "orders")
def nothing(event: dict[str, Any]) -> None: ...


@register_simple("unannotated", "orders")
def unannotated(event):
    return Upsert("shop.Order", {"id": event["id"]})


@register_reducer("total", stage=1)
def reducer(reader: ProjectionReader) -> list[Effect]:
    return []


@register_reducer("touched", stage=1)
def touched(reader: ProjectionReader, seen: tuple[TouchedSubject, ...]) -> None: ...


@register_upcaster("orders", 1)
def upcaster(event: dict[str, Any]) -> dict[str, Any]:
    return {**event, "currency": "USD"}


upcaster("not an event")  # pyright: ignore[reportArgumentType]


@register_handler("wrong", "orders", 0)  # pyright: ignore[reportArgumentType]
def returns_a_row(event: dict[str, Any]) -> dict[str, Any]:
    return event


@register_simple("wrong", "orders")  # pyright: ignore[reportArgumentType]
def returns_a_count(event: dict[str, Any]) -> int:
    return 1


@register_reducer("wrong", stage=1)  # pyright: ignore[reportArgumentType]
def reducer_returns_rows(reader: ProjectionReader) -> list[dict[str, Any]]:
    return []


@register_upcaster("orders", 1)  # pyright: ignore[reportArgumentType]
def upcaster_returns_nothing(event: dict[str, Any]) -> None: ...


def needs_a_rate(event: dict[str, Any], *, rate: int) -> Upsert:
    return Upsert("shop.Order", {"id": event["id"]}, {"rate": rate})


registry = HandlerRegistry()
registry.register("bound", "orders", functools.partial(needs_a_rate, rate=10), 0)
registry.register("wrong", "orders", len, 0)  # pyright: ignore[reportArgumentType]
registry.register_reducer("total", 1, reducer)
registry.register_reducer("wrong", 1, len)  # pyright: ignore[reportArgumentType]
