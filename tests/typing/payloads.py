"""How an app declares the class a handler is given, as its type checker sees it.

Never run: `just typecheck` checks it. A line marked `pyright: ignore` must be an
error, and stops being accepted as soon as it is not.
"""
# pyright: reportUnnecessaryTypeIgnoreComment=error

from dataclasses import dataclass
from typing import Any, assert_type

from django_rakaia import DjangoStreamStore, append_event
from rakaia import (
    ProjectionReader,
    Upsert,
    decode_payload,
    register_handler,
    register_simple,
)


@dataclass(frozen=True)
class OrderPlaced:
    order_id: str


@register_simple("orders", "orders", payload_type=OrderPlaced)
def orders(event: OrderPlaced) -> Upsert:
    return Upsert("shop.Order", {"id": event.order_id})


# The decorated function keeps its result, and takes its event by position.
assert_type(orders(OrderPlaced("a")), Upsert)
orders({"order_id": "a"})  # pyright: ignore[reportArgumentType]


@register_handler("totals", "orders", 0, stage=1, payload_type=OrderPlaced)
def totals(event: OrderPlaced, reader: ProjectionReader) -> list[Upsert]:
    return [Upsert("shop.Total", {"id": event.order_id})]


@register_simple("takes any object", "orders", payload_type=OrderPlaced)
def takes_any_object(event: object) -> None: ...


@register_simple("wrong", "orders", payload_type=OrderPlaced)  # pyright: ignore[reportArgumentType]
def takes_a_dict(event: dict[str, Any]) -> None: ...


@register_handler("wrong", "orders", 0, payload_type=OrderPlaced)  # pyright: ignore[reportArgumentType]
def returns_a_row(event: OrderPlaced) -> dict[str, Any]:
    return {"id": event.order_id}


assert_type(decode_payload(OrderPlaced, {"order_id": "a"}), OrderPlaced)


def an_app_may_append_either(store: DjangoStreamStore) -> None:
    append_event(store, "orders", OrderPlaced("a"), label="placed")
    append_event(store, "orders", {"order_id": "a"}, label="placed")
    append_event(store, "orders", OrderPlaced, label="x")  # pyright: ignore[reportArgumentType]
    append_event(store, "orders", "text", label="x")  # pyright: ignore[reportArgumentType]
