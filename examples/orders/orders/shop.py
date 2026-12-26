"""The tea shop: three things a save path needs, each one call into rakaia.

The page at `/shop/` (`just shop`) and the checks in `manage.py demo_shop`
(`just shop-demo`, run by CI) both call these functions, so what you click is
what CI asserts.

* **The till** — `place`: `append_and_project` appends an order and runs its
  handlers in one transaction, so the row is there when the call returns. A
  malformed order leaves nothing behind, and a retried save lands once.
* **A bunch of customers all at once** — `serve_crowd`: `fold_events` runs a
  batch of orders through the same handlers a replay uses, numbered from where
  the batch sits in the stream, so a group that straddles the tax change is
  taxed as a rebuild would.
* **The vault** — `locked_rebuild`: a rebuild under `deny_database_access`, in
  which a handler that quietly reads the database is caught by name.
* **The ledger** — `tear_out_a_page`: `django_rakaia`'s admin shows the log, and
  even a superuser cannot add, change or delete an event there.

The log is a `DjangoStreamStore`. This project's default store is in-memory, and
only the database store can commit an event together with its rows.
"""

from __future__ import annotations

import json
import logging
import time
import uuid
import warnings
from dataclasses import dataclass, field
from typing import Any

from django.db import transaction

from django_rakaia import (
    AmbientDatabaseAccess,
    DjangoExecutor,
    DjangoStreamStore,
    append_and_project,
    deny_database_access,
    fold_events,
)
from rakaia import (
    AppendOptions,
    CollectingExecutor,
    HandlerRegistry,
    get_default_registry,
    replay,
    seed_stream,
)

from .hermeticity import reads_database
from .models import OrderSummary
from .seed import TAX_CHANGE_SEQ

STREAM = "orders"
COLUMNS = ("status", "subtotal", "tax_rate", "tax", "total", "loyalty_points")
LABEL = "order"  # every sale's label: what the admin's Type column shows
MENU = {
    "TEA-EARL": "6.00",
    "TEA-GREEN": "5.00",
    "TEA-OOLONG": "7.50",
    "MUG-CERAMIC": "12.00",
    "KETTLE-STEEL": "40.00",
}


def store() -> DjangoStreamStore:
    return DjangoStreamStore()


def log_length(s: DjangoStreamStore) -> int:
    """How many events the log holds, counted by the store without loading them."""
    return s.seq_of(STREAM, s.get_current_offset(STREAM))


def reset() -> None:
    """Empty the shop: a fresh stream and no rows."""
    s = store()
    s.delete(STREAM, force=True)
    OrderSummary.objects.all().delete()
    s.create(STREAM, content_type="application/json")


def ensure() -> None:
    """Create the stream if this database has never had one."""
    store().create(STREAM, content_type="application/json")  # idempotent


def events() -> list[dict[str, Any]]:
    """Every order in the log, oldest first, with its position."""
    messages, _ = store().read(STREAM)
    return [{"seq": seq, **json.loads(m.data)} for seq, m in enumerate(messages)]


def table() -> dict[str, dict[str, str]]:
    return {
        o.order_id: {c: str(getattr(o, c)) for c in COLUMNS}
        for o in OrderSummary.objects.all()
    }


def new_order(
    items: dict[str, int] | None = None,
    *,
    status: str = "PAID",
    order_id: str | None = None,
) -> dict[str, Any]:
    """An order for `items` ({sku: quantity}), priced from the menu."""
    items = items or {"TEA-EARL": 1}
    return {
        "schema_version": 2,
        "order_id": order_id or f"ORD-{uuid.uuid4().hex[:4].upper()}",
        "status": status,
        "currency": "USD",
        "items": [
            {"sku": sku, "quantity": qty, "price": MENU.get(sku, "twelve")}
            for sku, qty in items.items()
        ],
    }


def malformed_order() -> dict[str, Any]:
    """An order whose price is a word, so the totals handler raises."""
    order = new_order({"MUG-CERAMIC": 1})
    order["items"][0]["price"] = "twelve"
    return order


# -- the till -----------------------------------------------------------------


@dataclass
class Placed:
    order_id: str
    kept: bool  # an event was appended and projected
    seq: int | None = None
    row: dict[str, str] | None = None
    receipts: int = 0
    millis: float = 0.0
    projected: int = 0  # events the handlers ran on
    refused: str = ""  # why nothing was kept, when nothing was
    events_before: int = 0
    events_after: int = 0


def place(order: dict[str, Any], options: AppendOptions | None = None) -> Placed:
    """Save one order with `append_and_project`."""
    s = store()
    before = log_length(s)
    started = time.perf_counter()
    try:
        appended, projected = append_and_project(
            STREAM,
            json.dumps(order).encode(),
            options or AppendOptions(label=LABEL),
            store=s,
        )
    except Exception as exc:  # the demo reports any refusal, whatever raised it
        return Placed(
            order_id=order["order_id"],
            kept=False,
            refused=f"{type(exc).__name__}: {exc}"[:160],
            events_before=before,
            events_after=log_length(s),
        )
    millis = (time.perf_counter() - started) * 1000
    after = log_length(s)
    if appended.message is None:
        return Placed(
            order_id=order["order_id"],
            kept=False,
            refused="a retry of a save already kept",
            millis=millis,
            projected=projected.events_processed,
            events_before=before,
            events_after=after,
        )
    return Placed(
        order_id=order["order_id"],
        kept=True,
        seq=before,
        row=table().get(order["order_id"]),
        receipts=len(projected.external),
        millis=millis,
        projected=projected.events_processed,
        events_before=before,
        events_after=after,
    )


def send_twice(order: dict[str, Any]) -> tuple[Placed, Placed]:
    """The same save, sent twice by one till (same producer id and seq)."""
    options = AppendOptions(
        label=LABEL,
        producer_id=f"till-{uuid.uuid4().hex[:6]}",
        producer_epoch=0,
        producer_seq=0,
    )
    return place(order, options), place(order, options)


@dataclass
class Rebuilt:
    rows: int
    identical: bool
    before: dict[str, dict[str, str]]
    after: dict[str, dict[str, str]]


def rebuild() -> Rebuilt:
    """Throw the table away and replay the whole log into it."""
    before = table()
    with transaction.atomic():
        OrderSummary.objects.all().delete()
        replay(store=store(), stream_path=STREAM, executor=DjangoExecutor())
    after = table()
    return Rebuilt(len(after), after == before, before, after)


# -- a bunch of customers all at once ------------------------------------------


@dataclass
class Imported:
    orders: int
    start_seq: int
    preview: bool
    effects: int | None  # what a preview would write; None once written
    taxed: dict[str, str] = field(default_factory=dict)  # order_id -> tax rate
    # order_id -> the rate its place in the log calls for (the tax rule's split)
    expected: dict[str, str] = field(default_factory=dict)

    @property
    def agrees(self) -> bool:
        return self.taxed == self.expected


def _rates_by_position(orders: list[dict[str, Any]], start_seq: int) -> dict[str, str]:
    return {
        o["order_id"]: "0.1000" if start_seq + i >= TAX_CHANGE_SEQ else "0.0000"
        for i, o in enumerate(orders)
    }


def crowd(size: int = 6) -> list[dict[str, Any]]:
    """`size` customers arriving together, one per menu line in turn. Each group
    has its own label, so a second group adds orders rather than replacing them."""
    skus = list(MENU)
    label = uuid.uuid4().hex[:3].upper()
    return [
        new_order({skus[i % len(skus)]: 1 + i % 3}, order_id=f"GUEST-{label}-{i + 1}")
        for i in range(size)
    ]


def serve_crowd(orders: list[dict[str, Any]], *, preview: bool) -> Imported:
    """Fold a batch through the handlers now, numbered from its place in the log.

    With `preview`, a `CollectingExecutor` records what the fold would write and
    nothing is appended or written. Otherwise the batch is appended and folded
    in one transaction, so the log and the rows agree.
    """
    s = store()
    registry = get_default_registry()
    if preview:
        start_seq = log_length(s)  # nothing is written, so no race
        collected = CollectingExecutor()
        fold_events(
            orders,
            registry,
            executor=collected,
            scratch_path=STREAM,
            start_seq=start_seq,
        )
        rates = {
            e.lookup["order_id"]: f"{e.defaults['tax_rate']:.4f}"
            for e in collected.effects
            if "tax_rate" in getattr(e, "defaults", {})
        }
        return Imported(
            len(orders),
            start_seq,
            True,
            len(collected.effects),
            rates,
            _rates_by_position(orders, start_seq),
        )
    with transaction.atomic():
        # Append first and count afterwards, inside the transaction: a count
        # taken before the appends can be overtaken by another save, and the
        # batch would then be taxed by positions it does not hold.
        for order in orders:
            s.append(STREAM, json.dumps(order).encode(), AppendOptions(label=LABEL))
        start_seq = log_length(s) - len(orders)
        fold_events(orders, registry, scratch_path=STREAM, start_seq=start_seq)
    rows = table()
    return Imported(
        len(orders),
        start_seq,
        False,
        None,
        {o["order_id"]: rows[o["order_id"]]["tax_rate"] for o in orders},
        _rates_by_position(orders, start_seq),
    )


# -- the vault ----------------------------------------------------------------


@dataclass
class Locked:
    sneaky: bool
    caught: bool
    effects: int
    message: str
    guard_armed: bool
    orders: int  # how many events the rebuild read; with none, nothing ran


def _with_sneaky_handler() -> HandlerRegistry:
    """The shop's handlers, plus one that reads `OrderSummary` directly."""
    registry = HandlerRegistry()
    for v in get_default_registry().all_versions():
        registry.register(
            v.name,
            v.event_match,
            v.fn,
            v.effective_from,
            v.effective_to,
            match_field=v.match_field,
            stage=v.stage,
            payload_type=v.payload_type,
        )
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")  # it is impure on purpose
        registry.register("peeks_at_the_table", STREAM, reads_database, 0, None)
    return registry


def locked_rebuild(*, sneaky: bool) -> Locked:
    """Rebuild the log as a dry run with the database locked.

    The log is read first, with the lock down, into an in-memory store: a rebuild
    must not read the database it is reconstructing, and that includes the log
    itself. Then, with `deny_database_access("default")` up, every handler runs.
    Pure handlers never notice. One that queries the database raises
    `AmbientDatabaseAccess` naming the SQL.
    """
    messages, _ = store().read(STREAM)
    scratch = seed_stream(STREAM, [json.loads(m.data) for m in messages])
    registry = _with_sneaky_handler() if sneaky else get_default_registry()
    collected = CollectingExecutor()
    with deny_database_access("default"):
        guard_armed = _guard_is_armed()
        try:
            replay(
                store=scratch,
                stream_path=STREAM,
                executor=collected,
                handler_registry=registry,
            )
        except AmbientDatabaseAccess as exc:
            return Locked(
                sneaky,
                True,
                len(collected.effects),
                str(exc),
                guard_armed,
                len(messages),
            )
    return Locked(
        sneaky,
        False,
        len(collected.effects),
        f"{len(messages)} orders rebuilt without touching the database",
        guard_armed,
        len(messages),
    )


def _guard_is_armed() -> bool:
    """A pass only means something if the lock would have caught a query."""
    try:
        OrderSummary.objects.exists()
    except AmbientDatabaseAccess:
        return True
    return False


# -- the ledger ---------------------------------------------------------------

SHOPKEEPER = "shopkeeper"
SHOPKEEPER_PASSWORD = "tea"  # a local demo login; this project runs with DEBUG on


def ensure_shopkeeper() -> None:
    """A superuser for browsing the admin, created once per database."""
    from django.contrib.auth import get_user_model

    users = get_user_model()
    if not users.objects.filter(username=SHOPKEEPER).exists():
        users.objects.create_superuser(SHOPKEEPER, password=SHOPKEEPER_PASSWORD)


@dataclass
class TearOut:
    event_id: int | None
    listed: int  # status of the admin's event list
    add: int  # status of the add page
    change: int  # status of a POST to the newest event's change page
    delete: int  # status of a POST to its delete page
    bulk_delete_offered: bool  # whether the list offers "delete selected"
    still_there: bool


def tear_out_a_page() -> TearOut:
    """As the shopkeeper, a superuser, try to add, change and delete an event in
    the admin. Every page is read-only, so each write is refused (403) and the
    newest event is still there afterwards."""
    ensure_shopkeeper()
    # Django logs each refused request with a traceback; here a refusal is the
    # expected answer, so keep that logger quiet while the shopkeeper tries.
    quiet = logging.getLogger("django.request")
    level = quiet.level
    quiet.setLevel(logging.ERROR)
    try:
        return _try_each_write()
    finally:
        quiet.setLevel(level)


def _try_each_write() -> TearOut:
    from django.test import Client
    from django.urls import reverse

    from django_rakaia.models import StreamEvent

    client = Client()
    client.login(username=SHOPKEEPER, password=SHOPKEEPER_PASSWORD)
    newest = StreamEvent.objects.order_by("-id").first()
    listed = client.get(reverse("admin:django_rakaia_streamevent_changelist"))
    add = client.get(reverse("admin:django_rakaia_streamevent_add"))
    change = delete = 0
    if newest is not None:
        args = [newest.pk]
        change = client.post(
            reverse("admin:django_rakaia_streamevent_change", args=args),
            {"event_type": "edited", "data": "{}"},
        ).status_code
        delete = client.post(
            reverse("admin:django_rakaia_streamevent_delete", args=args),
            {"post": "yes"},
        ).status_code
    return TearOut(
        event_id=newest.pk if newest else None,
        listed=listed.status_code,
        add=add.status_code,
        change=change,
        delete=delete,
        bulk_delete_offered=b"delete_selected" in listed.content,
        still_there=newest is None
        or StreamEvent.objects.filter(
            pk=newest.pk, event_type=newest.event_type
        ).exists(),
    )
