"""`manage.py demo_shop` — the tea shop's four stations, each claim checked.

The page at `/shop/` (`just shop`) clicks through the same functions in
`orders/shop.py`; this command runs them in order and raises `CommandError` the
moment one claim does not hold. It also presses each of the page's buttons and
checks the answer, so CI (`just demos`) covers what the buttons say; the page's
drawing is not checked.

1. The till (`append_and_project`): each order's row exists when the call
   returns, the tax handler version follows the order's position, a malformed
   order leaves neither event nor row, a retried save lands once, and a rebuild
   from the log gives the same table.
2. A bunch of customers all at once (`fold_events`): a preview writes nothing,
   and a group landing at
   seq 1 taxes its first orders at the old rate and the rest at the new one, as
   a rebuild would; a rebuild then agrees.
3. The vault (`deny_database_access`): with the database locked, the shop's own
   handlers rebuild the log, and a handler that reads the table is caught.
4. The ledger (the `django_rakaia` admin): a superuser sees the events, and
   adding, changing or deleting one is refused, and the event stays.
5. The page: `/shop/` renders, and every button's endpoint answers with the
   log and the table.
"""

from __future__ import annotations

from typing import Any

from django.core.management import call_command
from django.core.management.base import BaseCommand, CommandError
from django.test import Client

from orders import shop
from orders.models import OrderSummary
from orders.seed import TAX_CHANGE_SEQ

OLD, NEW = "0.0000", "0.1000"


class Command(BaseCommand):
    help = "Run the tea shop's four stations and check every claim."

    def handle(self, *args: Any, **opts: Any) -> None:  # noqa: ARG002
        call_command("migrate", verbosity=0, interactive=False)
        self._till()
        self._crowd()
        self._vault()
        self._ledger()
        self._page()

    def _ok(self, text: str) -> None:
        self.stdout.write(self.style.SUCCESS(f"  {text} ✓"))

    def _till(self) -> None:
        self.stdout.write("1. The till — append_and_project")
        shop.reset()
        for seq in range(TAX_CHANGE_SEQ + 2):
            placed = shop.place(shop.new_order({"TEA-EARL": 2}))
            if not placed.kept or placed.row is None:
                raise CommandError(f"order at seq {seq}: no row on return")
            want = OLD if seq < TAX_CHANGE_SEQ else NEW
            if placed.seq != seq or placed.row["tax_rate"] != want:
                raise CommandError(
                    f"order at seq {seq}: seq {placed.seq}, "
                    f"tax {placed.row['tax_rate']}, want {want}"
                )
        self._ok(f"every row there on return; tax changed at seq {TAX_CHANGE_SEQ}")

        bad = shop.place(shop.malformed_order())
        if bad.kept or bad.events_after != bad.events_before:
            raise CommandError(f"a malformed order left something: {bad}")
        if OrderSummary.objects.filter(order_id=bad.order_id).exists():
            raise CommandError("a malformed order left a row")
        self._ok(f"malformed order refused whole ({bad.refused.split(':')[0]})")

        first, again = shop.send_twice(shop.new_order())
        if (
            not first.kept
            or again.kept
            or again.projected
            or again.events_after != first.events_after
        ):
            raise CommandError(f"a retry was kept twice: {first} / {again}")
        self._ok("a retried save landed once")

        rebuilt = shop.rebuild()
        if not rebuilt.identical:
            raise CommandError(f"rebuild disagrees: {rebuilt.before} / {rebuilt.after}")
        self._ok(f"rebuild from the log: {rebuilt.rows} identical rows")

    def _crowd(self) -> None:
        self.stdout.write("2. A bunch of customers all at once — fold_events")
        shop.reset()
        shop.place(shop.new_order())  # so the group starts at seq 1, not 0
        crowd = shop.crowd(6)
        preview = shop.serve_crowd(crowd, preview=True)
        if len(shop.events()) != 1 or OrderSummary.objects.count() != 1:
            raise CommandError("a preview wrote something")
        imported = shop.serve_crowd(crowd, preview=False)
        want = {
            o["order_id"]: OLD if 1 + i < TAX_CHANGE_SEQ else NEW
            for i, o in enumerate(crowd)
        }
        if imported.taxed != want or preview.taxed != want:
            raise CommandError(
                f"group taxed {imported.taxed} (preview {preview.taxed}), want {want}"
            )
        self._ok(
            f"preview wrote nothing ({preview.effects} effects shown); serving them "
            f"straddles the tax change like a rebuild"
        )
        if not shop.rebuild().identical:
            raise CommandError("a rebuild disagrees with the group just served")
        self._ok("a rebuild agrees with the group just served")

    def _vault(self) -> None:
        self.stdout.write("3. The vault — deny_database_access")
        clean = shop.locked_rebuild(sneaky=False)
        if clean.caught or not clean.guard_armed or not clean.effects:
            raise CommandError(f"the shop's handlers did not rebuild locked: {clean}")
        self._ok(f"locked rebuild of the shop's handlers: {clean.effects} effects")
        sneaky = shop.locked_rebuild(sneaky=True)
        if not sneaky.caught or "orders_ordersummary" not in sneaky.message:
            raise CommandError(f"the sneaky handler was not caught: {sneaky}")
        self._ok("a handler that reads the table was caught, SQL and all")

    def _ledger(self) -> None:
        self.stdout.write("4. The ledger — the django_rakaia admin")
        shop.place(shop.new_order())
        tried = shop.tear_out_a_page()
        if tried.listed != 200:
            raise CommandError(f"the admin's event list answered {tried.listed}")
        if (tried.add, tried.change, tried.delete) != (403, 403, 403):
            raise CommandError(f"the admin allowed a write: {tried}")
        if tried.bulk_delete_offered or not tried.still_there:
            raise CommandError(f"an event could be removed: {tried}")
        self._ok("a superuser sees the log; add, change and delete are refused")

    def _page(self) -> None:
        self.stdout.write("5. The page — /shop/")
        client = Client()
        page = client.get("/shop/")
        if page.status_code != 200 or b"Tea House" not in page.content:
            raise CommandError(f"/shop/ answered {page.status_code}")
        buttons = [
            ("reset", {}),
            ("place", {"items": {"TEA-GREEN": 2}}),  # 10.00, not a default tea
            ("bad", {}),
            ("twice", {}),
            ("crowd", {"size": 4, "preview": True}),
            ("crowd", {"size": 4}),
            ("rebuild", {}),
            ("tear", {}),
            ("vault", {"sneaky": True}),
        ]
        answers: dict[str, Any] = {}
        for action, body in buttons:
            answer = client.post(
                f"/shop/do/{action}/", body, content_type="application/json"
            )
            data = answer.json() if answer.status_code == 200 else {}
            if not {"result", "events", "table"} <= data.keys():
                raise CommandError(f"/shop/do/{action}/ answered {answer.status_code}")
            key = f"{action}-preview" if body.get("preview") else action
            answers[key] = data["result"]
        placed = answers["place"]
        if not placed["kept"] or placed["row"]["subtotal"] != "10.00":
            raise CommandError(f"the till ignored the basket: {placed}")
        if placed["receipts"] != 1:
            raise CommandError(f"a paid order queued {placed['receipts']} receipts")
        if answers["bad"]["kept"] or answers["twice"]["again"]["projected"]:
            raise CommandError("a refused or repeated order wrote something")
        if not (answers["crowd-preview"]["agrees"] and answers["crowd"]["agrees"]):
            raise CommandError(f"the group was mis-taxed: {answers['crowd']}")
        if not answers["rebuild"]["identical"]:
            raise CommandError("the rebuild button reports a disagreement")
        if not answers["vault"]["caught"] or answers["vault"]["orders"] != 1 + 1 + 4:
            raise CommandError(f"the vault button misreported: {answers['vault']}")
        state = client.get("/shop/state/").json()
        if [e["seq"] for e in state["events"]] != list(range(1 + 1 + 4)):
            raise CommandError(f"the log on the page is numbered wrong: {state}")
        if set(state["table"]) != {e["order_id"] for e in state["events"]}:
            raise CommandError("the table on the page does not match its log")
        self._ok(f"the page and its {len(buttons)} buttons answer")
