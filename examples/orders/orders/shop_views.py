"""The tea shop page (`/shop/`, `just shop`): four stations over `orders/shop.py`.

`shop_page` serves the page; `shop_state` and `shop_action` are the JSON it
talks to. Every action calls one function in `orders/shop.py`, the same one
`manage.py demo_shop` checks in CI, and answers with its result and the new
state of the log and the table.
"""

from __future__ import annotations

import json
from dataclasses import asdict
from typing import Any

from django.http import HttpRequest, HttpResponse, JsonResponse
from django.shortcuts import render
from django.views.decorators.csrf import ensure_csrf_cookie
from django.views.decorators.http import require_GET, require_POST

from . import shop
from .seed import TAX_CHANGE_SEQ


def _state() -> dict[str, Any]:
    shop.ensure()
    return {
        "events": shop.events(),
        "table": shop.table(),
        "tax_change_seq": TAX_CHANGE_SEQ,
    }


@require_GET
@ensure_csrf_cookie
def shop_page(request: HttpRequest) -> HttpResponse:
    shop.ensure_shopkeeper()
    return render(
        request,
        "orders/shop.html",
        {
            "menu": shop.MENU,
            "tax_change_seq": TAX_CHANGE_SEQ,
            "shopkeeper": shop.SHOPKEEPER,
            "shopkeeper_password": shop.SHOPKEEPER_PASSWORD,
        },
    )


@require_GET
def shop_state(request: HttpRequest) -> JsonResponse:  # noqa: ARG001
    return JsonResponse(_state())


def _basket(body: dict[str, Any]) -> dict[str, int]:
    items = body.get("items") or {}
    return {
        sku: max(1, min(9, int(qty))) for sku, qty in items.items() if sku in shop.MENU
    } or {"TEA-EARL": 1}


@require_POST
def shop_action(request: HttpRequest, action: str) -> JsonResponse:
    body = json.loads(request.body or b"{}")
    result: Any
    if action == "place":
        result = asdict(shop.place(shop.new_order(_basket(body))))
    elif action == "bad":
        result = asdict(shop.place(shop.malformed_order()))
    elif action == "twice":
        first, again = shop.send_twice(shop.new_order(_basket(body)))
        result = {"first": asdict(first), "again": asdict(again)}
    elif action == "rebuild":
        result = asdict(shop.rebuild())
    elif action == "crowd":
        size = max(1, min(12, int(body.get("size", 6))))
        served = shop.serve_crowd(shop.crowd(size), preview=bool(body.get("preview")))
        result = asdict(served) | {"agrees": served.agrees}
    elif action == "vault":
        result = asdict(shop.locked_rebuild(sneaky=bool(body.get("sneaky"))))
    elif action == "tear":
        result = asdict(shop.tear_out_a_page())
    elif action == "reset":
        shop.reset()
        result = {}
    else:
        return JsonResponse({"error": f"no such action: {action}"}, status=404)
    return JsonResponse({"result": result, **_state()})
