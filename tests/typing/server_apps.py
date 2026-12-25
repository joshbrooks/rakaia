"""How an app calls the server half, as its type checker sees it.

Never run: `just typecheck` checks it. A line marked `pyright: ignore` must be an
error, and stops being accepted as soon as it is not.
"""
# pyright: reportUnnecessaryTypeIgnoreComment=error

import asyncio
from typing import Any, assert_type

import uvicorn
from asgiref.typing import (
    ASGIApplication,
    ASGIReceiveCallable,
    ASGISendCallable,
    Scope,
)

from django_rakaia import DjangoStreamStore, get_asgi_app
from rakaia import (
    JsonlStreamStore,
    ServerOptions,
    StreamServerStore,
    StreamStore,
    create_app,
)


def refuse_delete(scope: dict[str, Any], action: str) -> Any:
    return (403, b"no") if action == "delete" else None


async def refuse_everything(scope: dict[str, Any], action: str) -> Any:
    return 403, b"no"


create_app(StreamStore(), ServerOptions(authorize=refuse_delete))
create_app(JsonlStreamStore("logs"), ServerOptions(authorize=refuse_everything))
create_app(DjangoStreamStore())
create_app("not a store")  # pyright: ignore[reportArgumentType]

standard_app: ASGIApplication = create_app()
uvicorn.run(create_app())
uvicorn.run(get_asgi_app())


async def mounted(
    scope: Scope, receive: ASGIReceiveCallable, send: ASGISendCallable
) -> None:
    await create_app()(scope, receive, send)


async def untyped_mount(scope: dict[str, Any], receive: Any, send: Any) -> None:
    await get_asgi_app()({**scope, "path": "/orders"}, receive, send)


async def dict_send(message: dict[str, Any]) -> None: ...


async def dict_receive() -> dict[str, Any]:
    return {}


asyncio.run(create_app()({"type": "http"}, dict_receive, dict_send))


class OlderStore(StreamStore):
    """A store whose `run_sync` was written before it returned a real type."""

    async def run_sync(self, fn: Any, *args: Any, **kwargs: Any) -> Any:
        return fn(*args, **kwargs)


create_app(OlderStore())


async def run_sync_keeps_the_result_type(store: StreamServerStore) -> None:
    assert_type(await store.run_sync(store.has, "orders"), bool)
    await store.run_sync(store.has, 1)  # pyright: ignore[reportArgumentType]
