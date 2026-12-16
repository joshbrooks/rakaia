"""A walkie-talkie served by `rakaia.create_app`: no Django, no database.

Every channel is a stream in a `JsonlStreamStore`, so it is a directory of
JSONL files under `RADIO_DIR` and survives a restart. The browser speaks the
Durable Streams protocol itself: `PUT` to open a channel, `POST` to talk,
`GET ?live=sse` to listen from any offset.

    uvicorn app:app --app-dir examples/walkie_talkie --port 8005 --lifespan off

`app` sends `/streams/...` to the protocol server with the prefix stripped,
`/disk` to a listing of the files behind a channel, and everything else to the
page. The access check lets anyone open, talk and listen, and refuses to delete
a channel: what was said stays said.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any
from urllib.parse import unquote

from rakaia import create_app
from rakaia.jsonl_store import JsonlStreamStore
from rakaia.protocol_server import ServerOptions

HERE = Path(__file__).parent
PREFIX = "/streams"
SEGMENT_SIZE = 5  # small, so the page shows a new file starting every 5 messages


def refuse_delete(scope: dict[str, Any], action: str) -> Any:  # noqa: ARG001
    """`ServerOptions.authorize`: every action but deleting a channel."""
    if action == "delete":
        return 403, b"Channels are kept: nobody can delete one."
    return None


def build(root: str | Path) -> Any:
    """The whole server: the protocol under /streams, the files, the page."""
    store = JsonlStreamStore(root, segment_size=SEGMENT_SIZE)
    streams = create_app(store, ServerOptions(authorize=refuse_delete))
    page = (HERE / "index.html").read_bytes()

    async def app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "http":  # nothing to do at startup or shutdown
            return
        path = scope["path"]
        if path.startswith(PREFIX + "/"):
            # The protocol server reads the stream id from the path, so the
            # mount prefix comes off here; nothing upstream strips it.
            await streams({**scope, "path": path[len(PREFIX) :]}, receive, send)
            return
        if path == "/disk":
            await _send(send, "application/json", json.dumps(_disk(store)).encode())
            return
        await _send(send, "text/html; charset=utf-8", page)

    return app


def _disk(store: JsonlStreamStore) -> dict[str, list[dict[str, Any]]]:
    """Each channel's segment files and how many lines each holds."""
    channels: dict[str, list[dict[str, Any]]] = {}
    for directory in sorted(store.root.iterdir()):
        segments = sorted(directory.glob("*.jsonl"))
        if not segments:
            continue
        channels[unquote(directory.name)] = [
            {"file": f.name, "lines": len(f.read_bytes().splitlines())}
            for f in segments
        ]
    return channels


async def _send(send: Any, content_type: str, body: bytes) -> None:
    await send(
        {
            "type": "http.response.start",
            "status": 200,
            "headers": [(b"content-type", content_type.encode())],
        }
    )
    await send({"type": "http.response.body", "body": body})


app = build(os.environ.get("RADIO_DIR", HERE / "radio-data"))
