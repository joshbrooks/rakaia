"""Turn an event's stored bytes back into the dict a handler is given.

The log stores bytes; the framework works on dicts. Every framework reader of a
stream crosses that line here, so an event that is not JSON fails the same way
whichever reader finds it: an `UndecodableEventError` naming where the event
sits, never a bare `json.JSONDecodeError` that does not.
"""

from __future__ import annotations

import json
from typing import Any

from .errors import RakaiaError


class UndecodableEventError(RakaiaError, ValueError):
    """An event's stored bytes are not decodable JSON."""

    code = "undecodable_event"


def decode_event(
    data: bytes,
    *,
    stream_path: str | None = None,
    seq: int | None = None,
    offset: str | None = None,
) -> dict[str, Any]:
    """Decode one stored event, or raise `UndecodableEventError` saying where it is.

    Pass whatever the caller knows about the event's place: a replay knows the
    stream and the seq, a projection builder handed bare messages knows only
    each message's offset. Whatever is passed goes into the error message.
    """
    try:
        return json.loads(data)
    except (ValueError, UnicodeDecodeError) as exc:
        where = ""
        if seq is not None:
            where += f" at seq={seq}"
        if offset is not None:
            where += f" at offset={offset!r}"
        if stream_path is not None:
            where += f" in stream={stream_path!r}"
        raise UndecodableEventError(
            f"Cannot decode event{where} as JSON: {exc}"
        ) from exc
