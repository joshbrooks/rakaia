"""
Lightweight ASGI request/response helpers.

No external dependencies — provides the minimal utilities needed for
the Durable Streams HTTP handler to work as a plain ASGI application.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Coroutine, Mapping
from typing import Any
from urllib.parse import parse_qs

# ASGI type aliases
#
# ASGI libraries type a scope and its events differently: plain dicts, mutable
# mappings, or one `TypedDict` per event. These accept all of them, which is why
# `Send` takes `Any` and the rest say `Mapping`; `tests/typing/server_apps.py`
# holds them to it.
Scope = Mapping[str, Any]
Message = Mapping[str, Any]
Receive = Callable[[], Awaitable[Message]]
Send = Callable[[Any], Awaitable[None]]
ASGIApp = Callable[[Scope, Receive, Send], Coroutine[Any, Any, None]]
"""A plain ASGI application: what `create_app` returns."""


class BodyTooLarge(Exception):
    """The request body went past the configured maximum."""


def limit_body(receive: Receive, max_bytes: int | None) -> Receive:
    """Wrap `receive` so reading more than `max_bytes` of body raises `BodyTooLarge`.

    Counts as the chunks arrive, so an oversize body is refused after the first
    chunk that crosses the line instead of after the whole body is in memory.
    `None` leaves `receive` alone.
    """
    if max_bytes is None:
        return receive
    seen = 0

    async def limited() -> Message:
        nonlocal seen
        message = await receive()
        seen += len(message.get("body", b""))
        if seen > max_bytes:
            raise BodyTooLarge(f"request body is over {max_bytes} bytes")
        return message

    return limited


async def read_body(receive: Receive) -> bytes:
    """Read the full request body from an ASGI receive callable."""
    body = b""
    while True:
        message = await receive()
        body += message.get("body", b"")
        if not message.get("more_body", False):
            break
    return body


def get_method(scope: Scope) -> str:
    """Get the HTTP method from an ASGI scope."""
    return scope.get("method", "GET").upper()


def get_path(scope: Scope) -> str:
    """Get the URL path from an ASGI scope."""
    return scope.get("path", "/")


def get_query_string(scope: Scope) -> str:
    """Get the raw query string from an ASGI scope."""
    return scope.get("query_string", b"").decode("latin-1")


def parse_query_params(query_string: str) -> dict[str, list[str]]:
    """Parse URL query parameters into a dict of key -> list of values."""
    return parse_qs(query_string, keep_blank_values=True)


def get_query_param(query_string: str, name: str) -> str | None:
    """Get a single query parameter value, or None if not present."""
    params = parse_qs(query_string, keep_blank_values=True)
    values = params.get(name)
    if values:
        return values[0]
    return None


def get_all_query_params(query_string: str, name: str) -> list[str]:
    """Get all values for a query parameter."""
    params = parse_qs(query_string, keep_blank_values=True)
    return params.get(name, [])


def get_header(scope: Scope, name: str) -> str | None:
    """
    Get a request header value by name (case-insensitive).

    ASGI headers are stored as list of (name, value) byte pairs, all lowercase.
    """
    name_lower = name.lower().encode("latin-1")
    for header_name, header_value in scope.get("headers", []):
        if header_name == name_lower:
            return header_value.decode("latin-1")
    return None


def make_headers(headers_dict: dict[str, str]) -> list[tuple[bytes, bytes]]:
    """Convert a dict of headers to ASGI header format."""
    return [
        (k.lower().encode("latin-1"), v.encode("latin-1"))
        for k, v in headers_dict.items()
    ]


async def send_response(
    send: Send,
    status: int,
    headers: dict[str, str] | None = None,
    body: bytes = b"",
) -> None:
    """Send a complete HTTP response."""
    response_headers = make_headers(headers or {})
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": response_headers,
        }
    )
    await send(
        {
            "type": "http.response.body",
            "body": body,
        }
    )


async def start_streaming_response(
    send: Send,
    status: int,
    headers: dict[str, str] | None = None,
) -> None:
    """Start a streaming HTTP response (for SSE)."""
    response_headers = make_headers(headers or {})
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": response_headers,
        }
    )


async def send_body_chunk(
    send: Send,
    data: bytes,
    more_body: bool = True,
) -> None:
    """Send a chunk of response body."""
    await send(
        {
            "type": "http.response.body",
            "body": data,
            "more_body": more_body,
        }
    )
