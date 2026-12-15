"""
Django-side ``replay`` convenience.

``rakaia.replay()`` is framework-agnostic: it takes an executor and, for
staged replays, a reader. From Django both of those are always the same pair —
``DjangoExecutor`` writes the projections and ``DjangoProjectionReader`` reads
them back for stage > 0 handlers and reducers. ``replay_stream`` fills those in
so a staged replay does not fail with "stage > 0 but no reader" just because the
caller didn't wire the Django reader by hand (see issue #68).

    from django_rakaia.replay import replay_stream

    replay_stream("submissions:42")                 # applies via the ORM
    replay_stream("submissions:42", executor=CollectingExecutor())  # dry run

Everything else is forwarded to ``rakaia.replay`` unchanged.

``append_and_project`` is the write-time counterpart: it appends one event and
runs the stream's handlers on just that event, in the same transaction.
"""

from __future__ import annotations

from django.db import transaction

from rakaia.effects import Executor
from rakaia.protocols import ProjectionReader, ReadableStore
from rakaia.registry import HandlerRegistry, UpcasterRegistry
from rakaia.replaying import (
    OnDriftPolicy,
    ReplayResult,
    replay,
    replay_numbered_from,
)
from rakaia.types import AppendOptions, AppendResult, StreamMessage

from .django_store import DjangoStreamStore
from .effect_executor import DjangoExecutor
from .projection_reader import DjangoProjectionReader
from .store import get_store


def replay_stream(
    stream_path: str,
    *,
    executor: Executor | None = None,
    reader: ProjectionReader | None = None,
    handler_registry: HandlerRegistry | None = None,
    upcaster_registry: UpcasterRegistry | None = None,
    start_seq: int = 0,
    end_seq: int | None = None,
    event_match: str | None = None,
    on_drift: OnDriftPolicy = "warn",
    store: ReadableStore | None = None,
) -> ReplayResult:
    """Replay ``stream_path`` through the Django executor + reader by default.

    ``executor`` defaults to ``DjangoExecutor()`` (pass a ``CollectingExecutor``
    for a dry run) and ``reader`` to ``DjangoProjectionReader()``, so a staged
    replay works without the caller wiring the reader. ``store`` defaults to the
    Django global store. All other arguments match ``rakaia.replay``.
    """
    return replay(
        store=store if store is not None else get_store(),
        stream_path=stream_path,
        executor=executor if executor is not None else DjangoExecutor(),
        handler_registry=handler_registry,
        upcaster_registry=upcaster_registry,
        start_seq=start_seq,
        end_seq=end_seq,
        event_match=event_match,
        on_drift=on_drift,
        reader=reader if reader is not None else DjangoProjectionReader(),
    )


def append_and_project(
    stream_path: str,
    data: bytes,
    options: AppendOptions | None = None,
    *,
    store: DjangoStreamStore | None = None,
    handler_registry: HandlerRegistry | None = None,
    upcaster_registry: UpcasterRegistry | None = None,
    event_match: str | None = None,
    on_drift: OnDriftPolicy = "warn",
) -> tuple[AppendResult, ReplayResult]:
    """Append `data` to `stream_path` and run its handlers on that event, in one
    transaction on the store's database alias.

    Either the event and every row its handlers write commit together, or, if
    the append is refused or a handler raises, neither does. Handlers are chosen
    by the event's position in the stream, as a full ``replay_stream`` would
    choose them, and the executor and reader target the store's alias. A closed
    stream or a producer retry already seen writes and projects nothing, without
    raising: ``message`` is None and the `ReplayResult` is empty. External effects
    are returned, not sent.

    Stage > 0 handlers and reducers see only the rows already in the tables, as
    in a replay that starts partway through. ``store`` defaults to `get_store()`
    and must be a `DjangoStreamStore`; any other store cannot share a
    transaction with the projection, so it raises `TypeError`.
    """
    chosen = store if store is not None else get_store()
    if not isinstance(chosen, DjangoStreamStore):
        raise TypeError(
            "append_and_project needs a DjangoStreamStore, so the event and its "
            f"rows commit together; got {type(chosen).__name__}. "
            'Set RAKAIA_STORE = "durable" or pass store=.'
        )
    using = chosen._using
    with transaction.atomic(using=using):
        appended = chosen.append(stream_path, data, options)
        if appended.message is None:
            return appended, ReplayResult()
        first_seq, messages = chosen._just_appended(stream_path, data)
        projected = replay_numbered_from(
            _JustAppended(messages),
            stream_path,
            DjangoExecutor(using=using),
            first_seq=first_seq,
            handler_registry=handler_registry,
            upcaster_registry=upcaster_registry,
            event_match=event_match,
            on_drift=on_drift,
            reader=DjangoProjectionReader(using=using),
        )
    return appended, projected


class _JustAppended:
    """A `ReadableStore` holding only the messages one append stored."""

    def __init__(self, messages: list[StreamMessage]) -> None:
        self._messages = messages

    def read(
        self, path: str, offset: str | None = None
    ) -> tuple[list[StreamMessage], bool]:
        # Read once, whole, by `replay_numbered_from`; there is one path and
        # nothing to resume from.
        del path, offset
        return list(self._messages), True
