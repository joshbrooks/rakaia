"""
Structural protocols for pluggable storage and projection backends — the
extension seams of the event-sourcing framework (ADR 0002).

`replay()` only ever *reads* a stream, so it depends on the narrow
`ReadableStore` protocol rather than the concrete in-memory `StreamStore`.
Producers and the meta-stream registry additionally *write*, captured by
`WritableStore`. Subscribers additionally need the head offset, captured by
`CursorStore`. Staged handlers read committed projections through
`ProjectionReader`. Any backend satisfying the relevant protocol — the in-memory
`StreamStore`, a durable DB-backed store, or a third-party one — plugs in.

All store-facing protocols live here so they read as one coherent seam:
`ReadableStore` (read), `WritableStore` (+ create/append/has), `CursorStore`
(+ get_current_offset). `OutcomeStore` keeps what a cursor cannot say — which
events a consumer failed to apply (ADR 0007) — and is separate because a backend
may hold outcomes somewhere other than its events.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterable
from typing import Any, Protocol, runtime_checkable

from .outcomes import Outcome
from .types import (
    AppendOptions,
    AppendResult,
    CloseResult,
    Offset,
    StreamMessage,
    StreamNotFound,
)
from .types import Stream as StreamMetadata


@runtime_checkable
class ReadableStore(Protocol):
    """A store `replay()` can read events from.

    **Offset contract** (Durable Streams protocol §6). A ``StreamMessage.offset``
    is an **opaque, lexicographically-sortable** token that marks a position in a
    stream, and successive appends to one stream yield strictly increasing
    offsets. Its byte *format* is store-specific — the in-memory `StreamStore`
    uses a compound ``{read_seq}_{byte}`` string, `DjangoStreamStore` a zero-padded
    integer — so consumers **MUST** treat an offset as opaque: pass it back to
    ``read(path, offset=…)`` to resume, and compare offsets from *the same store*
    lexicographically for ordering. Do **not** parse one (no ``int(offset)``);
    that couples you to one backend and breaks portability. For a monotonic
    per-event number, use the event's position in the read sequence or an envelope
    field — not the offset.
    """

    def read(
        self, path: str, offset: Offset | None = None
    ) -> tuple[list[StreamMessage], bool]:
        """Return ``(messages, up_to_date)`` for `path`, ordered oldest-first.

        With no `offset`, returns every message; with an `offset`, returns the
        messages after it (offsets are opaque — see the class docstring). Raises
        `StreamNotFound` (a `KeyError` subclass) if the stream does not exist.
        A bare `KeyError` still satisfies the framework contract, but the HTTP
        server maps only the named failure to a 404 — anything else is a 500.
        """
        ...


@runtime_checkable
class WritableStore(ReadableStore, Protocol):
    """A store the event-sourcing framework both writes to and reads from.

    This is the **framework** store surface — what producers and the meta-stream
    registry rely on: create a stream, append enveloped events, check existence,
    and read them back (inherited from `ReadableStore`). It deliberately excludes
    the Durable Streams **protocol-server** lifecycle (producer epoch/seq
    fencing, close, TTL, long-poll), which is not required to
    back `replay()`/projections. That lifecycle is `StreamServerStore` below.
    See ADR 0002.

    `append` and `append_many` return `AppendResult`, and every store in this
    package does. `create` returns whatever the store has to hand, which differs
    between stores, so it is typed `object`. The read-back behaviour is exercised
    by the shared conformance suite (`rakaia/testing/store_contract.py`).
    """

    def has(self, path: str) -> bool:
        """Whether a stream exists at `path`."""
        ...

    def create(self, path: str) -> object:
        """Idempotently create the stream at `path`. `append` requires it to exist.

        Only idempotent creation by `path` is part of the contract. Concrete
        stores may accept extra keyword-only options (content type, TTL, …) via
        their own richer signatures — deliberately *not* on this protocol, so a
        backend that ignores such an option (e.g. `DjangoStreamStore`) can't be
        called with it through the `WritableStore` type and silently no-op.
        `StreamServerStore` widens this with the full option set, which every
        server store must honour.
        """
        ...

    def append(
        self, path: str, data: bytes, options: AppendOptions | None = None
    ) -> AppendResult:
        """Append one (optionally enveloped) event to `path`.

        Raises `StreamNotFound` (a `KeyError`) if the stream does not exist —
        the one exception every `WritableStore` must raise. A store that also
        implements `StreamServerStore` has further outcomes (closed stream,
        content-type and Stream-Seq conflicts); those belong to that contract,
        and both current stores share them.

        The envelope — `label` and `metadata` on `options` (an `AppendOptions`) —
        is recorded and read back by `read`; ambient `provenance()` merges under
        explicit metadata.
        """
        ...

    def append_many(
        self, path: str, events: Iterable[tuple[bytes, AppendOptions | None]]
    ) -> list[AppendResult]:
        """Append an ordered batch of `(data, options)` events, returning one
        result per item in input order.

        Semantically identical to calling `append` once per item — same
        `StreamNotFound`-if-missing guarantee and same per-event envelope handling —
        but a backend may collapse the batch into a single transaction (the
        durable `DjangoStreamStore` does, which is the point). An empty batch is
        a no-op returning `[]`.
        """
        ...


@runtime_checkable
class StreamServerStore(WritableStore, Protocol):
    """A store that can back a Durable Streams **protocol server**.

    `WritableStore` is what `replay()` and projections need. This is the wider
    surface `rakaia.protocol_server.create_app` needs: everything in `WritableStore`,
    plus the protocol lifecycle — producer epoch/seq fencing, close, the TTL
    sliding window, and a read that leaves that window alone. Every method but
    `run_sync` is synchronous: the server decides when to leave the event loop,
    and does long-poll and response framing itself, so a store only answers
    questions about its own state (#323).

    A store that can tell when a stream changes can also define
    `new_messages_event(path)` (see `SignalsNewMessages`) so a long-poll wakes
    the moment a message lands instead of on the server's next poll.

    Failures are the named ones in `rakaia.types` (`StreamNotFound`,
    `SequenceConflict`, …); a server maps them to statuses by type, so an
    implementation raising a bare `ValueError` will surface as a 500.

    The shared conformance suite for this surface is
    `rakaia/testing/server_store_contract.py`.
    """

    async def run_sync[**P, T](
        self, fn: Callable[P, T], *args: P.args, **kwargs: P.kwargs
    ) -> T:
        """Run one of this store's synchronous calls from async code.

        A protocol server is an async application, but most of this surface is
        synchronous. How that sync work should be run is the store's business,
        not the server's: an in-memory store just calls through, while a store
        on a database must hand the work to a thread — Django, for one, refuses
        ORM access from an async context outright.

        Naming it here is what lets one server drive both. The server never
        calls a sync store method directly; it calls it through this.
        """
        ...

    def create(
        self,
        path: str,
        *,
        content_type: str | None = None,
        ttl_seconds: int | None = None,
        expires_at: str | None = None,
        initial_data: bytes | None = None,
        closed: bool = False,
    ) -> object:
        """Idempotently create the stream at `path`, with protocol options.

        Widens `WritableStore.create` — which deliberately declares only
        `path`, so framework callers can't pass options a backend ignores. A
        protocol server *does* pass them (`PUT` carries content type, TTL,
        expiry, an initial body, and `Stream-Closed`), so a server store must
        accept the full keyword surface. Raises `StreamConfigConflict` if the
        stream exists with a different configuration. A stream whose expiry has
        already passed is still created.
        """
        ...

    def read(
        self, path: str, offset: Offset | None = None, *, limit: int | None = None
    ) -> tuple[list[StreamMessage], bool]:
        """`ReadableStore.read`, plus a page size.

        With `limit=None` this is exactly `ReadableStore.read`: every message
        after `offset`, and `up_to_date` true. With a `limit` (at least 1) it
        returns at most that many, oldest first, and `up_to_date` is false when
        more messages remain after the last one returned — the protocol's
        partial read, which the server answers without `Stream-Up-To-Date` so
        the client carries on from the last offset (#289). A `limit` below 1
        raises `ValueError`.

        Widened here rather than on `ReadableStore` on purpose. The framework
        callers of `read` — replay, rebuild, migration, subscriptions — take the
        first element and ignore `up_to_date`, so a page handed to one of them
        would be read as the whole stream and the rest silently dropped. Only
        the protocol server, which does honour `up_to_date`, asks for pages.

        The default is for callers, not implementers: an implementation must
        accept both `read(path)` and `read(path, limit=…)`. The framework
        callers above make the first call on the same store, and the protocol
        server always makes the second — `limit=None` included, when
        `read_page_size` is off — so a `read` without the keyword fails with
        `TypeError` on the first catch-up read. Dropping the default here to say
        so would break the override of `ReadableStore.read` (#312).
        """
        ...

    def get(self, path: str) -> StreamMetadata | None:
        """The stream at `path`, or `None` if absent or expired.

        Returns `rakaia.types.Stream` — **metadata only**, and the same type from
        every backend. Not the backend's own row: a protocol server is async and
        reads these fields outside the `run_sync` bridge, so anything lazy (an
        ORM row issuing a query at attribute access) would fail there. Resolve
        everything inside the sync call and hand it over inert.

        Declared here rather than left as `Any` because it has already gone
        wrong: `DjangoStreamStore.get` once returned its ORM row, and nothing —
        not this protocol, not the conformance suite, which only checked
        `hasattr` — noticed when it changed. A consumer holding the row broke.
        `messages` is always empty; read the stream with `read()`.
        """
        ...

    def touch(self, path: str) -> None:
        """Extend the TTL sliding window for `path`. No-op if absent or if the
        stream has no TTL. Used for activity that doesn't otherwise mutate the
        stream, such as a caught-up `GET ?offset=now`."""
        ...

    def delete(self, path: str) -> bool:
        """Delete the stream, cancelling any pending long-polls. Returns whether
        it existed. Offsets stay globally monotonic across delete+recreate: a
        recreated path resumes numbering above the retired high mark."""
        ...

    def check_protocol_delete(self, path: str) -> None:
        """Raise `DeleteNotAllowed` if a client may not delete `path`.

        The server calls this before `delete` and answers a refusal with 405,
        while `delete` itself stays callable from Python. A store with no such
        policy implements it as a no-op.
        """
        ...

    def peek(self, path: str, offset: Offset | None) -> list[StreamMessage]:
        """Every message after `offset`, without extending the TTL window.

        For a caller that only looks. `read` counts as activity, so a look
        repeated while waiting would keep a stream with a TTL alive. Raises
        `StreamNotFound` if the stream is absent or expired.
        """
        ...

    def close_stream(
        self,
        path: str,
        *,
        producer_id: str | None = None,
        producer_epoch: int | None = None,
        producer_seq: int | None = None,
    ) -> CloseResult | None:
        """Close `path`, returning a `CloseResult` (or `None` if absent).

        Idempotent: closing an already-closed stream reports the same final
        offset rather than failing. With all three producer arguments the close
        is fenced exactly like an append carrying them, and the result's
        `producer_result` reports the verdict; a retry of the closing tuple
        reports `already_closed`. A server passes them only when all three are
        present.
        """
        ...


@runtime_checkable
class TaggedReads(Protocol):
    """An optional extra for a store that can return the events carrying given tags.

    `StreamServerStore` can only answer "everything after this point"; this asks
    for the events a producer tagged (`AppendOptions.tags`), whenever they were
    written. It is separate so a store written before it exists is not broken.
    The shared checks are `rakaia/testing/tagged_reads_contract.py`.
    """

    def read_tagged(
        self,
        path: str,
        *tags: str,
        newest_first: bool = False,
        limit: int | None = None,
    ) -> list[StreamMessage]:
        """The messages in `path` that carry **every** one of `tags`.

        Oldest first, or newest first with `newest_first`; `limit` then keeps the
        first that many in that order. Each message is the one `read` returns for
        that event. Like `peek`, it does not extend the TTL window. Raises
        `StreamNotFound` if the stream is absent or expired, and `ValueError` for
        no tags, a tag no event could carry, or a `limit` below 1.
        """
        ...


@runtime_checkable
class SignalsNewMessages(Protocol):
    """An optional extra for a `StreamServerStore` whose appends happen in the
    server's own process.

    The server's long-poll otherwise polls with `peek`. A store with this
    method hands back an event that is set when the next message lands on
    `path` (or the stream is closed or deleted), and the server waits on that
    instead. The event must be set on the server's event loop: a store whose
    writes happen elsewhere has to hand each change to that loop, as
    `DjangoStreamStore` does with Postgres `LISTEN`. The server asks for the
    event before it reads, so a message landing between the read and the wait
    still wakes it. None means the store cannot signal right now, and the
    server polls for that pass.
    """

    def new_messages_event(self, path: str) -> asyncio.Event | None:
        """An event set on the next change to `path`, or None to poll."""
        ...


@runtime_checkable
class ReportsCreated(Protocol):
    """An optional extra for a store that can say whether a create made the stream.

    `create` answers a repeat with the stream that is already there, so its caller
    cannot tell which happened. Looking first does not settle it when two requests
    create one stream at once, and a client told "created" believes the body it sent
    was stored. A server falls back to looking first for a store without this.
    """

    def get_or_create(
        self,
        path: str,
        *,
        content_type: str | None = None,
        ttl_seconds: int | None = None,
        expires_at: str | None = None,
        initial_data: bytes | None = None,
        closed: bool = False,
    ) -> tuple[StreamMetadata, bool]:
        """`create`, returning the stream as `get` would and whether this call made it.

        The stream is returned even when it has already expired, which `get` hides.
        """
        ...


def create_and_report(
    store: StreamServerStore, path: str, **options: Any
) -> tuple[StreamMetadata, bool]:
    """Create `path` on any server store: the stream, and whether this call made it.

    A store without `ReportsCreated` is asked whether the stream exists first, so a
    create racing another there may report wrongly. If its `create` returns no
    `Stream` either, one that has already expired raises `StreamNotFound`.
    """
    if isinstance(store, ReportsCreated):
        return store.get_or_create(path, **options)
    created = not store.has(path)
    made = store.create(path, **options)
    stream = store.get(path)
    if stream is None:
        # Already expired, so only what `create` returned still describes it.
        if not isinstance(made, StreamMetadata):
            raise StreamNotFound(f"Stream not found: {path}")
        stream = made
    return stream, created


@runtime_checkable
class ReportsGeneration(Protocol):
    """An optional extra for a store that stamps each creation of a stream.

    The stamp (the glossary's *stream stamp*) changes when a stream is deleted or
    expires and is created again, which its rising offsets do not show. A consumer
    keeps it beside its cursor to notice that its stream was replaced (#350), and
    `StampedOffsetStore` builds its offsets from it. A store without it still
    works; its consumers just cannot report ``replaced``.
    """

    def get_generation(self, path: str) -> str | None:
        """The stream's stamp, or None if it is absent or expired."""
        ...


@runtime_checkable
class AdoptsGeneration(Protocol):
    """An optional extra for a store that can take another store's stream stamp.

    For `rakaia.migrate` alone: a copy that kept every offset is the same log, so
    it keeps the original's stamp, and a consumer that has run before carries on
    rather than reporting the stream as replaced.
    """

    def adopt_generation(self, path: str, generation: str) -> None:
        """Give the stream at `path` the stamp `generation`."""
        ...


@runtime_checkable
class ReportsSeq(Protocol):
    """An optional extra for a store that can say where an offset falls in a stream.

    Handlers are chosen by an event's seq, its place counting from 0 in what
    ``read(path)`` returns, but offsets are opaque, so without this a caller has
    to read the whole stream and count. `django_rakaia.append_and_project` uses
    it to number the events an append just stored.
    """

    def seq_of(self, path: str, offset: Offset | None) -> int:
        """How many of `path`'s messages are at or before `offset`.

        That is the seq of the first message ``read(path, offset)`` returns: 0
        for no offset or ``"-1"``, and the stream's length for its current
        offset (``get_current_offset``). Raises as ``read`` does for a missing
        stream or an offset this store did not issue.
        """
        ...


@runtime_checkable
class ListsStreams(Protocol):
    """An optional extra for a store that can list every stream it holds.

    The store protocols describe one stream at a time; `rakaia.migrate.migrate_all`
    needs this to know what to copy.
    """

    def list_paths(self) -> list[str]:
        """Every stream path, in the store's own order."""
        ...


@runtime_checkable
class CursorStore(ReadableStore, Protocol):
    """A `ReadableStore` that also exposes its current head offset — what a
    subscriber (`poll()`) needs to detect new messages and a rewound log."""

    def get_current_offset(self, path: str) -> str | None:
        """The offset after the last message, or None if the stream is absent."""
        ...


@runtime_checkable
class OutcomeStore(Protocol):
    """Somewhere durable to keep outcomes.

    Sits beside `CursorStore` for the same reason: the decision about what to
    record is store-agnostic, and only the keeping of it is backend-shaped. A
    backend may implement this on the same object as its stream store or on a
    separate one; nothing here assumes either.

    A database-backed implementation should expose the alias it writes on as a
    public ``using`` attribute. `django_rakaia.consumer` reads it to know which
    connection must not already be inside the caller's transaction, and a store
    that spells it some other way is silently left unguarded.
    """

    def record(self, outcome: Outcome) -> None:
        """Append `outcome`. Never updates an existing row — a repeat is a new
        `attempt`."""
        ...

    def latest(self, consumer: str, stream_path: str) -> list[Outcome]:
        """The most recent outcome per **subject**, newest attempt winning.

        This is how "what is still failing?" is asked. A subject whose latest
        outcome is `skipped` is not failing; one with no outcome at all never
        failed. Ordered by offset — `stage="append"` entries have none and come
        last — then by subject, so the order is total rather than insertion-order.

        Per subject and not per offset, because the outcomes that matter most are
        exactly the ones with no offset to key on: a refused event never reached
        the log. Keying on the offset made every refusal on a stream collapse into
        one row.
        """
        ...


@runtime_checkable
class ProjectionReader(Protocol):
    """Read-only view over materialised projections.

    During staged replay, `replay()` passes a reader to every stage > 0 handler
    as its second argument, so the handler can resolve facts that earlier stages
    produced (e.g. link a form to the reference entity another form created).
    `replay()` never calls these methods itself — it only forwards the reader —
    so backends are free to shape it to their storage; the Django integration
    provides one over `apps.get_model(...).objects`. Because a reader only ever
    reads committed projections (themselves a pure function of the log), a
    handler using it stays deterministic.
    """

    def get(self, model_label: str, /, **lookup: Any) -> Any | None:
        """Return the single row matching `lookup`, or None."""
        ...

    def filter(self, model_label: str, /, **lookup: Any) -> Any:
        """Return the rows matching `lookup` (a queryset-like iterable)."""
        ...

    def query(self, model_label: str, /) -> Any:
        """Return all rows of the model (a queryset-like iterable)."""
        ...
