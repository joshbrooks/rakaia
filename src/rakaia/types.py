"""
Core types for the Durable Streams server.

Defines the data structures that represent streams, messages, producer state,
and protocol constants.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any, Literal, NamedTuple, NewType, TypedDict

# =============================================================================
# Protocol constants
# =============================================================================

# Response/request header names
STREAM_NEXT_OFFSET_HEADER = "stream-next-offset"
STREAM_CURSOR_HEADER = "stream-cursor"
STREAM_UP_TO_DATE_HEADER = "stream-up-to-date"
STREAM_CLOSED_HEADER = "stream-closed"
STREAM_SEQ_HEADER = "stream-seq"
STREAM_TTL_HEADER = "stream-ttl"
STREAM_EXPIRES_AT_HEADER = "stream-expires-at"
STREAM_SSE_DATA_ENCODING_HEADER = "stream-sse-data-encoding"

# Producer headers
PRODUCER_ID_HEADER = "producer-id"
PRODUCER_EPOCH_HEADER = "producer-epoch"
PRODUCER_SEQ_HEADER = "producer-seq"
PRODUCER_EXPECTED_SEQ_HEADER = "producer-expected-seq"
PRODUCER_RECEIVED_SEQ_HEADER = "producer-received-seq"

# Query parameter names
OFFSET_QUERY_PARAM = "offset"
LIVE_QUERY_PARAM = "live"
CURSOR_QUERY_PARAM = "cursor"

# SSE control event field names (camelCase per protocol)
SSE_OFFSET_FIELD = "streamNextOffset"
SSE_CURSOR_FIELD = "streamCursor"
SSE_UP_TO_DATE_FIELD = "upToDate"
SSE_CLOSED_FIELD = "streamClosed"

Offset = NewType("Offset", str)
"""A position in a stream, as a store issued it.

It is plain text when the code runs. The separate name lets a type checker notice an
offset swapped with a stream path or a consumer name. Wrap text that came from outside,
such as a request or your own table: ``Offset(row.position)``. Compare offsets with
`rakaia.offsets.after` rather than by reading a number out of one.
"""

# Offset format: zero-padded 16-digit numbers separated by underscore
INITIAL_OFFSET = Offset("0000000000000000_0000000000000000")

# `VALID_OFFSET_PATTERN` used to live here. It enumerated rakaia's own two
# formats, which made it a *format* check wearing a *syntax* check's docstring,
# and it is now `rakaia.offsets.is_syntactically_valid` — the last of a stream
# position's rules to move there (#206, #226). Nothing in this module decides
# what an offset may look like any more.

# Default port for standalone servers
DEFAULT_PORT = 4437

# Producer state TTL: 7 days (in seconds)
PRODUCER_STATE_TTL_SECONDS = 7 * 24 * 60 * 60


# =============================================================================
# Store failures
# =============================================================================
#
# The closed set of failures a store raises and a protocol server maps to a
# status. Before these existed the mapping was a chain of substring tests over
# `str(e)` in `protocol_server.py`, so an f-string reworded in `store.py` silently
# turned a 4xx into an unhandled 500 — and any other store implementation had
# to reproduce five exact English strings to get the same statuses. Naming them
# makes the mapping a lookup and the contract something a store can be tested
# against.
#
# Each subclasses the builtin it replaced (`KeyError` / `ValueError`), so code
# and tests that caught those keep working.


class StreamError(Exception):
    """Base for store failures a protocol server maps to a status."""


class StreamNotFound(StreamError, KeyError):
    """The stream does not exist, or has expired."""


class StreamClosed(StreamError):
    """An append names a stream that has been closed, and the writer has no
    result to carry the refusal back in (a model save), so it raises."""


class StreamConfigConflict(StreamError, ValueError):
    """A create names an existing stream with a different configuration."""


class SequenceConflict(StreamError, ValueError):
    """An append's `Stream-Seq` is not above the stream's last seq."""


class ContentTypeMismatch(StreamError, ValueError):
    """An append's content type disagrees with the stream's."""


class ExpectedCountMismatch(StreamError, ValueError):
    """An append's `expected_count` is not how many messages the stream holds.

    Someone else wrote to the stream after the writer read it. ``expected`` is
    what the append said and ``actual`` what the stream held; read again, decide
    again, and retry with the new count.
    """

    def __init__(self, expected: int, actual: int) -> None:
        super().__init__(
            f"Expected count mismatch: expected {expected} messages, "
            f"the stream holds {actual}"
        )
        self.expected = expected
        self.actual = actual


class InvalidJson(StreamError, ValueError):
    """A JSON-mode payload did not parse."""


class EmptyJsonArray(StreamError, ValueError):
    """A JSON-mode append carried an empty array."""


class OffsetGone(StreamError):
    """An offset from another copy of the stream, or past its end.

    Raised by `StampedOffsetStore` when an offset's stamp is not the stream's
    current one: the stream was created again, or the app restored. The server
    answers ``410 Gone``, which tells a client to read again from ``-1``.
    """


class InvalidOffset(StreamError, ValueError):
    """An offset is syntactically valid but not one this store can read.

    `offsets.is_syntactically_valid` is the guard shared by every server; it
    cannot tell whether a given token is an offset *this* store issued, because
    the protocol makes offsets opaque rather than uniform (§6) — it only refuses
    what no store could have issued. A store that cannot interpret the token
    must say so, rather than parse it into some other position and read the
    wrong window.
    """


class ExpiryNotAllowed(StreamError, ValueError):
    """A create asked for a TTL or an expiry on a store whose streams are permanent.

    Raised by a store built with ``permanent=True``, which on `DjangoStreamStore`
    is `RAKAIA_PERMANENT_STREAMS` by default. The protocol server answers it with `400 Bad Request`, as the spec does for
    creation headers a server will not accept.
    """


class DeleteNotAllowed(StreamError):
    """A client asked to delete a stream on a store whose streams are permanent.

    Raised from a store's `check_protocol_delete`, which a protocol server calls
    before `delete`, and from a permanent store's `delete` unless it is called
    with `force=True`. The server answers `405 Method Not Allowed`, the status the spec names for a delete the
    server does not support.
    """


# =============================================================================
# The event-sourcing envelope
# =============================================================================

ChangeLabel = Literal["insert", "create", "update", "delete"]
"""The change labels rakaia itself acts on.

`history.label_marker` turns ``insert``/``create`` into ``+``, ``delete`` into
``-`` and anything else into ``~``, and `@stream_model` writes ``create``,
``update`` and ``delete``. The ``label`` fields accept these *or any string*:
an application label such as ``import`` is legitimate and lands on ``~``, so
naming the set lets an editor offer it without making other labels an error.
"""


class EnvelopeMetadata(TypedDict, total=False):
    """The metadata keys rakaia reads or writes on an event.

    ``user`` is the actor — `django_rakaia.append_event` writes it and
    `history.envelope_actor` reads it. ``url`` and ``causation`` are what a
    request-scoped `provenance()` block conventionally carries.

    The ``metadata`` fields accept this *or any* ``dict[str, Any]``, so extra
    keys are not an error. Every key is optional, so ``total=False`` on the
    class.
    """

    user: Any
    url: str
    causation: str


# =============================================================================
# Data structures
# =============================================================================


@dataclass(frozen=True)
class Envelope:
    """What an event says about itself, apart from its body.

    The five fields a producer sets in `AppendOptions`, a store writes, and a reader
    finds on `StreamMessage`, held as one value so a path into or out of the log
    carries them together instead of copying them one by one. `StreamMessage.envelope`
    and `AppendOptions.envelope` are read-only views of their own fields; the planned
    write and the Django store's event row hold one.

    A value, not a door: it checks nothing. Tags and the correlation id are checked
    where a producer hands them in (`AppendOptions`, `write_enveloped_event`), so an
    envelope built from those is already clean. Frozen, but ``metadata`` is a dict
    and can still be changed in place; treat it as read-only.
    """

    label: ChangeLabel | str = ""
    """The change label (see `ChangeLabel`); empty for a pure-protocol message."""
    metadata: EnvelopeMetadata | dict[str, Any] | None = None
    """Open metadata (see `EnvelopeMetadata`); None when there is none."""
    event_ts: float | None = None
    """The event's logical time. None until a store stamps its own."""
    tags: tuple[str, ...] = ()
    """The event's tags, sorted when built from ``AppendOptions``."""
    correlation_id: str | None = None
    """The business correlation id, if any."""


@dataclass
class StreamMessage:
    """A single message in a stream."""

    data: bytes
    """The raw bytes of the message."""

    offset: Offset
    """The offset after this message. Format: '{read_seq}_{byte_offset}'."""

    timestamp: float
    """Transport timestamp: when the message was appended (``time.time()``).

    This is *append/wall-clock* time, set by the store — not a logical event
    time. For deterministic merge ordering across a backfill (where append order
    ≠ event order) use ``event_ts``, which a producer can set to a logical time.
    """

    event_ts: float | None = None
    """Envelope timestamp: the event's **logical** time, settable by the producer
    (via ``AppendOptions.event_ts``) and written once at append. A store populates
    it with the append time when the producer leaves it unset, so after a store
    append it is always a float; ``None`` only on a hand-constructed message.

    Distinct from ``timestamp`` (transport time) on purpose: a one-time backfill
    sets ``event_ts`` to the original historical event time while its transport
    ``timestamp`` is ≈now. ``merge_replay(order_key=ENVELOPE_TS)`` orders on this."""

    label: ChangeLabel | str = ""
    """Optional event-sourcing envelope: the change label (e.g. create/update/
    delete → +/~/-; see `ChangeLabel`). Empty for pure-protocol messages;
    ignored by the transport."""

    metadata: EnvelopeMetadata | dict[str, Any] | None = None
    """Optional event-sourcing envelope: an open metadata dict (``user``,
    ``url``, ``causation``, …; see `EnvelopeMetadata`). None for pure-protocol
    messages; ignored by the transport."""

    tags: tuple[str, ...] = ()
    """Envelope tags the producer attached (``AppendOptions.tags``), sorted.
    Empty when there were none."""

    correlation_id: str | None = None
    """The business correlation this event belongs to — an incident number, a
    batch import — from ``AppendOptions.correlation_id`` or the ambient
    ``provenance(correlation=...)``. Unrelated to the batch-local correlation of
    ``Upsert(produces=...)`` in `rakaia.effects`."""

    @property
    def envelope(self) -> Envelope:
        """This message's envelope fields as one value. A shallow copy: setting a
        field on the message afterwards does not change an envelope already taken,
        but changing the ``metadata`` dict in place does."""
        return Envelope(
            label=self.label,
            metadata=self.metadata,
            event_ts=self.event_ts,
            tags=self.tags,
            correlation_id=self.correlation_id,
        )


class ReadPage[T = StreamMessage](NamedTuple):
    """What a store's ``read`` returns. It unpacks as ``messages, up_to_date``."""

    messages: list[T]
    """The messages after the offset asked for, oldest first."""

    up_to_date: bool
    """False when a ``limit`` left messages behind."""


@dataclass
class ProducerState:
    """
    Producer state for idempotent writes.
    Tracks epoch and sequence number per producer ID for deduplication.
    """

    epoch: int
    """Current epoch for this producer."""

    last_seq: int
    """Last sequence number received in this epoch."""

    last_updated: float
    """Timestamp when this producer state was last updated."""


@dataclass
class ClosedBy:
    """Tracks which producer tuple closed a stream (for idempotent close)."""

    producer_id: str
    epoch: int
    seq: int


@dataclass
class Stream:
    """Stream metadata.

    Deliberately *not* the messages: a store returns this from ``get()`` to
    describe a stream, and where the messages actually live is the store's own
    business (the in-memory store keeps them in a side map; a durable store
    keeps them in the database).
    """

    path: str
    """The stream URL path (key)."""

    content_type: str | None = None
    """Content type of the stream."""

    current_offset: Offset = INITIAL_OFFSET
    """Current offset (next offset to write to)."""

    last_seq: str | None = None
    """Last `Stream-Seq` accepted, for writer coordination.

    An opaque string, compared byte-wise lexicographically as the protocol
    requires — never parsed as a number.
    """

    ttl_seconds: int | None = None
    """TTL in seconds."""

    expires_at: str | None = None
    """Absolute expiry time (RFC 3339)."""

    created_at: float = 0.0
    """Timestamp when the stream was created."""

    generation: str = ""
    """A stamp that changes whenever the stream is deleted and recreated, so a
    consumer can tell a different stream at the same path from the same one."""

    last_activity_at: float = 0.0
    """Timestamp of the last TTL-extending activity (sliding-window anchor).

    Reset to now on read/write/close so that Stream-TTL behaves as a sliding
    expiry window. Absolute Stream-Expires-At streams ignore this field.
    """

    producers: dict[str, ProducerState] = field(default_factory=dict)
    """Producer states for idempotent writes. Maps producer ID to state."""

    closed: bool = False
    """Whether the stream is closed (no further appends permitted)."""

    closed_by: ClosedBy | None = None
    """The producer tuple that closed this stream (for idempotent close)."""


# =============================================================================
# Producer validation result types
# =============================================================================


@dataclass
class ProducerAccepted:
    """Producer validation: append accepted."""

    status: Literal["accepted"] = "accepted"
    is_new: bool = False
    producer_id: str = ""
    proposed_state: ProducerState | None = None


@dataclass
class ProducerDuplicate:
    """Producer validation: duplicate append (idempotent success)."""

    status: Literal["duplicate"] = "duplicate"
    last_seq: int = 0


@dataclass
class ProducerStaleEpoch:
    """Producer validation: stale epoch (zombie fencing)."""

    status: Literal["stale_epoch"] = "stale_epoch"
    current_epoch: int = 0


@dataclass
class ProducerInvalidEpochSeq:
    """Producer validation: new epoch must start at seq=0."""

    status: Literal["invalid_epoch_seq"] = "invalid_epoch_seq"


@dataclass
class ProducerSequenceGap:
    """Producer validation: sequence gap detected."""

    status: Literal["sequence_gap"] = "sequence_gap"
    expected_seq: int = 0
    received_seq: int = 0


@dataclass
class ProducerStreamClosed:
    """Producer validation: stream is already closed."""

    status: Literal["stream_closed"] = "stream_closed"


ProducerValidationResult = (
    ProducerAccepted
    | ProducerDuplicate
    | ProducerStaleEpoch
    | ProducerInvalidEpochSeq
    | ProducerSequenceGap
    | ProducerStreamClosed
)


# =============================================================================
# Operation option/result types
# =============================================================================


#: Longest tag `AppendOptions.tags` accepts; the Django column is this wide.
MAX_TAG_LENGTH = 100
#: Longest `AppendOptions.correlation_id`; the Django column is this wide.
MAX_CORRELATION_ID_LENGTH = 128


def _storable(text: str) -> bool:
    """Whether every database can store `text` as written.

    Postgres refuses a NUL and anything that does not encode as UTF-8 (a lone
    surrogate), and refuses it only once the write is under way.
    """
    if "\x00" in text:
        return False
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def clean_tags(tags: Iterable[str]) -> tuple[str, ...]:
    """`tags` sorted with duplicates removed, or `ValueError` for a bad one.

    A tag is a non-empty string of at most `MAX_TAG_LENGTH` characters that every
    database can store (no NUL, valid UTF-8). Sorting
    is what lets every store hand back the same tuple for the same set, whatever
    order the producer listed them in.
    """
    if isinstance(tags, str):
        raise ValueError("tags must be a collection of strings, not one string")
    cleaned = set()
    for tag in tags:
        if (
            not isinstance(tag, str)
            or not tag
            or len(tag) > MAX_TAG_LENGTH
            or not _storable(tag)
        ):
            raise ValueError(
                f"a tag must be a non-empty string of at most {MAX_TAG_LENGTH} "
                f"characters, with no NUL and valid UTF-8, not {tag!r}"
            )
        cleaned.add(tag)
    return tuple(sorted(cleaned))


def check_correlation_id(value: Any) -> str | None:
    """`value` if it is a usable correlation id (or None), else `ValueError`.

    The same shape as a tag (see `clean_tags`), at most
    `MAX_CORRELATION_ID_LENGTH` characters.
    """
    if value is None:
        return None
    if (
        not isinstance(value, str)
        or not value
        or len(value) > MAX_CORRELATION_ID_LENGTH
        or not _storable(value)
    ):
        raise ValueError(
            "a correlation id must be a non-empty string of at most "
            f"{MAX_CORRELATION_ID_LENGTH} characters, with no NUL and valid "
            f"UTF-8, not {value!r}"
        )
    return value


def check_expected_count(value: Any) -> None:
    """Raise `ValueError` unless `value` is None or a whole number of at least 0."""
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(
            f"expected_count must be a whole number of at least 0, not {value!r}"
        )


@dataclass
class AppendOptions:
    """Options for append operations."""

    seq: str | None = None
    """`Stream-Seq`: an opaque string compared byte-wise lexicographically."""
    content_type: str | None = None
    producer_id: str | None = None
    producer_epoch: int | None = None
    producer_seq: int | None = None
    close: bool = False
    label: ChangeLabel | str = ""
    """Event-sourcing envelope label to record on the appended message."""
    metadata: EnvelopeMetadata | dict[str, Any] | None = None
    """Event-sourcing envelope metadata to record on the appended message."""
    event_ts: float | None = None
    """Event-sourcing envelope timestamp: the event's **logical** time (e.g. a
    live save → ``now()``; a backfill → the original historical event time). The
    store records it on ``StreamMessage.event_ts`` and defaults it to the append
    time when unset. This is the deterministic merge key
    (``merge_replay(order_key=ENVELOPE_TS)``), kept distinct from the transport
    ``StreamMessage.timestamp``."""
    tags: tuple[str, ...] = ()
    """Envelope tags, read back as ``StreamMessage.tags``. Checked and sorted when
    the options are built, so a bad tag raises before anything is written."""
    correlation_id: str | None = None
    """The business correlation id, read back as ``StreamMessage.correlation_id``.
    When None, an append takes the ambient ``provenance(correlation=...)``."""
    expected_count: int | None = None
    """How many messages the stream must hold before this append, or None to
    append whatever it holds. Checked under the lock the append takes, so a
    writer that read N messages and decided from them is refused with
    `ExpectedCountMismatch` if anyone, with or without options, wrote since.
    Unlike ``seq`` it sees every write. A JSON array that splits into several
    messages counts as that many."""

    def __post_init__(self) -> None:
        self.tags = clean_tags(self.tags)
        check_correlation_id(self.correlation_id)
        check_expected_count(self.expected_count)

    @property
    def envelope(self) -> Envelope:
        """The envelope fields of these options as one value.

        A ``correlation_id`` of None here still means "take the ambient one" when
        appended; the planned write's envelope is where that has been resolved.
        """
        return Envelope(
            label=self.label,
            metadata=self.metadata,
            event_ts=self.event_ts,
            tags=self.tags,
            correlation_id=self.correlation_id,
        )


@dataclass
class AppendResult:
    """Result of an append operation."""

    message: StreamMessage | None = None
    producer_result: ProducerValidationResult | None = None
    stream_closed: bool = False
    event_id: int | None = None
    """The primary key of the `StreamEvent` row the append wrote, from
    `DjangoStreamStore`; None from a store with no event table, and None when
    nothing was written."""
    messages: tuple[StreamMessage, ...] = ()
    """Every message this append stored, oldest first; empty when nothing was
    written. One, unless a JSON stream split a top-level array into one message
    per element. `message` is the last of them."""


@dataclass
class CloseResult:
    """Result of a close operation."""

    final_offset: Offset = Offset("")
    already_closed: bool = False
    producer_result: ProducerValidationResult | None = None
