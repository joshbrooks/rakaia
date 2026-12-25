"""
Django models for the Data Streams dashboard.

Provides a normalized model structure with Stream, StreamEvent, and StreamEntry
for efficient querying and real-time updates via Unix sockets.
"""

import time
import uuid
from typing import TYPE_CHECKING, ClassVar
from urllib.parse import unquote

from django.core.serializers.json import DjangoJSONEncoder
from django.db import models, transaction
from django.db.models import Max

from rakaia.append_decision import own_stamp
from rakaia.types import MAX_CORRELATION_ID_LENGTH, MAX_TAG_LENGTH, ClosedBy, Offset

from .event_message import event_label_display
from .offsets import format_offset

if TYPE_CHECKING:
    # `RelatedManager` and the implicit `id` column are synthesised by Django at
    # class-construction time, so no static checker can see them on its own —
    # django-types ships the stub but leaves the per-model declaration to us.
    # These blocks are type-checker-only: nothing here runs, so Django still
    # builds the real reverse accessors and the real AutoField primary key.
    from django.db.models.manager import RelatedManager


def new_generation() -> str:
    """A fresh stamp for a newly created stream (see `Stream.generation`)."""
    return uuid.uuid4().hex


class Stream(models.Model):
    """
    A logical stream identified by a unique stream_id.

    Examples:
        - "user:1:projects" - Projects for user 1
        - "area:5:projects" - Projects in area 5
        - "global:updates" - Global update feed

    Attributes:
        stream_id: Unique identifier for the stream
        created_at: When the stream was first created

    The lifecycle columns below (content type, TTL/expiry, closed, last_seq)
    exist so this model can back a Durable Streams **protocol server**, not
    only the event-sourcing read/emit path. They mirror the in-memory
    `rakaia.types.Stream` field-for-field so one server implementation can run
    on either store. Streams created purely for event-sourcing leave them at
    their defaults and behave exactly as before.
    """

    if TYPE_CHECKING:
        id: int
        entries: RelatedManager["StreamEntry"]
        producers: RelatedManager["StreamProducer"]

    stream_id = models.CharField(max_length=255, unique=True, db_index=True)
    created_at = models.DateTimeField(auto_now_add=True)

    generation = models.CharField(max_length=32, default=new_generation)
    """Changes when the stream is deleted and recreated at the same path.

    Offsets keep rising across a recreate, so they cannot say "this is a
    different stream"; a consumer saves this beside its cursor and stops when it
    no longer matches. Streams that existed when the column was added share one
    value, which is harmless: it is only ever compared against the same path.
    """

    # --- protocol lifecycle ---------------------------------------------
    content_type = models.CharField(max_length=255, null=True, blank=True)
    """Declared content type. A JSON content type puts the stream in JSON mode."""

    ttl_seconds = models.IntegerField(null=True, blank=True)
    """Sliding TTL window, anchored on `last_activity_at`."""

    expires_at = models.CharField(max_length=64, null=True, blank=True)
    """Absolute RFC 3339 expiry. Unlike `ttl_seconds`, does not slide."""

    last_activity_at = models.FloatField(default=0.0)
    """Unix time of the last TTL-extending activity (read/write/close)."""

    last_seq = models.CharField(max_length=255, null=True, blank=True)
    """Last `Stream-Seq` accepted, for writer coordination.

    Text, not a number: the protocol makes `Stream-Seq` an opaque string
    compared byte-wise lexicographically.
    """

    closed = models.BooleanField(default=False)
    """Whether the stream is closed to further appends."""

    closed_at = models.FloatField(null=True, blank=True)

    closed_by_producer_id = models.CharField(max_length=255, null=True, blank=True)
    closed_by_epoch = models.IntegerField(null=True, blank=True)
    closed_by_seq = models.IntegerField(null=True, blank=True)
    """The producer tuple that closed the stream, so a retried close is
    recognised as the same one and reported as idempotent rather than refused."""

    class Meta:
        db_table = "rakaia_stream"
        ordering = ["stream_id"]

    def __str__(self) -> str:
        return self.stream_id

    @property
    def current_offset(self) -> Offset:
        """The stream head, as the protocol's opaque offset string.

        A property rather than a column: the high-water is already tracked
        authoritatively by `StreamOffsetWatermark` (and survives delete +
        recreate), so storing it again here would be a second source of truth
        to keep in step. Named to match the in-memory `Stream.current_offset`,
        which is what lets one protocol server read either.
        """
        # Read the high-water from the same database this stream row came from,
        # as `lock_watermark` does for allocation (#159). Before the watermark
        # became authoritative here this read took `max(entries, watermark)`, and
        # the entries half already followed the alias — so a scratch-database
        # rebuild happened to report its own entries when they were higher.
        # Reporting the watermark alone without the alias would have turned that
        # into reading the *live* high-water every time.
        using = self._state.db
        watermark_high = (
            StreamOffsetWatermark.objects.using(using)
            .filter(stream_path=self.stream_id)
            .values_list("high", flat=True)
            .first()
        )
        if watermark_high:
            return format_offset(watermark_high)
        # Zero, or no row at all: either this path has never been appended to, or
        # the install was upgraded across migration 0005, which creates the
        # high-water table without backfilling it. The same one case
        # `lock_watermark` has to look at the entry table for, and for the same
        # reason — see the gate there. Every other read is one row lookup.
        entries_max = self.entries.aggregate(max_offset=Max("offset"))["max_offset"]
        return format_offset(entries_max or 0)

    @property
    def closed_by(self) -> ClosedBy | None:
        """The closing producer tuple, in the shape the protocol server expects."""
        if self.closed_by_producer_id is None:
            return None
        return ClosedBy(
            producer_id=self.closed_by_producer_id,
            epoch=self.closed_by_epoch or 0,
            seq=self.closed_by_seq or 0,
        )

    def get_next_offset(self) -> int:
        """Calculate the next globally-monotonic offset for this stream.

        Thin wrapper over :meth:`get_next_offset_block` for the single-event
        write path; see that method for the locking and monotonicity contract.
        """
        return self.get_next_offset_block(1)

    def get_next_offset_block(self, count: int) -> int:
        """Reserve ``count`` contiguous offsets, returning the first.

        See :meth:`_reserve` for the locking and monotonicity contract.
        """
        start, _stamp = self._reserve(count, stamp=False)
        return start

    def get_next_offset_and_stamp(self) -> tuple[int, float]:
        """Reserve one offset and stamp the event's time under the same lock.

        Returns ``(offset, event_ts)``, where ``event_ts`` is
        ``max(the last time rakaia stamped on this path, now)``, with ``now``
        read *after* the watermark lock is held. Two writers racing for the same
        stream then get times in the same order as their offsets, and a clock
        that steps backwards cannot make a later event look older than an
        earlier one (#284). The stamp is non-decreasing, not strictly
        increasing: a regressed clock repeats the last time, and readers break
        the tie by offset.

        Only rakaia's own stamps pass through here. A producer-supplied
        ``event_ts`` is kept verbatim and does not move the high mark, so a
        producer's clock -- or a backfill carrying a time far in the future --
        cannot pin every later stamp on the stream to it.
        """
        start, stamp = self._reserve(1, stamp=True)
        assert stamp is not None
        return start, stamp

    def _reserve(self, count: int, *, stamp: bool) -> tuple[int, float | None]:
        """Atomically reserve ``count`` contiguous offsets, returning the first.

        Returns ``(start, stamp)``; ``stamp`` is ``None`` unless ``stamp=True``,
        in which case it is the event time taken under the lock (see
        :meth:`get_next_offset_and_stamp`).

        The reserved block is ``start .. start + count - 1``. ``count`` must be
        ``>= 1``. rakaia's own writes no longer come through here —
        `django_store.write_events` locks with `lock_watermark` and advances the
        mark itself, because it needs the last stamp before it can take a new
        one — so this and the ``get_next_offset*`` wrappers serve code that
        allocates offsets for itself.

        Must be called inside a transaction; see `lock_watermark`.

        Offsets are **globally monotonic across delete+recreate** (#34, Defect
        #2): the high-water row is keyed by ``stream_id`` and is never
        cascade-deleted with the ``Stream``, so a stream recreated at the same
        path resumes numbering *above* the retired high mark rather than
        restarting at 1. That closes the silent-data-loss window where a stale
        subscriber cursor collides with the recreated stream's head. This is the
        durable analogue of the in-memory store's in-process ``_retired_seq``.
        """
        if count < 1:
            raise ValueError(f"count must be >= 1, got {count}")
        watermark = self.lock_watermark()
        start = watermark.high + 1
        watermark.high = start + count - 1
        if not stamp:
            watermark.save(update_fields=["high"])
            return start, None
        # Read the clock only now, with the lock held: a time read before it
        # belongs to whichever writer got there first, not to this position.
        stamped = own_stamp(watermark.last_event_ts, now=time.time())
        watermark.last_event_ts = stamped
        watermark.save(update_fields=["high", "last_event_ts"])
        return start, stamped

    def lock_watermark(self) -> "StreamOffsetWatermark":
        """This path's offset high-water, locked until the transaction ends.

        Must be called inside a transaction: the row is read with
        `select_for_update()`, so concurrent writers serialize here instead of
        colliding on `unique_together(stream, offset)`. Its `high` is the last
        offset issued, ready to advance; the caller saves it.

        Read from whatever database this stream row came from. `self.entries`
        already follows the instance's alias, and the watermark has to agree
        with it or a rebuild against a scratch database would read its
        high-water from the live one (#159).
        """
        # One locked `get_or_create` rather than a plain one followed by a
        # `select_for_update().get()`: `get_or_create` on a locked queryset
        # issues its `get` with `FOR UPDATE`, so the row is both
        # created-if-absent and locked in one round trip, and it still tolerates
        # the first-writer race (it retries on the unique-key IntegrityError).
        watermarks = StreamOffsetWatermark.objects.using(self._state.db)
        watermark, _ = watermarks.select_for_update().get_or_create(
            stream_path=self.stream_id
        )
        # A watermark that has been advanced even once is authoritative: every
        # `StreamEntry` gets its offset from here, so nothing can write an entry
        # above the high mark, and re-deriving it from the entry table on every
        # append would scan a growing table for an answer already held in one
        # row.
        #
        # `high == 0` is the one case it cannot answer, because it means either
        # "brand new path" or "install upgraded across migration 0005", which
        # creates this table without backfilling it. On an upgraded install the
        # entries are already there and the watermark is not, so allocating from
        # the watermark alone would reissue offset 1 over the top of them. So the
        # aggregate runs then — once per path, ever.
        if watermark.high == 0:
            entries_max = self.entries.aggregate(max_offset=Max("offset"))["max_offset"]
            watermark.high = entries_max or 0
        return watermark


class StreamOffsetWatermark(models.Model):
    """The highest offset ever issued for a stream path, surviving deletion.

    Keyed by ``stream_path`` (the ``Stream.stream_id`` string) with **no FK to
    ``Stream``**, so it is *not* cascade-deleted when a stream is deleted. That
    persistence is the whole point: it lets a recreated stream resume offset
    numbering above the retired high mark, keeping durable offsets globally
    monotonic across delete+recreate (#34, Defect #2). See
    ``Stream.get_next_offset``.
    """

    stream_path = models.CharField(max_length=255, primary_key=True)
    high = models.BigIntegerField(default=0)
    last_event_ts = models.FloatField(null=True, blank=True)
    """The last ``event_ts`` rakaia itself stamped on this path, or ``None``.

    Kept beside the high mark because it is advanced under the same lock, so a
    stamp can never go backwards within a stream (#284). Like ``high`` it
    survives deletion, so a recreated stream's stamps carry on from the old
    ones. Producer-supplied times are not recorded here; see
    ``Stream.get_next_offset_and_stamp``.
    """

    class Meta:
        db_table = "rakaia_streamoffsetwatermark"

    def __str__(self) -> str:
        return f"{self.stream_path}={self.high}"


class StreamProducer(models.Model):
    """Per-producer epoch and sequence state, for producer fencing.

    The durable equivalent of the in-memory `Stream.producers` dict. A producer
    identifies itself with `(Producer-Id, Producer-Epoch, Producer-Seq)`; the
    server uses this row to reject a stale epoch, spot a sequence gap, and
    recognise a retry as a duplicate rather than writing it twice.

    State older than `PRODUCER_STATE_TTL_SECONDS` is *ignored* on read, matching
    the in-memory store: an abandoned producer id does not fence a later one
    out, and a returning producer starts fresh at seq 0. The row itself is not
    deleted — unlike the in-memory store's dict, this table keeps one row per
    `(stream, producer_id)` ever seen, until the stream is. Prune it if a
    workload churns through producer ids.
    """

    stream = models.ForeignKey(
        Stream, on_delete=models.CASCADE, related_name="producers"
    )
    producer_id = models.CharField(max_length=255)
    epoch = models.IntegerField()
    last_seq = models.IntegerField()
    last_updated = models.FloatField()

    class Meta:
        db_table = "rakaia_streamproducer"
        unique_together = [("stream", "producer_id")]

    def __str__(self) -> str:
        return f"{self.producer_id}@{self.epoch}:{self.last_seq}"


class StreamEventQuerySet(models.QuerySet["StreamEvent"]):
    """The two ways an event is looked up by what its producer said about it."""

    def tagged(self, *tags: str) -> "StreamEventQuerySet":
        """Events carrying every one of `tags`."""
        if not tags:
            raise ValueError("tagged() needs at least one tag")
        queryset = self
        for tag in tags:
            queryset = queryset.filter(tags__tag=tag)
        return queryset.distinct()

    def correlated(self, correlation_id: str) -> "StreamEventQuerySet":
        """Events recorded under the business correlation `correlation_id`."""
        return self.filter(correlation_id=correlation_id)


class StreamEvent(models.Model):
    """
    An event containing data that can appear in one or more streams.

    This is the core event data, separate from stream assignments.
    Multiple StreamEntry records can reference the same StreamEvent,
    allowing the event to appear in multiple streams.

    Attributes:
        data: JSON payload containing the event data
        event_type: Type of event ("create", "update", "delete")
        created_at: When the event was created
    """

    if TYPE_CHECKING:
        id: int
        entries: RelatedManager["StreamEntry"]
        tags: RelatedManager["StreamEventTag"]
        # A manager proxies its queryset's methods, `tagged` and `correlated`
        # included; typing it as the queryset is what lets a checker see them.
        # The stubs declare `Model.objects` as a plain manager, and an override
        # that narrows a class variable is reported however it is spelled.
        objects: ClassVar[StreamEventQuerySet]  # pyright: ignore[reportIncompatibleVariableOverride]
    else:
        objects = StreamEventQuerySet.as_manager()

    data = models.JSONField(encoder=DjangoJSONEncoder)  # type: ignore[assignment]
    """The event payload. Encoded with ``DjangoJSONEncoder`` so the types Django
    models actually hold — ``UUID``, ``datetime``/``date``, ``Decimal`` — are
    serialized (to strings) instead of raising ``TypeError`` at insert time from
    inside the consumer's ``post_save``, i.e. crashing the very save being
    audited. Consumers do not need to pre-stringify payloads (issue #80). The
    encoder is Python-side only — no schema change.

    ``datetime``/``time`` values are truncated (not rounded) to **millisecond**
    precision, because that is what ``DjangoJSONEncoder`` emits; a
    ``microsecond`` of exactly 0 emits no fractional part at all. The models the
    payload is lifted from store microseconds, so a payload timestamp will not
    compare equal to its source column. Format the value yourself in
    ``to_dataclass`` if you need the full precision or a stable string shape."""
    event_type = models.CharField(max_length=50, db_index=True)
    created_at = models.DateTimeField(auto_now_add=True, db_index=True)
    metadata = models.JSONField(default=dict, blank=True, encoder=DjangoJSONEncoder)
    """Event-sourcing envelope metadata (actor, url, causation, …). Empty for
    raw/pure-protocol appends. `event_type` doubles as the envelope label."""
    event_ts = models.FloatField(null=True, blank=True, db_index=True)
    """Event-sourcing envelope timestamp: the event's logical time as set by the
    producer (`AppendOptions.event_ts`), or else rakaia's own stamp. `null` only on
    a row a plain protocol append wrote before 0.9.0, which left it unset; the
    store surfaces the append time (`created_at`) for those. This is the
    deterministic merge key, kept distinct from transport time."""
    payload_encoding = models.CharField(max_length=16, null=True, blank=True)
    """How to turn `data` back into the payload bytes the producer appended.

    `null` — `data` **is** the payload, as a JSON value; the bytes are
    `json.dumps(data)`. This is every event written by the event-sourcing path
    (`@stream_model`, `append_many`, any stream with no declared content type),
    and every row that predates this column.

    `"utf-8"` / `"base64"` — `data` is a JSON *string* holding a payload that is
    not JSON at all: the text of a `text/plain`/`text/csv` stream, or base64 for
    bytes that are not valid UTF-8. A protocol stream may declare any content
    type, so the store has to be able to hold a non-JSON body without either
    losing it or crashing on `json.loads`.

    Recorded per event rather than inferred from the stream's content type,
    which can be absent, and from a payload's shape, which can be forged: a
    JSON-mode stream may legitimately contain any object, including one shaped
    like a marker."""
    correlation_id = models.CharField(
        max_length=MAX_CORRELATION_ID_LENGTH, null=True, blank=True
    )
    """The business correlation the producer recorded this event under — an
    incident number, an import batch (`AppendOptions.correlation_id`, else the
    ambient ``provenance(correlation=...)``). `null` when there was none.

    Unrelated to `Upsert(produces=...)`, which correlates effects inside one
    replay batch and is never stored."""

    class Meta:
        db_table = "rakaia_streamevent"
        ordering = ["-created_at"]
        # Declared here rather than with `db_index=True`, which on Postgres also
        # builds a second, `LIKE`-only index. The id is only matched exactly, and
        # each index on this table is a full scan to build on a large log.
        indexes = [
            models.Index(fields=["correlation_id"], name="rakaia_event_correlation"),
        ]

    def __str__(self) -> str:
        # The label a reader sees, not the column: this is the change-form header
        # and what any `readonly_fields` reference to an event renders, so
        # printing the raw `event_type` said the label was `append` on a raw
        # append that carried none (#210).
        return f"Event #{self.id} ({event_label_display(self.event_type)})"

    def get_streams(self) -> list[str]:
        """Get all stream IDs this event appears in."""
        return list(
            self.entries.select_related("stream")
            .values_list("stream__stream_id", flat=True)
            .order_by("stream__stream_id")
        )


def delete_events(events: "models.QuerySet[StreamEvent]") -> int:
    """Delete `events`, any subclass rows included, in a fixed number of queries.

    Django deletes an event that has a multi-table subclass row by fetching each
    subclass row's parent one at a time, payload and all, so a delete cost one
    query per event on any app that extends `StreamEvent` (#305). Preloading the
    parent link does not stop it. The subclass rows go first instead, deepest
    subclass first and in bulk, keeping their parents; by the time the events
    themselves are deleted there is nothing below them left to walk. Returns how
    many `StreamEvent` rows were deleted.

    Both steps share one transaction on the queryset's alias, so a protected
    event that stops the second step leaves its subclass row in place too.
    """
    from django.apps import apps
    from django.db.models.deletion import Collector

    alias = events.db
    pks = events.values("pk")
    subclasses = [
        model
        for model in apps.get_models()
        if issubclass(model, StreamEvent)
        and model is not StreamEvent
        and not model._meta.proxy
    ]
    subclasses.sort(key=lambda model: len(model._meta.get_parent_list()), reverse=True)
    # No savepoint: inside a caller's transaction (a stream delete, chunk by
    # chunk) one would add two statements per chunk and buy nothing.
    with transaction.atomic(using=alias, savepoint=False):
        for model in subclasses:
            collector = Collector(using=alias)
            collector.collect(
                model._meta.base_manager.using(alias).filter(pk__in=pks).only("pk"),
                keep_parents=True,
            )
            # The stubs declare `Collector.collect` but not the `delete` that
            # `QuerySet.delete` itself calls on it.
            collector.delete()  # pyright: ignore[reportAttributeAccessIssue]
        _, per_model = events.only("pk").delete()
    return per_model.get(StreamEvent._meta.label, 0)


class StreamEventTag(models.Model):
    """One tag a producer attached to an event (`AppendOptions.tags`).

    A table rather than a JSON list on the event, so that finding every event
    with a tag is an index lookup on SQLite and Postgres alike.
    """

    if TYPE_CHECKING:
        id: int
        event_id: int

    # No `db_index` on either field: the unique constraint below already leads
    # with `event`, and on Postgres `db_index=True` on a CharField also builds a
    # second, LIKE-only index nothing here queries. `tag` gets one plain index.
    event = models.ForeignKey(
        StreamEvent, on_delete=models.CASCADE, related_name="tags", db_index=False
    )
    tag = models.CharField(max_length=MAX_TAG_LENGTH)

    class Meta:
        db_table = "rakaia_streameventtag"
        indexes = [models.Index(fields=["tag"], name="rakaia_streameventtag_tag")]
        constraints = [
            models.UniqueConstraint(
                fields=["event", "tag"], name="rakaia_streameventtag_unique"
            )
        ]

    def __str__(self) -> str:
        return f"{self.tag} on event #{self.event_id}"


class StreamEntry(models.Model):
    """
    Junction table linking events to streams with stream-specific offsets.

    Each entry represents one event appearing in one stream at a specific
    offset. The offset is monotonic and unique within each stream.

    Attributes:
        stream: The stream this entry belongs to
        event: The event data
        offset: Monotonically increasing offset within the stream
        created_at: When the entry was created
    """

    if TYPE_CHECKING:
        id: int

    stream = models.ForeignKey(
        Stream,
        on_delete=models.CASCADE,
        related_name="entries",
    )
    event = models.ForeignKey(
        StreamEvent,
        on_delete=models.CASCADE,
        related_name="entries",
    )
    offset = models.BigIntegerField()
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "rakaia_streamentry"
        verbose_name_plural = "stream entries"  # Django would say "stream entrys"
        ordering = ["stream", "offset"]
        unique_together = ["stream", "offset"]  # Enforce monotonic offset per stream
        indexes = [
            models.Index(fields=["stream", "offset"]),  # Fast range queries
            models.Index(fields=["stream", "-offset"]),  # Fast reverse queries
        ]

    def __str__(self) -> str:
        return f"{self.stream.stream_id}#{self.offset}"


class ConsumerCursor(models.Model):
    """A durable per-consumer cursor over a stream.

    One row per ``(consumer_id, stream_path)`` holding the last offset that
    consumer applied. It is the streams-native replacement for a hand-rolled
    ``last_change_id`` sync table: a consumer resumes exactly where it left off
    across restarts. See ``rakaia.subscription.poll`` for the read semantics and
    ``django_rakaia.subscription`` for the load/commit helpers.
    """

    consumer_id = models.CharField(max_length=128)
    stream_path = models.CharField(max_length=255)
    offset = models.CharField(max_length=64)
    generation = models.CharField(max_length=32, null=True, blank=True)
    """The stream's `Stream.generation` when the cursor was saved. ``None`` for a
    cursor from before the column existed, which adopts the stream's current one
    on its next run rather than stopping."""
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "rakaia_consumercursor"
        unique_together = [["consumer_id", "stream_path"]]

    def __str__(self) -> str:
        return f"{self.consumer_id}@{self.stream_path}={self.offset}"


class ConsumerOutcome(models.Model):
    """A durable record of one event a consumer could not apply cleanly.

    The table behind `django_rakaia.outcomes.DjangoOutcomeStore`, and the third
    place an outcome can be kept after the in-memory reference and the JSONL
    files. It sits beside `ConsumerCursor` and is scoped the same way: a cursor
    says how far a consumer got, a row here says what went wrong on the way.

    ``payload`` is the record. It holds the whole outcome as
    `rakaia.outcomes.encode_outcome` rendered it, which is the same text the other two
    stores keep — ADR 0007 Decision 6b — and `decode_outcome` is the only way back out of
    it.

    **The two ``_key`` columns are the scope index, and nothing else is a
    column.** Each holds `urllib.parse.quote(value, safe="")`, cut to the column
    width. That is the JSONL store's answer to the same question, borrowed: it
    already had to turn an arbitrary consumer-supplied string into something a
    filesystem would accept as one path segment, and making a string acceptable
    to a filesystem and making it acceptable to a ``varchar`` are the same
    problem. Percent-encoded ASCII is the total answer to both — no NUL, no
    control bytes, no encoding a database can refuse, and injective, so two
    different names never collide.

    They are named ``_key`` rather than ``consumer``/``stream_path`` because
    reading one and expecting the value the consumer passed is the mistake the
    shape invites. ``stream_path_key`` for ``submission/tf611`` is
    ``submission%2Ftf611``. The value is in the payload.

    Cutting to the width is safe for the same reason: a prefix of an index is
    still an index. Two names sharing a prefix land on one key, `latest` fetches
    both — there is no ``LIMIT``, so a cut key can only over-fetch — and the
    payload comparison drops the one that does not belong. It costs selectivity
    and never correctness, which is why the widths below are a prefix length, not
    a capacity, and why nothing here can refuse a name for being too long.

    **There are exactly two because `latest(consumer, stream_path)` is the only
    query that needs a scope.** `subject` and `offset` were columns for one round
    and were written and never read: `latest` groups by subject and orders by
    offset in Python, from the payload. An index nothing queries is not free — it
    is two derived writes per record, and a ``subject_key`` holding a cut,
    percent-encoded string is a trap for the next reader, who will take it for
    the subject and get a value that is neither the subject nor reliably distinct
    from another one. When the operator worklist ADR 0007 sketches arrives it can
    add the column the query actually wants; the ADR's own complaint about the
    motivating consumer is that it has "neither a retention policy nor an index
    supporting the query its two hot paths run", which is an argument for indexes
    that match real queries and against carrying ones that match imagined
    queries.

    ``recorded_at`` earns the second index on the same terms. It carried none
    until `manage.py prune_outcomes` gave it a query — a retention sweep filtering
    on age — and the index landed with that command rather than ahead of it.

    ``attempt`` is not a column either, for the same reason plus one more. It is
    a counter rather than a name, `latest` reads it from the payload, and as an
    ``int4`` it was the one field a database could still refuse.

    There is no unique constraint, deliberately. Outcomes are append-only
    (Decision 6a): a second attempt is a new row, and even a repeat of an attempt
    already recorded is appended rather than overwritten, with `latest` taking the
    last one written. A constraint would turn an append into an error on the one
    path whose whole job is to record that something already went wrong.
    """

    consumer_key = models.CharField(max_length=128)
    """Quoted `Outcome.consumer`, cut to `ConsumerCursor.consumer_id`'s width."""

    stream_path_key = models.CharField(max_length=255)
    """Quoted `Outcome.stream_path`, at `ConsumerCursor.stream_path`'s width."""

    payload = models.TextField()
    """The whole outcome, as `rakaia.outcomes.encode_outcome` wrote it. The record."""

    recorded_at = models.DateTimeField(auto_now_add=True)
    """When the row was appended. Indexed, because `prune_outcomes` filters on it."""

    class Meta:
        db_table = "rakaia_consumeroutcome"
        indexes = [
            models.Index(
                fields=["consumer_key", "stream_path_key"],
                name="rakaia_outcome_scope_idx",
            ),
            # The retention sweep's `recorded_at__lt` — the second real query,
            # and the reason this index exists rather than the timestamp having
            # carried one since the table was created.
            models.Index(
                fields=["recorded_at"],
                name="rakaia_outcome_age_idx",
            ),
        ]

    def __str__(self) -> str:
        # The scope plus the row id: a scope holds many outcomes and nothing here
        # is unique on its own, so naming a subject would suggest otherwise.
        #
        # Unquoted, because this is the one place the row is read by a person.
        # Django puts `str(obj)` in the admin change page's title, its breadcrumb
        # and its action labels, so printing the stored key would show
        # `submission%2Ftf611` for a stream a consumer named `submission/tf611`
        # — the exact confusion the `_key` suffix exists to warn about, on the
        # screen most likely to be believed. The key columns stay encoded; only
        # this rendering is turned back.
        return f"{unquote(self.consumer_key)}@{unquote(self.stream_path_key)}#{self.pk}"
