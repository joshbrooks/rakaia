"""
Django admin configuration for normalized stream events.

Every page here is read-only: streams, events, entries and outcomes can be looked at, never added,
changed or deleted from the admin, because recorded events are the record. Removing them stays a store
operation: ``store.delete(path, force=True)`` and the ``prune_orphan_events`` command.
"""

import json
from typing import Any, cast

from django.contrib import admin
from django.db.models import Value
from django.db.models.functions import StrIndex, Substr
from django.utils.html import format_html, format_html_join
from django.utils.safestring import SafeString, mark_safe

from django_rakaia.event_message import (
    decode_payload,
    event_label,
    event_label_display,
)
from django_rakaia.models import (
    ConsumerOutcome,
    Stream,
    StreamEntry,
    StreamEvent,
    StreamEventTag,
)
from rakaia.outcomes import Outcome, decode_outcome


class _ReadOnlyAdmin(admin.ModelAdmin):
    """A page that shows rows and offers no add, change or delete, superusers included."""

    def has_add_permission(self, request) -> bool:  # noqa: ARG002
        return False

    def has_change_permission(self, request, obj=None) -> bool:  # noqa: ARG002
        return False

    def has_delete_permission(self, request, obj=None) -> bool:  # noqa: ARG002
        return False


@admin.register(Stream)
class StreamAdmin(_ReadOnlyAdmin):
    """Admin interface for Stream model."""

    list_display = ["stream_id", "event_count", "last_entry_offset", "created_at"]
    search_fields = ["stream_id"]
    readonly_fields = ["stream_id", "created_at"]
    ordering = ["-created_at"]
    list_per_page = 50

    @admin.display(description="Events")
    def event_count(self, obj):
        return obj.entries.count()

    @admin.display(description="Last Offset")
    def last_entry_offset(self, obj):
        last = obj.entries.order_by("-offset").first()
        return last.offset if last else None


_PREVIEW_CHARS = 100


def _truncate(text: str) -> str:
    """`text`, cut to the preview budget. One rule, so the two branches agree."""
    return text if len(text) <= _PREVIEW_CHARS else text[: _PREVIEW_CHARS - 3] + "..."


_BADGE_COLORS = {
    "create": "#28a745",
    "update": "#ffc107",
    "delete": "#dc3545",
}


def _event_badge(event_type: str) -> SafeString:
    """The label badge for a stored ``event_type``. One home for three screens.

    Goes through `event_label`, not the column: `event_type` holds a sentinel for
    "a raw append, which carried no label", and rendering it raw showed `APPEND`
    where every other reader of the same event reports no label at all.
    `event_label`'s own docstring says callers rendering an event must use it
    rather than the column (#153).

    This exists as a function because the admin had three copies of the badge and
    #195 fixed one of them, leaving the entries list and — worse — the badge a
    consumer inherits when they register their own event model still printing the
    sentinel (#201). The colour table was duplicated three times alongside it.
    A labelless append shows an em-dash rather than a blank cell, because an
    empty badge reads as a rendering fault.
    """
    label = event_label(event_type)
    return format_html(
        '<span style="background-color: {}; color: white; padding: 3px 8px; '
        'border-radius: 3px; font-size: 11px; font-weight: bold;">{}</span>',
        _BADGE_COLORS.get(label, "#6c757d"),
        event_label_display(event_type).upper(),
    )


class EventTypeFieldListFilter(admin.AllValuesFieldListFilter):
    """The event-type sidebar filter, showing labels rather than the column.

    `event_type` holds a sentinel for "a raw append, which carried no label", and
    Django's own filter prints the column — so the sidebar said `append` beside a
    badge that said the event had no label, one event described two ways on one
    screen (#210).

    This is a **display-name change and nothing else**, which is why it subclasses
    the filter it replaces (`list_filter = ["event_type"]` resolves to
    `AllValuesFieldListFilter`) and overrides only the text. A filter has to put
    the *stored* value in the querystring and match on the stored column, or it
    selects nothing; everything about which rows a link selects is inherited
    rather than restated — the querystring key and value, the null choice, the
    OR of a repeated parameter, and the fact that the choices for a related path
    like ``event__event_type`` come from the event table without joining the
    entries table to get them.

    Written for a field path rather than as a `SimpleListFilter` for exactly that
    reason: the hand-rolled version had to re-implement each of those, and got
    two of them wrong — `?event_type=a&event_type=b` selected only `b`, and the
    entries sidebar ran a `DISTINCT` over the fan-out table on every render.
    """

    def choices(self, changelist):
        # Django yields "All" first, then one choice per non-null stored value in
        # `lookup_choices` order, then the empty-value choice if some row is
        # null. Only the middle group names a stored `event_type`, so only it is
        # relabelled — and by position, so whatever Django put in the choice
        # (query string, selected flag, and the " (N)" it appends when facet
        # counts are on) is passed through untouched.
        stored = [value for value in self.lookup_choices if value is not None]
        # `or ()`: the stub types the base `choices()` as optional, because the
        # abstract `ListFilter` declares it and returns nothing. This subclass's
        # parent always yields.
        for index, choice in enumerate(super().choices(changelist) or ()):
            if 1 <= index <= len(stored):
                value = str(stored[index - 1])
                shown = str(choice["display"])
                choice = {
                    **choice,
                    "display": event_label_display(value) + shown[len(value) :],
                }
            yield choice


# `list_filter` entries: the field path stays the field path — this only changes
# what the sidebar prints next to each link.
_EVENT_TYPE_FILTER = ("event_type", EventTypeFieldListFilter)
_ENTRY_EVENT_TYPE_FILTER = ("event__event_type", EventTypeFieldListFilter)


def _event_data_preview(data: Any, payload_encoding: str | None) -> str:
    """The payload as a reader sees it, not as the column happens to hold it.

    A body that is not JSON is stored as text — or base64, when it is not valid
    UTF-8 — and marked with `payload_encoding`, which `read()` inverts. Dumping
    the column ignored that, so a binary payload rendered as its base64 with
    nothing on screen saying so. `decode_payload` is the same inverse `read()`
    uses, so the two now agree.

    Shared with the badge's motive: the event-model factory carried its own stale
    copy of this, still ignoring the encoding and still truncating by its own
    rule, so the fix in #195 never reached the screens an app registers (#201).
    """
    if payload_encoding is not None:
        payload = decode_payload(data, payload_encoding)
        try:
            shown = payload.decode("utf-8")
        except UnicodeDecodeError:
            # Genuinely not text. Say what it is rather than printing an
            # encoding the viewer has no way to recognise.
            return f"<{len(payload)} bytes, {payload_encoding}>"
        return _truncate(shown)
    try:
        return _truncate(json.dumps(data, indent=2))
    except (TypeError, ValueError):
        return str(data)


class StreamEventTagInline(admin.TabularInline):
    """The tags on one event, read-only: an event's envelope is never edited."""

    model = StreamEventTag
    fields = ["tag"]
    readonly_fields = ["tag"]
    extra = 0
    can_delete = False

    def has_add_permission(self, request, obj=None) -> bool:  # noqa: ARG002
        return False


class TagListFilter(admin.SimpleListFilter):
    """Filter events by one tag, offering the tags in use."""

    title = "tag"
    parameter_name = "tag"

    def lookups(self, request, model_admin):  # noqa: ARG002
        tags = (
            StreamEventTag.objects.values_list("tag", flat=True)
            .distinct()
            .order_by("tag")
        )
        return [(tag, tag) for tag in tags[:200]]

    def queryset(self, request, queryset):  # noqa: ARG002
        if self.value():
            return queryset.filter(tags__tag=self.value())
        return queryset


class StreamPrefixListFilter(admin.SimpleListFilter):
    """Filter events by the first segment of the streams they appear in.

    Stream ids are paths such as ``ida_forms/tf611/42``, so the first segment
    names a family of streams; the filter offers each family in use.
    """

    title = "stream"
    parameter_name = "stream_prefix"

    def lookups(self, request, model_admin):  # noqa: ARG002
        # Worked out by the database: a stream per submission means far too
        # many ids to pull into Python on every page load. Django takes an
        # expression as the length; django-stubs only admits `Value | int`.
        up_to_slash = StrIndex("stream_id", Value("/"))
        prefixes = (
            Stream.objects.filter(stream_id__contains="/")
            .annotate(prefix=Substr("stream_id", 1, up_to_slash))  # pyright: ignore[reportArgumentType]
            .order_by("prefix")
            .values_list("prefix", flat=True)
            .distinct()[:200]
        )
        return [(prefix, prefix) for prefix in prefixes]

    def queryset(self, request, queryset):  # noqa: ARG002
        if self.value():
            return queryset.filter(
                entries__stream__stream_id__startswith=self.value()
            ).distinct()
        return queryset


@admin.register(StreamEvent)
class StreamEventAdmin(_ReadOnlyAdmin):
    """Admin interface for StreamEvent model."""

    list_display = [
        "id",
        "event_type_badge",
        "data_preview",
        "stream_count",
        "correlation_id",
        "created_at",
    ]
    list_filter = [
        _EVENT_TYPE_FILTER,
        TagListFilter,
        StreamPrefixListFilter,
        "created_at",
    ]
    search_fields = ["data", "correlation_id"]
    readonly_fields = [
        "data",
        "event_type",
        "created_at",
        "event_ts",
        "correlation_id",
        "metadata",
        "streams_list",
    ]
    inlines = [StreamEventTagInline]
    ordering = ["-created_at"]
    list_per_page = 50

    @admin.display(description="Type")
    def event_type_badge(self, obj) -> SafeString:
        return _event_badge(obj.event_type)

    @admin.display(description="Data")
    def data_preview(self, obj: StreamEvent) -> str:
        return _event_data_preview(obj.data, obj.payload_encoding)

    @admin.display(description="Streams")
    def stream_count(self, obj):
        return obj.entries.count()

    @admin.display(description="Streams")
    def streams_list(self, obj):
        streams = obj.get_streams()
        if not streams:
            return "-"
        return format_html_join(
            mark_safe("<br>"), "<code>{}</code>", ((s,) for s in streams)
        )


@admin.register(StreamEntry)
class StreamEntryAdmin(_ReadOnlyAdmin):
    """Admin interface for StreamEntry model."""

    list_display = [
        "stream_link",
        "offset",
        "event_link",
        "event_type_badge",
        "created_at",
    ]
    list_filter = ["stream", _ENTRY_EVENT_TYPE_FILTER, "created_at"]
    search_fields = ["stream__stream_id", "event__data"]
    readonly_fields = ["stream", "event", "offset", "created_at"]
    ordering = ["-created_at"]
    list_per_page = 50
    date_hierarchy = "created_at"

    @admin.display(description="Stream")
    def stream_link(self, obj):
        url = f"/admin/django_rakaia/stream/{obj.stream.id}/change/"
        return format_html('<a href="{}">{}</a>', url, obj.stream.stream_id)

    @admin.display(description="Event")
    def event_link(self, obj):
        url = f"/admin/django_rakaia/streamevent/{obj.event.id}/change/"
        return format_html('<a href="{}">Event #{}</a>', url, obj.event.id)

    @admin.display(description="Type")
    def event_type_badge(self, obj) -> SafeString:
        return _event_badge(obj.event.event_type)


_ABSENT = "—"
"""What a field that is legitimately empty shows. An em-dash, not a blank cell,
for the same reason a labelless badge is one: a blank reads as a rendering fault."""

_STATUS_COLORS = {
    "failed": "#dc3545",
    "refused": "#ffc107",
    "skipped": "#6c757d",
}


_DECODED_ATTR = "_rakaia_decoded"
_NOT_DECODED = object()


def _decoded(obj: ConsumerOutcome) -> Outcome | None:
    """The record in `obj.payload`, or ``None`` if this version cannot build it.

    Cached on the instance because a row is eight columns wide and every one of
    them asks the same question; `decode_outcome` also logs each time it drops a
    payload, and one unreadable row should be one line in the log, not eight.
    """
    cached = getattr(obj, _DECODED_ATTR, _NOT_DECODED)
    if cached is _NOT_DECODED:
        cached = decode_outcome(obj.payload)
        setattr(obj, _DECODED_ATTR, cached)
    return cast("Outcome | None", cached)


def _outcome_field(obj: ConsumerOutcome, name: str) -> str:
    """One field of the decoded record, as text a cell can hold."""
    outcome = _decoded(obj)
    if outcome is None:
        return _ABSENT
    value = getattr(outcome, name)
    return _truncate(str(value)) if value else _ABSENT


@admin.register(ConsumerOutcome)
class ConsumerOutcomeAdmin(_ReadOnlyAdmin):
    """What a consumer could not apply, newest first, and why.

    The one screen this app's operational bookkeeping gets — `ConsumerCursor`,
    `StreamOffsetWatermark` and `StreamProducer` deliberately have none, because
    bookkeeping is not browsed. Looking at these *is* the feature, which is the
    exception ADR 0007 argues for rather than a precedent for the others.

    Every column here comes out of `payload` through `decode_outcome`, and none
    of them is a model field. The two ``_key`` columns are a scope index holding
    a percent-encoded, possibly truncated form of the value — printing them would
    show `submission%2Ftf611` for a stream a consumer named `submission/tf611`,
    which is the mistake the row's shape invites. A payload this version cannot
    build still gets a row, marked as unreadable, because a record dropped from
    the page is the failure the whole table exists to prevent.

    Read-only throughout, and not only by convention: these are a record of what
    happened. Removing them is a retention job, not a button.
    """

    list_display = [
        "recorded_at",
        "consumer",
        "stream_path",
        "subject",
        "offset",
        "stage",
        "status_badge",
        "reasons",
    ]
    # `recorded_at` can tie — a batch of failures lands in one transaction — so
    # the primary key breaks it, and the newest row is first either way.
    ordering = ["-recorded_at", "-pk"]
    # No `date_hierarchy`. It costs two `COUNT(*)`s and a `SELECT DISTINCT` over
    # a truncated `recorded_at` on every page load, none of which an index on
    # that column can serve, and this table has no bound on its size until a
    # retention job is scheduled. Newest-first ordering answers the question the
    # hierarchy was there for.
    # The payload is the record, so searching it searches every field of every
    # outcome at once, in the values the consumer passed rather than the keys.
    search_fields = ["payload"]
    list_per_page = 50
    # One tuple for both: every field is shown, and none is editable.
    fields = readonly_fields = (
        "recorded_at",
        "consumer",
        "stream_path",
        "subject",
        "offset",
        "sequence_key",
        "stage",
        "status_badge",
        "reasons",
        "params",
        "attempt",
        "payload",
    )

    def get_search_results(self, request, queryset, search_term):
        """Search the payload for what the consumer passed, not for its spelling.

        `encode_outcome` renders with `json.dumps`, which escapes anything
        outside ASCII, so a stream a consumer named `café/tf611` sits in the
        column as ``caf\u00e9/tf611``. Searching the term as typed matched
        nothing and said so as an empty page — an operator reads that as "there
        is no record", which is the one conclusion this table exists to prevent.

        **Only the characters that were escaped are escaped back, one at a
        time.** Escaping the whole term through `json.dumps` was the first
        attempt and it broke quoted phrases: Django splits the search box on
        spaces and *then* strips the quotes around a bit, so a term arriving as
        ``\"two words\"`` never matches that branch and is searched literally,
        which returned nothing at all for a query that used to work. Anything
        already ASCII is left exactly as the operator typed it, so every search
        that worked before this method existed still works, character for
        character.
        """
        escaped = "".join(
            char if char.isascii() else json.dumps(char)[1:-1] for char in search_term
        )
        return super().get_search_results(request, queryset, escaped)

    @admin.display(description="Consumer")
    def consumer(self, obj: ConsumerOutcome) -> str:
        return _outcome_field(obj, "consumer")

    @admin.display(description="Stream")
    def stream_path(self, obj: ConsumerOutcome) -> str:
        return _outcome_field(obj, "stream_path")

    @admin.display(description="Subject")
    def subject(self, obj: ConsumerOutcome) -> str:
        return _outcome_field(obj, "subject")

    @admin.display(description="Offset")
    def offset(self, obj: ConsumerOutcome) -> str:
        # Absent at ``stage="append"``: the event never reached the log, so it
        # has no position to name.
        return _outcome_field(obj, "offset")

    @admin.display(description="Sequence")
    def sequence_key(self, obj: ConsumerOutcome) -> str:
        return _outcome_field(obj, "sequence_key")

    @admin.display(description="Stage")
    def stage(self, obj: ConsumerOutcome) -> str:
        return _outcome_field(obj, "stage")

    @admin.display(description="Attempt")
    def attempt(self, obj: ConsumerOutcome) -> str:
        return _outcome_field(obj, "attempt")

    @admin.display(description="Status")
    def status_badge(self, obj: ConsumerOutcome) -> SafeString:
        """The status, or the fact that the payload could not be read.

        This column carries the unreadable case because it is the one every row
        has: the rest go to an em-dash, and a row of em-dashes and nothing else
        looks like a bug rather than a record from another version.
        """
        outcome = _decoded(obj)
        status = outcome.status if outcome is not None else "unreadable"
        return format_html(
            '<span style="background-color: {}; color: white; padding: 3px 8px; '
            'border-radius: 3px; font-size: 11px; font-weight: bold;">{}</span>',
            _STATUS_COLORS.get(status, "#6c757d"),
            status.upper(),
        )

    @admin.display(description="Reasons")
    def reasons(self, obj: ConsumerOutcome) -> str:
        """The consumer's own codes, all of them.

        One event can breach several rules at once, and showing the first would
        make a row look like a single problem when it is several.
        """
        outcome = _decoded(obj)
        if outcome is None or not outcome.reasons:
            return _ABSENT
        return _truncate(", ".join(outcome.reasons))

    @admin.display(description="Params")
    def params(self, obj: ConsumerOutcome) -> SafeString | str:
        outcome = _decoded(obj)
        if outcome is None or not outcome.params:
            return _ABSENT
        return format_html_join(
            mark_safe("<br>"),
            "<code>{}</code> = {}",
            sorted(outcome.params.items()),
        )


def register_stream_event_admin(event_model_class: type[StreamEvent]) -> None:
    """
    Register a concrete StreamEvent subclass with the admin.

    Usage:
        class AppStreamEvent(StreamEvent):
            class Meta:
                app_label = 'myapp'

        register_stream_event_admin(AppStreamEvent)
    """
    # Don't register the base StreamEvent model twice
    if event_model_class is StreamEvent:
        return

    # Don't register abstract models
    if (
        hasattr(event_model_class._meta, "abstract")
        and event_model_class._meta.abstract
    ):
        return

    class StreamEventSubclassAdmin(_ReadOnlyAdmin):
        list_display = [
            "id",
            "event_type_badge",
            "data_preview",
            "stream_count",
            "created_at",
        ]
        list_filter = [_EVENT_TYPE_FILTER, "created_at"]
        search_fields = ["data"]
        readonly_fields = ["data", "event_type", "created_at", "streams_list"]
        ordering = ["-created_at"]
        list_per_page = 50

        @admin.display(description="Type")
        def event_type_badge(self, obj) -> SafeString:
            return _event_badge(obj.event_type)

        @admin.display(description="Data")
        def data_preview(self, obj) -> str:
            return _event_data_preview(obj.data, obj.payload_encoding)

        @admin.display(description="Streams")
        def stream_count(self, obj):
            return obj.entries.count()

        @admin.display(description="Streams")
        def streams_list(self, obj):
            streams = obj.get_streams()
            if not streams:
                return "-"
            return format_html_join(
                mark_safe("<br>"), "<code>{}</code>", ((s,) for s in streams)
            )

    admin.site.register(event_model_class, StreamEventSubclassAdmin)
