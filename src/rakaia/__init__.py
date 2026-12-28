"""
Rakaia — Python implementation of the Durable Streams protocol.

A zero-dependency ASGI application that can run standalone (uvicorn/daphne)
or be mounted in Django, FastAPI, or Starlette.

Usage:
    from rakaia import create_app, StreamStore

    # Create ASGI app
    app = create_app()

    # Or with custom store/options
    store = StreamStore()
    app = create_app(store=store)

    # Run with: uvicorn rakaia:app
"""

from __future__ import annotations

import threading
from typing import TYPE_CHECKING, Any

# =============================================================================
# Public API
# =============================================================================
#
# Resolved lazily (PEP 562), the same way `django_rakaia` resolves its own — for
# a different reason, and the reason is worth stating because it is not the
# obvious one.
#
# This package is two tiers in one distribution (ADR 0002): the event-sourcing
# framework, and the Durable Streams protocol server. Eager imports here meant
# that importing the framework loaded the whole server — all ten of its modules
# — and `app = create_app()` at module scope allocated an in-memory
# `StreamStore` in every process that so much as touched `import rakaia`,
# whether or not it ever served a request. Measured before this change: 80ms
# against 37ms for the framework alone, and one store per process nobody asked
# for.
#
# The tier boundary is asserted by `tests/test_rakaia/test_tier_boundary.py`;
# this is what stops the package root quietly undoing it. Nothing is imported
# until a name is touched, so a consumer pays for the tier it uses.
#
# See `docs/public-api.md` for what Tier 1 guarantees, and ADR 0002 for why the
# two tiers still share a distribution.

if TYPE_CHECKING:
    # Re-exported for type checkers only: the runtime path is `__getattr__`
    # below, which pyright cannot follow. Every name here is in `_EXPORTS`, and
    # `test_public_api.py` fails if the two ever disagree.

    # The two names `__getattr__` computes rather than imports. Declared as bare
    # annotations — the standard way to tell a checker that a PEP 562 module
    # provides a name — because `__all__` listing something with no binding is
    # `reportUnsupportedDunderAll` otherwise.
    app: Any
    __version__: str

    # BEGIN generated: imports (edit `_EXPORTS`, then run `just exports`)
    from .append import append_if_changed, snapshots_equal
    from .append_decision import (
        AppendPlan,
        AppendVerdict,
        PlannedWrite,
        StreamFacts,
        asks_for_count,
        own_stamp,
        plan_appends,
        plan_initial_write,
    )
    from .applying import RowAccessor, UpsertOutcome, apply_effects
    from .consumer import (
        Consumer,
        ConsumerCursorStore,
        InMemoryConsumerCursorStore,
        KeepsGeneration,
    )
    from .context import get_provenance, provenance
    from .declared_tables import UndeclaredTableWarning
    from .decoding import UndecodableEventError
    from .drift import DriftLedger, OnDriftPolicy
    from .effects import (
        AnyEffect,
        ApplyReport,
        Delete,
        DuplicateProducesError,
        Effect,
        EffectCollisionError,
        Exclude,
        Executor,
        ExternalEffect,
        HandlerResult,
        Ref,
        RefResolver,
        Retire,
        RowEffect,
        SpareKeys,
        Transition,
        UnresolvedRefError,
        Update,
        Upsert,
        check_disjoint_defaults,
    )
    from .errors import EXCEPTION_TYPE_KEY, REASON_CODES, UNHANDLED, RakaiaError
    from .executors import CollectingExecutor, InMemoryProjections, RecordingExecutor
    from .history import envelope_actor, history_effects, label_marker
    from .jsonl_outcomes import JsonlOutcomeStore
    from .jsonl_store import JsonlStreamStore, SegmentSizeMismatch
    from .migrate import Migration, migrate_all, migrate_stream
    from .offsets import ForeignOffset
    from .order_check import (
        FindingKind,
        OrderFinding,
        OrderReport,
        PipelineStep,
        check_order,
    )
    from .outcomes import (
        InMemoryOutcomeStore,
        Outcome,
        OutcomeStatus,
        Stage,
        decode_outcome,
        encode_outcome,
        outcome_order,
    )
    from .payloads import PayloadMismatchError, decode_payload, encode_payload
    from .producer import is_producer_state_expired
    from .projections import (
        project_latest,
        reconcile_aggregate,
        reconcile_by_key,
        reconcile_children,
        reconcile_tree,
    )
    from .protocol_server import ServerOptions, create_app
    from .protocols import (
        AdoptsGeneration,
        CursorStore,
        ListsStreams,
        OutcomeStore,
        ProjectionReader,
        ReadableStore,
        ReportsCreated,
        ReportsGeneration,
        ReportsSeq,
        StreamServerStore,
        TaggedReads,
        WritableStore,
    )
    from .read_decision import check_page_size, check_tagged_read, page_of, pick_tagged
    from .registry import (
        HANDLERS_META_STREAM,
        REDUCERS_META_STREAM,
        UPCASTERS_META_STREAM,
        HandlerDriftError,
        HandlerGapError,
        HandlerOverlapError,
        HandlerRegistry,
        HandlerVersion,
        ReducerVersion,
        UpcasterChainError,
        UpcasterConflictError,
        UpcasterRegistry,
        UpcasterVersion,
        get_default_registry,
        get_default_upcaster_registry,
        register_handler,
        register_reducer,
        register_simple,
        register_upcaster,
        reset_default_registries,
        upcast,
    )
    from .replaying import (
        ENVELOPE_TS,
        MergeKeyError,
        MissingReaderError,
        ReplayResult,
        TouchedSubject,
        merge_replay,
        replay,
        replay_messages,
    )
    from .response_cursor import (
        CursorOptions,
        calculate_cursor,
        generate_response_cursor,
    )
    from .seed import seed_stream
    from .source_hash import ImpureHandlerError, ImpureHandlerWarning
    from .sqlite_executor import SqliteExecutor, SqliteProjectionReader
    from .stamped_offsets import StampedOffsetStore
    from .store import StreamStore
    from .stream_rules import (
        CloseVerdict,
        StreamConfig,
        check_delete,
        check_expiry_allowed,
        check_protocol_delete,
        decide_close,
        decide_create,
        is_expired,
        reported_expiry,
    )
    from .subscription import Consumed, OnErrorPolicy, Poll, PollStatus, consume, poll
    from .types import (
        MAX_CORRELATION_ID_LENGTH,
        MAX_TAG_LENGTH,
        AppendOptions,
        AppendResult,
        ChangeLabel,
        ClosedBy,
        CloseResult,
        ContentTypeMismatch,
        DeleteNotAllowed,
        EmptyJsonArray,
        Envelope,
        EnvelopeMetadata,
        ExpectedCountMismatch,
        ExpiryNotAllowed,
        InvalidJson,
        InvalidOffset,
        Offset,
        OffsetGone,
        ProducerAccepted,
        ProducerDuplicate,
        ProducerInvalidEpochSeq,
        ProducerSequenceGap,
        ProducerStaleEpoch,
        ProducerState,
        ProducerStreamClosed,
        ProducerValidationResult,
        ReadPage,
        SequenceConflict,
        Stream,
        StreamClosed,
        StreamConfigConflict,
        StreamError,
        StreamMessage,
        StreamNotFound,
        clean_tags,
    )
    # END generated: imports

# No export shares its name with a submodule. Importing a submodule sets it as
# an attribute of this package, and once that attribute exists `__getattr__` is
# never consulted, so a clash would make the name a function or a module
# depending on what else had been imported. The replay engine lives in
# `rakaia.replaying` rather than `rakaia.replay` for exactly this reason;
# `test_public_api.py` keeps it that way.

#: name -> the module that defines it.
_EXPORTS: dict[str, str] = {
    # App factory
    "create_app": "rakaia.protocol_server",
    # "app" is computed, not imported — see __getattr__.
    # Store
    "StreamStore": "rakaia.store",
    "StampedOffsetStore": "rakaia.stamped_offsets",
    "JsonlStreamStore": "rakaia.jsonl_store",
    "SegmentSizeMismatch": "rakaia.jsonl_store",
    "seed_stream": "rakaia.seed",
    # Moving a log between backends
    "migrate_stream": "rakaia.migrate",
    "migrate_all": "rakaia.migrate",
    "Migration": "rakaia.migrate",
    # Extension protocols (storage / projection seams)
    "ReadableStore": "rakaia.protocols",
    "WritableStore": "rakaia.protocols",
    "StreamServerStore": "rakaia.protocols",
    "TaggedReads": "rakaia.protocols",
    "ReportsCreated": "rakaia.protocols",
    "ReportsGeneration": "rakaia.protocols",
    "ReportsSeq": "rakaia.protocols",
    "AdoptsGeneration": "rakaia.protocols",
    "ListsStreams": "rakaia.protocols",
    "CursorStore": "rakaia.protocols",
    "OutcomeStore": "rakaia.protocols",
    "ProjectionReader": "rakaia.protocols",
    "provenance": "rakaia.context",
    "get_provenance": "rakaia.context",
    "append_if_changed": "rakaia.append",
    "snapshots_equal": "rakaia.append",
    "history_effects": "rakaia.history",
    "label_marker": "rakaia.history",
    "envelope_actor": "rakaia.history",
    # Options
    "ServerOptions": "rakaia.protocol_server",
    "CursorOptions": "rakaia.response_cursor",
    # Types
    "Stream": "rakaia.types",
    "StreamMessage": "rakaia.types",
    "Offset": "rakaia.types",
    "ReadPage": "rakaia.types",
    "ProducerState": "rakaia.types",
    "ClosedBy": "rakaia.types",
    "AppendOptions": "rakaia.types",
    "AppendResult": "rakaia.types",
    "CloseResult": "rakaia.types",
    # The event-sourcing envelope's known values
    "ChangeLabel": "rakaia.types",
    "Envelope": "rakaia.types",
    "EnvelopeMetadata": "rakaia.types",
    # Producer validation
    "ProducerValidationResult": "rakaia.types",
    "ProducerAccepted": "rakaia.types",
    "ProducerDuplicate": "rakaia.types",
    "ProducerStaleEpoch": "rakaia.types",
    "ProducerInvalidEpochSeq": "rakaia.types",
    "ProducerSequenceGap": "rakaia.types",
    "ProducerStreamClosed": "rakaia.types",
    # Store failures (each subclasses the builtin it replaced)
    "StreamError": "rakaia.types",
    "StreamNotFound": "rakaia.types",
    "StreamClosed": "rakaia.types",
    "StreamConfigConflict": "rakaia.types",
    "SequenceConflict": "rakaia.types",
    "ExpectedCountMismatch": "rakaia.types",
    "ContentTypeMismatch": "rakaia.types",
    "InvalidJson": "rakaia.types",
    "EmptyJsonArray": "rakaia.types",
    "ExpiryNotAllowed": "rakaia.types",
    "DeleteNotAllowed": "rakaia.types",
    "ForeignOffset": "rakaia.offsets",
    "InvalidOffset": "rakaia.types",
    "OffsetGone": "rakaia.types",
    # Cursor
    "calculate_cursor": "rakaia.response_cursor",
    "generate_response_cursor": "rakaia.response_cursor",
    # Versioned handlers — effects
    "Effect": "rakaia.effects",
    "AnyEffect": "rakaia.effects",
    "HandlerResult": "rakaia.effects",
    "RowEffect": "rakaia.effects",
    "Upsert": "rakaia.effects",
    "Update": "rakaia.effects",
    "Delete": "rakaia.effects",
    "Retire": "rakaia.effects",
    "ExternalEffect": "rakaia.effects",
    "Exclude": "rakaia.effects",
    "SpareKeys": "rakaia.effects",
    "Transition": "rakaia.effects",
    "Executor": "rakaia.effects",
    "EffectCollisionError": "rakaia.effects",
    "DuplicateProducesError": "rakaia.effects",
    "Ref": "rakaia.effects",
    "RefResolver": "rakaia.effects",
    "UnresolvedRefError": "rakaia.effects",
    "check_disjoint_defaults": "rakaia.effects",
    "CollectingExecutor": "rakaia.executors",
    "InMemoryProjections": "rakaia.executors",
    "RecordingExecutor": "rakaia.executors",
    "SqliteExecutor": "rakaia.sqlite_executor",
    "SqliteProjectionReader": "rakaia.sqlite_executor",
    # Versioned handlers — projections
    "reconcile_by_key": "rakaia.projections",
    "reconcile_children": "rakaia.projections",
    "reconcile_tree": "rakaia.projections",
    "reconcile_aggregate": "rakaia.projections",
    "project_latest": "rakaia.projections",
    # Versioned handlers — registry
    "register_handler": "rakaia.registry",
    "register_simple": "rakaia.registry",
    "register_reducer": "rakaia.registry",
    "register_upcaster": "rakaia.registry",
    "HandlerRegistry": "rakaia.registry",
    "UpcasterRegistry": "rakaia.registry",
    "HandlerVersion": "rakaia.registry",
    "ReducerVersion": "rakaia.registry",
    "REDUCERS_META_STREAM": "rakaia.registry",
    "UpcasterVersion": "rakaia.registry",
    "HandlerOverlapError": "rakaia.registry",
    "HandlerGapError": "rakaia.registry",
    "HandlerDriftError": "rakaia.registry",
    "UpcasterConflictError": "rakaia.registry",
    "UpcasterChainError": "rakaia.registry",
    "get_default_registry": "rakaia.registry",
    "get_default_upcaster_registry": "rakaia.registry",
    "reset_default_registries": "rakaia.registry",
    "upcast": "rakaia.registry",
    "HANDLERS_META_STREAM": "rakaia.registry",
    "UPCASTERS_META_STREAM": "rakaia.registry",
    # Versioned handlers — replay
    "replay": "rakaia.replaying",
    "replay_messages": "rakaia.replaying",
    "merge_replay": "rakaia.replaying",
    "ENVELOPE_TS": "rakaia.replaying",
    "ReplayResult": "rakaia.replaying",
    "MissingReaderError": "rakaia.replaying",
    "UndecodableEventError": "rakaia.decoding",
    "PayloadMismatchError": "rakaia.payloads",
    "decode_payload": "rakaia.payloads",
    "encode_payload": "rakaia.payloads",
    "MergeKeyError": "rakaia.replaying",
    "TouchedSubject": "rakaia.replaying",
    "DriftLedger": "rakaia.drift",
    "ImpureHandlerError": "rakaia.source_hash",
    "ImpureHandlerWarning": "rakaia.source_hash",
    "UndeclaredTableWarning": "rakaia.declared_tables",
    "PipelineStep": "rakaia.order_check",
    "check_order": "rakaia.order_check",
    "OrderReport": "rakaia.order_check",
    "OrderFinding": "rakaia.order_check",
    "FindingKind": "rakaia.order_check",
    # Subscriber cursors
    "poll": "rakaia.subscription",
    "Poll": "rakaia.subscription",
    "PollStatus": "rakaia.subscription",
    # The consume loop, and what it records about an event it could not apply
    "consume": "rakaia.subscription",
    "Consumed": "rakaia.subscription",
    "OnErrorPolicy": "rakaia.subscription",
    # What the apply path raises, and the codes an outcome records for it
    "RakaiaError": "rakaia.errors",
    "REASON_CODES": "rakaia.errors",
    "UNHANDLED": "rakaia.errors",
    "EXCEPTION_TYPE_KEY": "rakaia.errors",
    "Outcome": "rakaia.outcomes",
    "OutcomeStatus": "rakaia.outcomes",
    "Stage": "rakaia.outcomes",
    "encode_outcome": "rakaia.outcomes",
    "decode_outcome": "rakaia.outcomes",
    "InMemoryOutcomeStore": "rakaia.outcomes",
    "JsonlOutcomeStore": "rakaia.jsonl_outcomes",
    # The consumer that holds the loop's wiring, so recording cannot be omitted
    "Consumer": "rakaia.consumer",
    "ConsumerCursorStore": "rakaia.consumer",
    "KeepsGeneration": "rakaia.consumer",
    "InMemoryConsumerCursorStore": "rakaia.consumer",
    # What a store or executor written outside this repo is built from: the same
    # rules the built-in ones share. The suites that hold them to account live
    # in `rakaia.testing`.
    "plan_appends": "rakaia.append_decision",
    "asks_for_count": "rakaia.append_decision",
    "plan_initial_write": "rakaia.append_decision",
    "StreamFacts": "rakaia.append_decision",
    "AppendPlan": "rakaia.append_decision",
    "AppendVerdict": "rakaia.append_decision",
    "PlannedWrite": "rakaia.append_decision",
    "page_of": "rakaia.read_decision",
    "check_page_size": "rakaia.read_decision",
    "check_tagged_read": "rakaia.read_decision",
    "pick_tagged": "rakaia.read_decision",
    # A store's lifecycle and shared rules (#404, #372)
    "decide_create": "rakaia.stream_rules",
    "decide_close": "rakaia.stream_rules",
    "CloseVerdict": "rakaia.stream_rules",
    "StreamConfig": "rakaia.stream_rules",
    "check_expiry_allowed": "rakaia.stream_rules",
    "is_expired": "rakaia.stream_rules",
    "reported_expiry": "rakaia.stream_rules",
    "check_delete": "rakaia.stream_rules",
    "check_protocol_delete": "rakaia.stream_rules",
    "is_producer_state_expired": "rakaia.producer",
    "outcome_order": "rakaia.outcomes",
    "clean_tags": "rakaia.types",
    "MAX_TAG_LENGTH": "rakaia.types",
    "MAX_CORRELATION_ID_LENGTH": "rakaia.types",
    "own_stamp": "rakaia.append_decision",
    "apply_effects": "rakaia.applying",
    "RowAccessor": "rakaia.applying",
    "UpsertOutcome": "rakaia.applying",
    "ApplyReport": "rakaia.effects",
    "OnDriftPolicy": "rakaia.drift",
    # Version
    # "__version__" is computed, not imported — see __getattr__.
}

# A literal list rather than one computed from `_EXPORTS` at import: a type
# checker reads this file without running it, and only a literal list tells it
# what is public. `just exports` writes it from `_EXPORTS`; `just exports-check`
# and `test_public_api.py` fail if the two disagree.
__all__ = [
    # BEGIN generated: __all__ (edit `_EXPORTS`, then run `just exports`)
    "AdoptsGeneration",
    "AnyEffect",
    "AppendOptions",
    "AppendPlan",
    "AppendResult",
    "AppendVerdict",
    "ApplyReport",
    "ChangeLabel",
    "CloseResult",
    "CloseVerdict",
    "ClosedBy",
    "CollectingExecutor",
    "Consumed",
    "Consumer",
    "ConsumerCursorStore",
    "ContentTypeMismatch",
    "CursorOptions",
    "CursorStore",
    "Delete",
    "DeleteNotAllowed",
    "DriftLedger",
    "DuplicateProducesError",
    "ENVELOPE_TS",
    "EXCEPTION_TYPE_KEY",
    "Effect",
    "EffectCollisionError",
    "EmptyJsonArray",
    "Envelope",
    "EnvelopeMetadata",
    "Exclude",
    "Executor",
    "ExpectedCountMismatch",
    "ExpiryNotAllowed",
    "ExternalEffect",
    "FindingKind",
    "ForeignOffset",
    "HANDLERS_META_STREAM",
    "HandlerDriftError",
    "HandlerGapError",
    "HandlerOverlapError",
    "HandlerRegistry",
    "HandlerResult",
    "HandlerVersion",
    "ImpureHandlerError",
    "ImpureHandlerWarning",
    "InMemoryConsumerCursorStore",
    "InMemoryOutcomeStore",
    "InMemoryProjections",
    "InvalidJson",
    "InvalidOffset",
    "JsonlOutcomeStore",
    "JsonlStreamStore",
    "KeepsGeneration",
    "ListsStreams",
    "MAX_CORRELATION_ID_LENGTH",
    "MAX_TAG_LENGTH",
    "MergeKeyError",
    "Migration",
    "MissingReaderError",
    "Offset",
    "OffsetGone",
    "OnDriftPolicy",
    "OnErrorPolicy",
    "OrderFinding",
    "OrderReport",
    "Outcome",
    "OutcomeStatus",
    "OutcomeStore",
    "PayloadMismatchError",
    "PipelineStep",
    "PlannedWrite",
    "Poll",
    "PollStatus",
    "ProducerAccepted",
    "ProducerDuplicate",
    "ProducerInvalidEpochSeq",
    "ProducerSequenceGap",
    "ProducerStaleEpoch",
    "ProducerState",
    "ProducerStreamClosed",
    "ProducerValidationResult",
    "ProjectionReader",
    "REASON_CODES",
    "REDUCERS_META_STREAM",
    "RakaiaError",
    "ReadPage",
    "ReadableStore",
    "RecordingExecutor",
    "ReducerVersion",
    "Ref",
    "RefResolver",
    "ReplayResult",
    "ReportsCreated",
    "ReportsGeneration",
    "ReportsSeq",
    "Retire",
    "RowAccessor",
    "RowEffect",
    "SegmentSizeMismatch",
    "SequenceConflict",
    "ServerOptions",
    "SpareKeys",
    "SqliteExecutor",
    "SqliteProjectionReader",
    "Stage",
    "StampedOffsetStore",
    "Stream",
    "StreamClosed",
    "StreamConfig",
    "StreamConfigConflict",
    "StreamError",
    "StreamFacts",
    "StreamMessage",
    "StreamNotFound",
    "StreamServerStore",
    "StreamStore",
    "TaggedReads",
    "TouchedSubject",
    "Transition",
    "UNHANDLED",
    "UPCASTERS_META_STREAM",
    "UndeclaredTableWarning",
    "UndecodableEventError",
    "UnresolvedRefError",
    "UpcasterChainError",
    "UpcasterConflictError",
    "UpcasterRegistry",
    "UpcasterVersion",
    "Update",
    "Upsert",
    "UpsertOutcome",
    "WritableStore",
    "append_if_changed",
    "apply_effects",
    "asks_for_count",
    "calculate_cursor",
    "check_delete",
    "check_disjoint_defaults",
    "check_expiry_allowed",
    "check_order",
    "check_page_size",
    "check_protocol_delete",
    "check_tagged_read",
    "clean_tags",
    "consume",
    "create_app",
    "decide_close",
    "decide_create",
    "decode_outcome",
    "decode_payload",
    "encode_outcome",
    "encode_payload",
    "envelope_actor",
    "generate_response_cursor",
    "get_default_registry",
    "get_default_upcaster_registry",
    "get_provenance",
    "history_effects",
    "is_expired",
    "is_producer_state_expired",
    "label_marker",
    "merge_replay",
    "migrate_all",
    "migrate_stream",
    "outcome_order",
    "own_stamp",
    "page_of",
    "pick_tagged",
    "plan_appends",
    "plan_initial_write",
    "poll",
    "project_latest",
    "provenance",
    "reconcile_aggregate",
    "reconcile_by_key",
    "reconcile_children",
    "reconcile_tree",
    "register_handler",
    "register_reducer",
    "register_simple",
    "register_upcaster",
    "replay",
    "replay_messages",
    "reported_expiry",
    "reset_default_registries",
    "seed_stream",
    "snapshots_equal",
    "upcast",
    "app",
    "__version__",
    # END generated: __all__
]


def _installed_version() -> str:
    """The installed distribution's version.

    The distribution is `rakaia-streams`; the import name is `rakaia` (plain
    `rakaia` was taken on PyPI), so the lookup cannot use `__name__`.

    Falls back to ``"0.0.0+unknown"`` when the package is not installed at all —
    running straight from a source tree with no metadata. A sentinel is better
    than a plausible-looking number: it cannot be mistaken for a release.
    """
    from importlib.metadata import PackageNotFoundError, version

    try:
        return version("rakaia-streams")
    except PackageNotFoundError:  # pragma: no cover - source tree without install
        return "0.0.0+unknown"


#: Guards the one-time construction of `app`. See `__getattr__`.
_app_lock = threading.Lock()


def __getattr__(name: str) -> Any:
    """Resolve a public name on first use (PEP 562).

    The resolved value is cached in `globals()`, so this runs once per name and
    every later access is an ordinary module attribute.

    Only `app` needs the lock. A mapped name resolves through
    `importlib.import_module`, which is itself serialised and idempotent, so two
    threads racing for one get the same object either way; the worst case is a
    duplicated `getattr`. `app` is *constructed* here, and construction is not
    idempotent — it allocates a `StreamStore`. Without the lock, every thread
    that got past the cache check built its own, and all but the last were
    orphaned: live, holding their own log, and unreachable through
    `rakaia.app`. Measured at 16 threads: 16 stores, 15 of them lost. The eager
    `app = create_app()` this replaced was serialised by the import lock, so the
    lock is restoring a property that used to come for free rather than adding
    one.
    """
    if name == "app":
        # The default ASGI app, for `uvicorn rakaia:app`. Built here rather than
        # at module scope so that importing the framework does not allocate a
        # server's worth of state — this is the singleton the eager version
        # created in every process.
        with _app_lock:
            # Re-checked inside the lock: a thread that waited here while
            # another built it must take that one, not build a second.
            if "app" not in globals():
                from .protocol_server import create_app

                globals()["app"] = create_app()
            return globals()["app"]

    if name == "__version__":
        value: Any = _installed_version()
    else:
        module = _EXPORTS.get(name)
        if module is None:
            raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
        import importlib

        value = getattr(importlib.import_module(module), name)

    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(__all__)
