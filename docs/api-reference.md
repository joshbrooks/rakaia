---
icon: lucide/list
---

# Python API reference

Every name the two packages export, with its signature. This page is generated
from `rakaia.__all__` and `django_rakaia.__all__`, so it lists exactly what is
importable and nothing else.

For *what these names promise* — which are stable, which may change, and how to
pin a version — see [the public API](public-api.md). This page is the index; that
page is the contract.

!!! note "Generated file"

    Do not edit by hand. Run `just api-reference` and commit the result.


## Running a server

| Name | Import from | Signature | What it does |
|---|---|---|---|
| `app` | `rakaia` | `(scope: 'Scope', receive: 'Receive', send: 'Send') -> 'None'` | — |
| `create_app` | `rakaia` | `(store: 'StreamServerStore \| None' = None, options: 'ServerOptions \| None' = None) -> 'ASGIApp'` | Create a plain ASGI application implementing the Durable Streams protocol. |
| `get_asgi_app` | `django_rakaia` | `(options: 'ServerOptions \| None' = None, store: 'StreamServerStore \| None' = None, *, reshape_events: 'dict[str, Callable[[Any], Any]] \| None' = None) -> 'ASGIApp'` | Get the Rakaia ASGI application configured with the store `RAKAIA_STORE` names. |
| `ServerOptions` | `rakaia` | `(long_poll_timeout: 'float' = <factory>, cursor_options: 'CursorOptions' = <factory>, enable_fault_injection: 'bool' = <factory>, read_page_size: 'int \| None' = 1000, max_body_bytes: 'int \| None' = 8388608, allowed_origins: 'tuple[str, ...]' = ('*',), authorize: 'Authorize \| None' = None, reshape_events: 'dict[str, Callable[[Any], Any]]' = <factory>, sse_max_seconds: 'float \| None' = 60.0) -> None` | Configuration for the ASGI handler. |
| `get_store` | `django_rakaia` | `() -> rakaia.protocols.StreamServerStore` | Get the configured stream store. |
| `reset_store_cache` | `django_rakaia` | `() -> None` | Drop every memoised store, so the next `get_store()` rebuilds. |

## Reading and writing streams

| Name | Import from | Signature | What it does |
|---|---|---|---|
| `Stream` | `rakaia` | `(path: 'str', content_type: 'str \| None' = None, current_offset: 'Offset' = '0000000000000000_0000000000000000', last_seq: 'str \| None' = None, ttl_seconds: 'int \| None' = None, expires_at: 'str \| None' = None, created_at: 'float' = 0.0, generation: 'str' = '', last_activity_at: 'float' = 0.0, producers: 'dict[str, ProducerState]' = <factory>, closed: 'bool' = False, closed_by: 'ClosedBy \| None' = None) -> None` | Stream metadata. |
| `StreamStore` | `rakaia` | `(*, permanent: 'bool' = False) -> 'None'` | In-memory store for durable streams. |
| `StampedOffsetStore` | `rakaia` | `(store: 'StreamServerStore', *, stamp: 'Callable[[str], str]') -> 'None'` | A `StreamServerStore` whose offsets carry the stream's generation and an app stamp, so an offset from another copy of the stream answers 410. |
| `JsonlStreamStore` | `rakaia` | `(root: 'str \| Path', *, segment_size: 'int' = 10000, fsync: 'bool' = True, permanent: 'bool' = False)` | A `rakaia.StreamServerStore` over a directory of JSONL files. |
| `SegmentSizeMismatch` | `rakaia` | — | The store was opened with a `segment_size` other than the stream's own. |
| `DjangoStreamStore` | `django_rakaia` | `(*, using: 'str \| None' = None, permanent: 'bool \| None' = None) -> 'None'` | A durable store backed by the django_rakaia ORM models. |
| `ReadableStore` | `rakaia` | `(*args, **kwargs)` | A store `replay()` can read events from. |
| `WritableStore` | `rakaia` | `(*args, **kwargs)` | A store the event-sourcing framework both writes to and reads from. |
| `StreamServerStore` | `rakaia` | `(*args, **kwargs)` | A store that can back a Durable Streams **protocol server**. |
| `TaggedReads` | `rakaia` | `(*args, **kwargs)` | An optional extra for a store that can return the events carrying given tags. |
| `ReportsCreated` | `rakaia` | `(*args, **kwargs)` | An optional extra for a store that can say whether a create made the stream. |
| `ReportsGeneration` | `rakaia` | `(*args, **kwargs)` | An optional extra for a store that stamps each creation of a stream. |
| `ReportsSeq` | `rakaia` | `(*args, **kwargs)` | An optional extra for a store that can say where an offset falls in a stream. |
| `AdoptsGeneration` | `rakaia` | `(*args, **kwargs)` | An optional extra for a store that can take another store's stream stamp. |
| `ListsStreams` | `rakaia` | `(*args, **kwargs)` | An optional extra for a store that can list every stream it holds. |
| `append_event` | `django_rakaia` | `(store: 'WritableStore', stream_path: 'str', payload: 'dict[str, Any] \| DataclassInstance', *, label: 'str', actor: 'Any' = None, event_ts: 'float \| None' = None, metadata: 'dict[str, Any] \| None' = None, tags: 'Sequence[str]' = (), correlation_id: 'str \| None' = None) -> 'AppendResult'` | Append one enveloped event to ``stream_path``, creating the stream if absent. |
| `append_if_changed` | `rakaia` | `(store: 'WritableStore', path: 'str', data: 'bytes', *, current: 'Any', options: 'AppendOptions \| None' = None, snapshot_of: 'Callable[[dict[str, Any]], Any] \| None' = None) -> 'bool'` | Append `data` to `path` only if its snapshot differs from `current`. |
| `seed_stream` | `rakaia` | `(path: 'str', events: 'Iterable[SeedEvent]' = (), *, store: 'S \| None' = None, encoder: 'type[json.JSONEncoder] \| None' = None) -> 'S \| StreamStore'` | Create ``path`` and append ``events`` to it, in list order. |
| `migrate_stream` | `rakaia` | `(source: 'ReadableStore', target: 'WritableStore', path: 'str', *, batch_size: 'int' = 500) -> 'Migration'` | Copy `path` from `source` to `target`, returning what survived. |
| `migrate_all` | `rakaia` | `(source: 'ReadableStore', target: 'WritableStore', *, batch_size: 'int' = 500) -> 'list[Migration]'` | Copy every stream `source` can list, in listing order. |
| `Migration` | `rakaia` | `(path: 'str', events: 'int', offsets_preserved: 'bool', head_preserved: 'bool', notes: 'tuple[str, ...]' = <factory>) -> None` | What one stream's copy achieved, and what it could not carry. |
| `create_stream_event` | `django_rakaia` | `(stream_paths: str \| list[str] \| collections.abc.Callable[[django.db.models.base.Model], str \| list[str]], to_dataclass: collections.abc.Callable[[django.db.models.base.Model], typing.Any], instance: django.db.models.base.Model, action: str, using: str \| None = None) -> django_rakaia.models.StreamEvent \| None` | Create a stream event for the given model instance. |
| `AppendOptions` | `rakaia` | `(seq: 'str \| None' = None, content_type: 'str \| None' = None, producer_id: 'str \| None' = None, producer_epoch: 'int \| None' = None, producer_seq: 'int \| None' = None, close: 'bool' = False, label: 'ChangeLabel \| str' = '', metadata: 'EnvelopeMetadata \| dict[str, Any] \| None' = None, event_ts: 'float \| None' = None, tags: 'tuple[str, ...]' = (), correlation_id: 'str \| None' = None, expected_count: 'int \| None' = None) -> None` | Options for append operations. |
| `AppendResult` | `rakaia` | `(message: 'StreamMessage \| None' = None, producer_result: 'ProducerValidationResult \| None' = None, stream_closed: 'bool' = False, event_id: 'int \| None' = None, messages: 'tuple[StreamMessage, ...]' = ()) -> None` | Result of an append operation. |
| `CloseResult` | `rakaia` | `(final_offset: 'Offset' = '', already_closed: 'bool' = False, producer_result: 'ProducerValidationResult \| None' = None) -> None` | Result of a close operation. |
| `ClosedBy` | `rakaia` | `(producer_id: 'str', epoch: 'int', seq: 'int') -> None` | Tracks which producer tuple closed a stream (for idempotent close). |
| `StreamMessage` | `rakaia` | `(data: 'bytes', offset: 'Offset', timestamp: 'float', event_ts: 'float \| None' = None, label: 'ChangeLabel \| str' = '', metadata: 'EnvelopeMetadata \| dict[str, Any] \| None' = None, tags: 'tuple[str, ...]' = (), correlation_id: 'str \| None' = None) -> None` | A single message in a stream. |
| `Offset` | `rakaia` | — | — |
| `ReadPage` | `rakaia` | `(messages: ForwardRef('list[T]'), up_to_date: ForwardRef('bool'))` | What a store's ``read`` returns. It unpacks as ``messages, up_to_date``. |
| `ChangeLabel` | `rakaia` | — | — |
| `Envelope` | `rakaia` | `(label: 'ChangeLabel \| str' = '', metadata: 'EnvelopeMetadata \| dict[str, Any] \| None' = None, event_ts: 'float \| None' = None, tags: 'tuple[str, ...]' = (), correlation_id: 'str \| None' = None) -> None` | What an event says about itself, apart from its body. |
| `EnvelopeMetadata` | `rakaia` | — | The metadata keys rakaia reads or writes on an event. |
| `Poll` | `rakaia` | `(messages: 'list[StreamMessage]', cursor: 'Offset \| None', status: 'PollStatus', generation: 'str \| None' = None) -> None` | The result of polling a stream from a cursor. |
| `PollStatus` | `rakaia` | `(*values)` | Outcome of a `poll`: |
| `poll` | `rakaia` | `(store: 'CursorStore', path: 'str', cursor: 'Offset \| None', *, generation: 'str \| None' = None) -> 'Poll'` | Read `path` forward from `cursor`, detecting a rewound log. |
| `poll_consumer` | `django_rakaia` | `(store: 'CursorStore', consumer_id: 'str', stream_path: 'str') -> 'Poll'` | Load this consumer's cursor and poll `stream_path` for the delta. |

## Rebuilding tables (replay)

| Name | Import from | Signature | What it does |
|---|---|---|---|
| `replay` | `rakaia` | `(store: 'ReadableStore', stream_path: 'str', executor: 'Executor', *, handler_registry: 'HandlerRegistry \| None' = None, upcaster_registry: 'UpcasterRegistry \| None' = None, start_seq: 'int' = 0, end_seq: 'int \| None' = None, event_match: 'str \| None' = None, on_drift: "OnDriftPolicy \| Literal['warn', 'raise']" = <OnDriftPolicy.WARN: 'warn'>, reader: 'ProjectionReader \| None' = None) -> 'ReplayResult'` | Replay events in `stream_path` from `start_seq` (inclusive) to `end_seq` (exclusive) through the registered handlers, applying produced effects via `executor`. |
| `replay_messages` | `rakaia` | `(messages: 'Iterable[StreamMessage]', stream_path: 'str', executor: 'Executor', *, first_seq: 'int' = 0, handler_registry: 'HandlerRegistry \| None' = None, upcaster_registry: 'UpcasterRegistry \| None' = None, event_match: 'str \| None' = None, on_drift: "OnDriftPolicy \| Literal['warn', 'raise']" = <OnDriftPolicy.WARN: 'warn'>, reader: 'ProjectionReader \| None' = None) -> 'ReplayResult'` | Run `messages` through the handlers, numbering the first ``first_seq``. |
| `replay_stream` | `django_rakaia` | `(stream_path: 'str', *, executor: 'Executor \| None' = None, reader: 'ProjectionReader \| None' = None, handler_registry: 'HandlerRegistry \| None' = None, upcaster_registry: 'UpcasterRegistry \| None' = None, start_seq: 'int' = 0, end_seq: 'int \| None' = None, event_match: 'str \| None' = None, on_drift: "OnDriftPolicy \| Literal['warn', 'raise']" = <OnDriftPolicy.WARN: 'warn'>, store: 'ReadableStore \| None' = None) -> 'ReplayResult'` | Replay ``stream_path`` through the Django executor + reader by default. |
| `append_and_project` | `django_rakaia` | `(stream_path: 'str', data: 'bytes', options: 'AppendOptions \| None' = None, *, store: 'DjangoStreamStore \| None' = None, handler_registry: 'HandlerRegistry \| None' = None, upcaster_registry: 'UpcasterRegistry \| None' = None, event_match: 'str \| None' = None, on_drift: "OnDriftPolicy \| Literal['warn', 'raise']" = <OnDriftPolicy.WARN: 'warn'>) -> 'tuple[AppendResult, ReplayResult]'` | Append `data` to `stream_path` and run its handlers on that event, in one transaction on the store's database alias. |
| `merge_replay` | `rakaia` | `(store: 'ReadableStore', stream_paths: 'list[str]', executor: 'Executor', *, order_key: 'str \| _EnvelopeTs' = 'ts', handler_registry: 'HandlerRegistry \| None' = None, upcaster_registry: 'UpcasterRegistry \| None' = None, event_match: 'str \| None' = None, on_drift: "OnDriftPolicy \| Literal['warn', 'raise']" = <OnDriftPolicy.WARN: 'warn'>, reader: 'ProjectionReader \| None' = None) -> 'ReplayResult'` | Replay several streams merged into one deterministic total order. |
| `ReplayResult` | `rakaia` | `(events_processed: 'int' = 0, effects_applied: 'int' = 0, external: 'list[ExternalEffect]' = <factory>, drift: 'DriftLedger' = <factory>) -> None` | Summary of a single replay() invocation. |
| `DriftLedger` | `rakaia` | `(on_drift: "OnDriftPolicy \| Literal['warn', 'raise']" = <OnDriftPolicy.WARN: 'warn'>, warnings: 'list[str]' = <factory>, drifted: 'list[str]' = <factory>) -> None` | The drift check, its warn-once memory, and its hash memo, in one object. |
| `ImpureHandlerError` | `rakaia` | — | A handler cannot be fingerprinted and strict fingerprints are on. |
| `ImpureHandlerWarning` | `rakaia` | — | A handler cannot be fully fingerprinted: edits to part of it go unnoticed. |
| `UndeclaredTableWarning` | `rakaia` | — | A handler wrote or read a table or column its registration did not declare. |
| `PipelineStep` | `rakaia` | `(name: 'str', reads: 'str \| Iterable[str] \| None' = None, writes: 'str \| Iterable[str] \| None' = None, *, may_overwrite: 'str \| Iterable[str]' = (), by: 'str \| None' = None, writers: 'dict[str, frozenset[str]] \| None' = None, undeclared: 'Iterable[str]' = ()) -> 'None'` | One step of a consumer's pipeline, and what it reads and writes. |
| `check_order` | `rakaia` | `(steps: 'Sequence[PipelineStep]') -> 'OrderReport'` | Check that ``steps``, in the order given, read and overwrite only what they should. |
| `OrderReport` | `rakaia` | `(findings: 'tuple[OrderFinding, ...]') -> None` | What `check_order` found. ``ok`` only when every step is known and nothing reads stale data or overwrites without saying so; shared writers and outside inputs are information, not failures. |
| `OrderFinding` | `rakaia` | `(kind: 'FindingKind', step: 'str', unit: 'str', others: 'tuple[str, ...]' = ()) -> None` | One thing `check_order` found, about one step and one table or column. |
| `FindingKind` | `rakaia` | `(*values)` | What `check_order` found; `check_order` says what each one means. |
| `fold_events` | `django_rakaia` | `(events: 'Sequence[dict[str, Any] \| DataclassInstance]', registry: 'HandlerRegistry', *, reader: 'ProjectionReader \| None' = None, executor: 'Executor \| None' = None, label: 'str' = 'import', scratch_path: 'str' = '_scratch/fold', start_seq: 'int') -> 'None'` | Project ``events`` now, through the handlers a replay would use. |
| `project_latest` | `rakaia` | `(messages: 'Sequence[StreamMessage]', model_label: 'str', *, subject_of: 'Callable[[dict[str, Any]], Any]', defaults_of: 'Callable[[StreamMessage, dict[str, Any]], dict[str, Any]]', subject_field: 'str' = 'subject', tombstone_labels: 'Sequence[str]' = ('delete',)) -> 'list[Effect]'` | Project each subject's **latest** snapshot into one row — the current-state read model behind an event log. |

## Describing changes (effects)

| Name | Import from | Signature | What it does |
|---|---|---|---|
| `Effect` | `rakaia` | — | — |
| `AnyEffect` | `rakaia` | — | — |
| `HandlerResult` | `rakaia` | — | — |
| `Upsert` | `rakaia` | `(model_label: 'str', lookup: 'dict[str, Any]', defaults: 'dict[str, Any] \| None' = None, produces: 'str \| None' = None) -> None` | Create the row matching ``lookup``, or update it in place — the replay-safe write. Re-applying converges to the same row. |
| `Update` | `rakaia` | `(model_label: 'str', lookup: 'dict[str, Any]', defaults: 'dict[str, Any] \| None' = None) -> None` | Update-if-exists: the rows matching ``lookup`` are updated in place and **never** inserted (a no-op when nothing matches or ``defaults`` is empty). |
| `Delete` | `rakaia` | `(model_label: 'str', lookup: 'dict[str, Any]', spare: 'Exclude \| SpareKeys \| None' = None) -> None` | Hard-delete the rows matching ``lookup``, minus any ``spare``. |
| `Retire` | `rakaia` | `(model_label: 'str', lookup: 'dict[str, Any]', patch: 'dict[str, Any]', spare: 'SpareKeys \| None' = None, transition: 'Transition \| None' = None) -> None` | Soft-delete: the rows matching ``lookup`` (minus ``spare``) are UPDATEd with ``patch`` instead of DELETEd, e.g. ``{"resolved_at": <event ts>}``. |
| `Exclude` | `rakaia` | `(lookup: 'dict[str, Any]') -> None` | Spare rows from a delete via a single flat lookup. |
| `RowEffect` | `rakaia` | `(model_label: 'str', lookup: 'dict[str, Any]') -> None` | The row identity every database effect shares. |
| `ExternalEffect` | `rakaia` | `(kind: 'str', payload: 'dict[str, Any]') -> None` | An application-level side effect: an email, a webhook, a payment. |
| `Ref` | `rakaia` | `(produces: 'str', field: 'str' = 'pk') -> None` | A batch-local reference to a row a *sibling* effect materialises. |
| `RefResolver` | `rakaia` | `() -> 'None'` | Resolves `Ref` placeholders against rows produced earlier in one batch. |
| `UnresolvedRefError` | `rakaia` | — | A `Ref` names a `produces` id no earlier effect in the batch produced (a forward reference or a typo). |
| `Transition` | `rakaia` | `(kind: 'str', key_fields: 'tuple[str, ...]') -> None` | A retire's opt-in request for per-flip notifications. |
| `TouchedSubject` | `rakaia` | `(model_label: 'str', lookup: 'dict[str, Any]') -> None` | One subject a replay pass's per-event handlers wrote: the target model and the ``lookup`` identifying the affected row(s), taken straight from the applied Effect. |

## Registering rules (handlers, reducers, upcasters)

| Name | Import from | Signature | What it does |
|---|---|---|---|
| `register_handler` | `rakaia` | `(name: 'str', event_match: 'str \| Iterable[str]', effective_from: 'int', effective_to: 'int \| None' = None, *, match_field: 'str \| None' = None, stage: 'int' = 0, registry: 'HandlerRegistry \| None' = None, reads: 'str \| Iterable[str] \| None' = None, writes: 'str \| Iterable[str] \| None' = None, payload_type: 'type \| None' = None) -> 'Callable[[Any], Any]'` | Decorator that registers a handler version with the default registry. |
| `register_reducer` | `rakaia` | `(name: 'str', stage: 'int', *, registry: 'HandlerRegistry \| None' = None) -> 'Callable[[_HandlerT], _HandlerT]'` | Decorator that registers a per-stage reduce step with the default registry. |
| `register_simple` | `rakaia` | `(name: 'str', event_match: 'str \| Iterable[str]', *, match_field: 'str \| None' = None, stage: 'int' = 0, registry: 'HandlerRegistry \| None' = None, reads: 'str \| Iterable[str] \| None' = None, writes: 'str \| Iterable[str] \| None' = None, payload_type: 'type \| None' = None) -> 'Callable[[Any], Any]'` | Register an always-on handler — the common "just project" case. |
| `register_upcaster` | `rakaia` | `(event_match: 'str', from_version: 'int', *, match_field: 'str \| None' = None, registry: 'UpcasterRegistry \| None' = None) -> 'Callable[[_UpcasterT], _UpcasterT]'` | Decorator that registers an upcaster from `from_version` to `from_version+1`. |
| `upcast` | `rakaia` | `(event: 'dict[str, Any]', event_match: 'str', *, registry: 'UpcasterRegistry \| None' = None, drift: 'DriftLedger \| None' = None) -> 'dict[str, Any]'` | Normalise `event` to the current schema for `event_match`. |
| `HandlerRegistry` | `rakaia` | `(store: 'WritableStore \| None' = None, *, stream_path: 'str' = '__rakaia__:handlers') -> 'None'` | Registry of versioned handlers, optionally backed by a meta-stream. |
| `UpcasterRegistry` | `rakaia` | `(store: 'WritableStore \| None' = None, *, stream_path: 'str' = '__rakaia__:upcasters') -> 'None'` | Registry of schema-version upcasters, keyed by (event_match, from_version, match_field). |
| `HandlerVersion` | `rakaia` | `(name: 'str', event_match: 'str \| frozenset[str]', effective_from: 'int', effective_to: 'int \| None', fn: 'Callable[..., HandlerResult]', dotted_path: 'str', source_hash: 'str', match_field: 'str \| None' = None, stage: 'int' = 0, registered_in: 'str \| None' = None, reference_hash: 'str \| None' = None, reads: 'frozenset[str] \| None' = None, writes: 'frozenset[str] \| None' = None, payload_type: 'type \| None' = None) -> None` | One registered version of a handler. |
| `ReducerVersion` | `rakaia` | `(name: 'str', stage: 'int', fn: 'Callable[..., HandlerResult]', dotted_path: 'str', source_hash: 'str', registered_in: 'str \| None' = None) -> None` | A per-stage reduce step: recompute an aggregate once from the projections. |
| `UpcasterVersion` | `rakaia` | `(event_match: 'str', from_version: 'int', fn: 'Callable[[dict[str, Any]], dict[str, Any]]', dotted_path: 'str', source_hash: 'str', match_field: 'str \| None' = None, registered_in: 'str \| None' = None) -> None` | One registered upcaster: transforms event from `from_version` to next. |
| `get_default_registry` | `rakaia` | `() -> 'HandlerRegistry'` | Return the process-wide default handler registry. |
| `get_default_upcaster_registry` | `rakaia` | `() -> 'UpcasterRegistry'` | Return the process-wide default upcaster registry. |
| `reset_default_registries` | `rakaia` | `() -> 'None'` | Reset both process-wide default registries (handlers + upcasters). |
| `check_disjoint_defaults` | `rakaia` | `(effects: 'Iterable[Effect]') -> 'None'` | Raise EffectCollisionError if two write effects targeting the same (model_label, lookup) row share any key in their `defaults`. |

## Applying changes (executors and readers)

| Name | Import from | Signature | What it does |
|---|---|---|---|
| `Executor` | `rakaia` | `(*args, **kwargs)` | Applies a batch of effects to durable storage. |
| `CollectingExecutor` | `rakaia` | `() -> 'None'` | An Executor that records effects instead of applying them. |
| `RecordingExecutor` | `rakaia` | `(inner: 'Executor') -> 'None'` | Applies through another `Executor` **and** keeps what it passed on. |
| `DjangoExecutor` | `django_rakaia` | `(*, skip_unchanged: 'bool' = False, using: 'str \| None' = None, normalizers: 'Sequence[Normalizer] \| None' = None, batch_updates: 'bool' = False) -> 'None'` | Apply Effects via Django's ORM. |
| `InMemoryProjections` | `rakaia` | `() -> 'None'` | An in-memory `Executor` **and** `ProjectionReader` over dict-backed tables. |
| `SqliteExecutor` | `rakaia` | `(database: 'str \| PathLike[str] \| sqlite3.Connection' = ':memory:') -> 'None'` | An `Executor` that applies effects to a SQLite database. |
| `ProjectionReader` | `rakaia` | `(*args, **kwargs)` | Read-only view over materialised projections. |
| `SqliteProjectionReader` | `rakaia` | `(connection: 'sqlite3.Connection') -> 'None'` | A `ProjectionReader` over the tables `SqliteExecutor` writes. |
| `DjangoProjectionReader` | `django_rakaia` | `(*, using: 'str \| None' = None) -> 'None'` | Read-only projection accessor over `apps.get_model(...).objects`. |
| `PreloadedProjectionReader` | `django_rakaia` | `(effects: 'Iterable[Effect]', *, using: 'str \| None' = None) -> 'None'` | A :class:`DjangoProjectionReader` that bulk-fetches, up front, the rows a batch of effects will look up — so each :meth:`get` serves from an in-memory snapshot instead of issuing one ``SELECT``… |
| `ModelStreamReader` | `django_rakaia` | `(*, queryset_for: 'Callable[[str], QuerySet[Any]]', order_by: 'str', to_payload: 'Callable[[Any], dict[str, Any]]', chunk_size: 'int' = 1000) -> 'None'` | A read-only adapter that satisfies the subset of the `StreamStore` interface that `rakaia.replay` uses. |

## Writing your own store or executor

| Name | Import from | Signature | What it does |
|---|---|---|---|
| `plan_appends` | `rakaia` | `(facts: 'StreamFacts', items: 'Sequence[AppendOptions \| None]', *, payloads: 'Sequence[bytes]', producer_states: 'Mapping[str, ProducerState \| None] \| None' = None, now: 'float') -> 'AppendPlan'` | Decide a batch of appends and work out what each admitted item stores. |
| `asks_for_count` | `rakaia` | `(items: 'Sequence[AppendOptions \| None]') -> 'bool'` | Whether any append in `items` states an ``expected_count``, so the store must put ``message_count`` in its `StreamFacts`. |
| `plan_initial_write` | `rakaia` | `(content_type: 'str \| None', data: 'bytes') -> 'AppendPlan'` | What the body of a create writes, as a plan of one. |
| `StreamFacts` | `rakaia` | `(closed: 'bool' = False, closed_by: 'ClosedBy \| None' = None, content_type: 'str \| None' = None, last_seq: 'str \| None' = None, message_count: 'int \| None' = None) -> None` | What the admission rules need to know about a stream, whatever the backend. |
| `AppendPlan` | `rakaia` | `(verdicts: 'list[AppendVerdict]', writes: 'list[PlannedWrite \| None]', last_seq: 'str \| None' = None, close: 'bool' = False, closed_by: 'ClosedBy \| None' = None, producer_commits: 'dict[str, ProducerAccepted]' = <factory>) -> None` | The decision for a batch of appends (one append is a batch of one) and what to store for it. |
| `AppendVerdict` | `rakaia` | `(write: 'bool', stream_closed: 'bool' = False, producer_result: 'ProducerValidationResult \| None' = None) -> None` | What the rules decided for one append. |
| `PlannedWrite` | `rakaia` | `(payloads: 'tuple[bytes, ...]', envelope: 'Envelope' = <factory>, close: 'bool' = False) -> None` | One admitted item, as it is to be stored. |
| `page_of` | `rakaia` | `(messages: 'list[T]', limit: 'int \| None') -> 'ReadPage[T]'` | Cut `messages` to one page: ``(page, up_to_date)``. |
| `check_page_size` | `rakaia` | `(limit: 'int \| None') -> 'None'` | Raise `ValueError` for a page `limit` below 1; `None` is allowed. |
| `check_tagged_read` | `rakaia` | `(tags: 'tuple[str, ...]', limit: 'int \| None') -> 'tuple[str, ...]'` | The cleaned `tags` of a `read_tagged` call, or `ValueError` for a bad call. |
| `pick_tagged` | `rakaia` | `(messages: 'list[StreamMessage]', tags: 'tuple[str, ...]', *, newest_first: 'bool', limit: 'int \| None') -> 'list[StreamMessage]'` | The messages of `messages` (oldest first) that carry every one of `tags`. |
| `decide_create` | `rakaia` | `(path: 'str', existing: 'StreamConfig \| None', requested: 'StreamConfig', *, permanent: 'bool' = False) -> 'bool'` | Whether to create `path`: True for a new stream, False when `existing` is the same stream asked for again, which a store answers with it unchanged. |
| `decide_close` | `rakaia` | `(*, closed: 'bool', closed_by: 'ClosedBy \| None', producer: 'tuple[str, int, int] \| None' = None, producer_state: 'ProducerState \| None' = None, now: 'float') -> 'CloseVerdict'` | Decide a close, plain or fenced. |
| `CloseVerdict` | `rakaia` | `(close: 'bool', already_closed: 'bool', producer_result: 'ProducerValidationResult \| None' = None, closed_by: 'ClosedBy \| None' = None, touch: 'bool' = False) -> None` | What a close does. |
| `StreamConfig` | `rakaia` | `(content_type: 'str \| None' = None, ttl_seconds: 'int \| None' = None, expires_at: 'str \| None' = None, closed: 'bool' = False) -> None` | What a create asks for, and what an existing stream was created with. |
| `check_expiry_allowed` | `rakaia` | `(path: 'str', ttl_seconds: 'int \| None', expires_at: 'str \| None', *, permanent: 'bool' = False) -> 'None'` | Raise `ExpiryNotAllowed` if a permanent store is asked for an expiry. |
| `is_expired` | `rakaia` | `(ttl_seconds: 'int \| None', expires_at: 'str \| None', last_activity_at: 'float', *, now: 'float', permanent: 'bool' = False) -> 'bool'` | Whether a stream has aged out, by sliding TTL or by absolute expiry. |
| `reported_expiry` | `rakaia` | `(ttl_seconds: 'int \| None', expires_at: 'str \| None', *, permanent: 'bool' = False) -> 'tuple[int \| None, str \| None]'` | The TTL and expiry `get` reports: none at all on a permanent store, which serves a stream given one earlier as live. |
| `check_delete` | `rakaia` | `(path: 'str', *, permanent: 'bool' = False, force: 'bool' = False) -> 'None'` | Raise `DeleteNotAllowed` for a `delete()` from Python on a permanent store, unless the caller passed ``force=True``. |
| `check_protocol_delete` | `rakaia` | `(path: 'str', *, permanent: 'bool' = False) -> 'None'` | Raise `DeleteNotAllowed` if a client may not delete `path`. |
| `is_producer_state_expired` | `rakaia` | `(state: 'ProducerState', *, now: 'float') -> 'bool'` | Whether `state` has aged out and should be treated as absent. |
| `own_stamp` | `rakaia` | `(last_event_ts: 'float \| None', *, now: 'float') -> 'float'` | The event time a store stamps: `now`, but never before its last stamp. |
| `clean_tags` | `rakaia` | `(tags: 'Iterable[str]') -> 'tuple[str, ...]'` | `tags` sorted with duplicates removed, or `ValueError` for a bad one. |
| `MAX_TAG_LENGTH` | `rakaia` | — | — |
| `MAX_CORRELATION_ID_LENGTH` | `rakaia` | — | — |
| `outcome_order` | `rakaia` | `(outcome: 'Outcome') -> 'tuple[bool, str, str]'` | The sort key every `OutcomeStore.latest` uses, so all backends return one order: by offset, with outcomes that have none last, then by subject. |
| `apply_effects` | `rakaia` | `(effects: 'Iterable[Effect]', *, upsert: "Callable[[Upsert], tuple[UpsertOutcome \| Literal['created', 'written', 'skipped'], RowAccessor]]", update_run: 'Callable[[list[Update]], None]', delete: 'Callable[[Delete], None]', retire: 'Callable[[Retire], list[dict[str, Any]]]') -> 'ApplyReport'` | Apply `effects` through the four writes an executor supplies. |
| `RowAccessor` | `rakaia` | — | — |
| `UpsertOutcome` | `rakaia` | `(*values)` | How an upsert resolved; see `ApplyReport` for what the three mean. |
| `ApplyReport` | `rakaia` | `(retire_flips: 'list[tuple[Retire, list[dict[str, Any]]]]' = <factory>, upserts_created: 'int' = 0, upserts_written: 'int' = 0, upserts_skipped: 'int' = 0) -> None` | What ``Executor.apply`` observed while applying a batch. |
| `OnDriftPolicy` | `rakaia` | `(*values)` | What to do when a rule's source no longer matches its registered hash. |

## Rehearsing a rebuild safely

| Name | Import from | Signature | What it does |
|---|---|---|---|
| `rebuild_and_verify` | `django_rakaia` | `(stream_path: 'str', *, into: 'str', live_models: 'Sequence[type[Model]]', source: 'ReadableStore \| None' = None, live_using: 'str' = 'default', registry: 'HandlerRegistry \| None' = None, upcaster_registry: 'UpcasterRegistry \| None' = None, normalizers: 'Sequence[Normalizer] \| None' = None, event_match: 'str \| None' = None, on_drift: "OnDriftPolicy \| Literal['warn', 'raise']" = <OnDriftPolicy.WARN: 'warn'>) -> 'DiffReport'` | Rebuild ``stream_path`` into ``into`` under both guards and diff the result against the live rows. |
| `GuardNotArmed` | `django_rakaia` | — | The read guard did not fire on a deliberate ambient query, so a green verdict from this run would be unsupported. |
| `ScratchAliasNotEmpty` | `django_rakaia` | — | The ``into`` alias already holds rows for a model being rebuilt. |
| `deny_database_access` | `django_rakaia` | `(*aliases: 'str') -> 'Iterator[None]'` | Raise :class:`AmbientDatabaseAccess` on any query to ``aliases`` in the block. |
| `assert_no_live_writes` | `django_rakaia` | `(*models: 'type[Model]', using: 'str' = 'default') -> 'Iterator[None]'` | Assert the ``using`` row counts of ``models`` are unchanged across the block. |
| `AmbientDatabaseAccess` | `django_rakaia` | — | A guarded connection alias was queried inside ``deny_database_access`` — a handler (or a helper it calls) read the database directly instead of through the injected reader. |
| `LiveWriteLeaked` | `django_rakaia` | — | A guarded model's row count changed inside ``assert_no_live_writes`` — a rebuild mutated the live database it was only supposed to reconstruct. |
| `diff_effects_against_rows` | `django_rakaia` | `(effects: 'Iterable[Effect]', *, reader: 'DjangoProjectionReader \| None' = None, preload: 'bool' = False, using: 'str \| None' = None, normalizers: 'Sequence[Normalizer] \| None' = None, kinds: 'tuple[type, ...]' = (<class 'rakaia.effects.Upsert'>, <class 'rakaia.effects.Update'>)) -> 'DiffReport'` | Diff each write effect's ``defaults`` against its live projection row. |
| `DiffReport` | `django_rakaia` | `(rows: 'list[RowDiff]') -> None` | Aggregate result of :func:`diff_effects_against_rows`. |
| `RowDiff` | `django_rakaia` | `(model_label: 'str', lookup: 'dict[str, Any]', missing: 'bool', field_diffs: 'list[FieldDiff]' = <factory>, only_in: 'str \| None' = None) -> None` | The verification outcome for one write effect's target row. |
| `FieldDiff` | `django_rakaia` | `(field: 'str', expected: 'Any', actual: 'Any') -> None` | One field whose stored value disagrees with the effect's ``defaults``. |
| `snapshots_equal` | `rakaia` | `(a: 'Any', b: 'Any') -> 'bool'` | Whether two decoded snapshots are equal. |
| `GREEN` | `django_rakaia` | — | — |
| `RED` | `django_rakaia` | — | — |
| `VACUOUS` | `django_rakaia` | — | — |
| `VacuousVerification` | `django_rakaia` | `(report: 'DiffReport') -> 'None'` | Raised by :meth:`DiffReport.raise_if_diff` when nothing was compared. |
| `VerificationError` | `django_rakaia` | `(report: 'DiffReport') -> 'None'` | Raised by :meth:`DiffReport.raise_if_diff` when a projection disagrees. |
| `PreloadMismatch` | `django_rakaia` | — | A :class:`PreloadedProjectionReader` was handed to :func:`diff_effects_against_rows` together with effects its bulk fetch does not cover. |

## Checking a stream against its table

| Name | Import from | Signature | What it does |
|---|---|---|---|
| `stream_coverage` | `django_rakaia` | `(queryset: 'QuerySet[Any]', stream_path: 'str', *, subject_key: 'str', row_key: 'str' = 'pk', changed_field: 'str \| None' = None) -> 'StreamCoverage'` | Report how completely the stream at ``stream_path`` covers ``queryset``. |
| `StreamCoverage` | `django_rakaia` | `(stream_path: 'str', rows: 'int', covered: 'int', missing: 'int', missing_sample: 'tuple[str, ...]', stale: 'int \| None', stale_sample: 'tuple[str, ...]', extra: 'int', extra_sample: 'tuple[str, ...]', skipped: 'int') -> None` | What `stream_coverage` found for one queryset and one stream. |

## Audit trails and provenance

| Name | Import from | Signature | What it does |
|---|---|---|---|
| `provenance` | `rakaia` | `(**fields: 'Any') -> 'Iterator[None]'` | Set ambient envelope metadata for appends within this block. |
| `get_provenance` | `rakaia` | `() -> 'dict[str, Any]'` | The current ambient provenance (a copy; empty dict if none is set). |
| `ProvenanceMiddleware` | `django_rakaia` | `(get_response: 'Callable[[Any], Any]') -> 'None'` | Stamp the acting user + request path onto envelope metadata per request. |
| `envelope_actor` | `rakaia` | `(msg: 'StreamMessage', event: 'dict[str, Any]', *, owner_key: 'str' = 'user_id') -> 'Any'` | The acting user: the envelope's ``metadata['user']`` (the editor), falling back to the payload's own owner FK (``event[owner_key]``) when there is no request-context actor (bulk import, management… |
| `label_marker` | `rakaia` | `(label: 'ChangeLabel \| str') -> 'str'` | Map an envelope label to the `/history` diff marker `+` / `~` / `-`. |
| `materialize_history` | `django_rakaia` | `(store: 'ReadableStore', path: 'str', model_label: 'str', *, subject_of: 'Callable[[dict[str, Any]], Any]', defaults_of: 'Callable[[StreamMessage, dict[str, Any]], dict[str, Any]]', subject_field: 'str' = 'subject', version_field: 'str' = 'version', version_of: 'Callable[[StreamMessage], Any] \| None' = None, executor: 'Executor \| None' = None) -> 'list[Effect]'` | Read `path` and materialise its `/history` audit rows into `model_label`. |
| `history_effects` | `rakaia` | `(messages: 'Sequence[StreamMessage]', model_label: 'str', *, subject_of: 'Callable[[dict[str, Any]], Any]', defaults_of: 'Callable[[StreamMessage, dict[str, Any]], dict[str, Any]]', subject_field: 'str' = 'subject', version_field: 'str' = 'version', version_of: 'Callable[[StreamMessage], Any] \| None' = None) -> 'list[Effect]'` | One idempotent audit-row upsert per event in `messages`. |
| `ENVELOPE_TS` | `rakaia` | — | — |

## Keeping child rows in step

| Name | Import from | Signature | What it does |
|---|---|---|---|
| `reconcile_children` | `rakaia` | `(model_label: 'str', parent_lookup: 'dict[str, Any]', child_key: 'str', items: 'Sequence[Any]', defaults_fn: 'Callable[[Any], dict[str, Any]]') -> 'list[Effect]'` | Return Effects that materialise `items` as child rows without orphans. |
| `reconcile_tree` | `rakaia` | `(model_label: 'str', scope_lookup: 'dict[str, Any]', node_key: 'str', nodes: 'Sequence[Any]', id_fn: 'Callable[[Any], Any]', defaults_fn: 'Callable[[Any], dict[str, Any]]') -> 'list[Effect]'` | Materialise an unbounded nested tree without orphans at any depth. |
| `reconcile_aggregate` | `rakaia` | `(model_label: 'str', scope_lookup: 'dict[str, Any]', group_key: 'str', groups: 'Mapping[Any, dict[str, Any]]', *, owns: 'Sequence[str] \| None' = None, retire_filter: 'dict[str, Any] \| None' = None, allow_full_clear: 'bool' = False) -> 'list[Effect]'` | Materialise one recomputed aggregate row per group, without stale rows. |
| `reconcile_by_key` | `rakaia` | `(model_label: 'str', scope: 'dict[str, Any]', key_fields: 'tuple[str, ...]', items: 'Sequence[Any]', key_fn: 'Callable[[Any], dict[str, Any]]', defaults_fn: 'Callable[[Any], dict[str, Any]]', *, retire_filter: 'dict[str, Any] \| None' = None, retire: "Literal['delete'] \| dict[str, Any]" = 'delete', transition_kind: 'str \| None' = None) -> 'list[Effect]'` | Reconcile a set of rows keyed by a *composite natural key*. |

## Consumer cursors

| Name | Import from | Signature | What it does |
|---|---|---|---|
| `CursorStore` | `rakaia` | `(*args, **kwargs)` | A `ReadableStore` that also exposes its current head offset — what a subscriber (`poll()`) needs to detect new messages and a rewound log. |
| `CursorOptions` | `rakaia` | `(interval_seconds: 'int' = 20, epoch: 'float' = 1728432000.0) -> None` | Configuration for cursor calculation. |
| `calculate_cursor` | `rakaia` | `(options: 'CursorOptions \| None' = None) -> 'str'` | Calculate the current cursor value based on time intervals. |
| `generate_response_cursor` | `rakaia` | `(client_cursor: 'str \| None', options: 'CursorOptions \| None' = None) -> 'str'` | Generate a cursor for a response, ensuring monotonic progression. |
| `commit_cursor` | `django_rakaia` | `(consumer_id: 'str', stream_path: 'str', offset: 'Offset', *, using: 'str \| None' = None, generation: 'str \| None' = None) -> 'None'` | Persist `offset` as the consumer's cursor for `stream_path`. |
| `load_cursor` | `django_rakaia` | `(consumer_id: 'str', stream_path: 'str', *, using: 'str \| None' = None) -> 'Offset \| None'` | The consumer's last committed offset for `stream_path`, or None. |

## Consuming, and what happened to an event

| Name | Import from | Signature | What it does |
|---|---|---|---|
| `Consumer` | `rakaia` | `(store: 'CursorStore', path: 'str', name: 'str', cursors: 'ConsumerCursorStore', outcomes: 'OutcomeStore', subject_of: 'Callable[[StreamMessage], str] \| None' = None, sequence_of: 'Callable[[StreamMessage], str] \| None' = None, transient: 'tuple[type[BaseException], ...] \| None' = None) -> None` | One consumer of one stream, with everywhere it keeps things attached. |
| `django_consumer` | `django_rakaia` | `(store: 'CursorStore', path: 'str', name: 'str', *, using: 'str \| None' = None, subject_of: 'Callable[[StreamMessage], str] \| None' = None, sequence_of: 'Callable[[StreamMessage], str] \| None' = None) -> 'DjangoConsumer'` | A consumer of `path`, named `name`, keeping both its cursor and its outcomes in the database. |
| `DjangoConsumer` | `django_rakaia` | `(store: 'CursorStore', path: 'str', name: 'str', cursors: 'ConsumerCursorStore', outcomes: 'OutcomeStore', subject_of: 'Callable[[StreamMessage], str] \| None' = None, sequence_of: 'Callable[[StreamMessage], str] \| None' = None, transient: 'tuple[type[BaseException], ...] \| None' = (<class 'django.db.utils.OperationalError'>, <class 'django.db.utils.InterfaceError'>)) -> None` | A `Consumer` that checks the caller has no transaction open and, with `DjangoConsumerCursorStore`, runs one worker at a time per ``(consumer, stream)``. |
| `ConsumerCursorStore` | `rakaia` | `(*args, **kwargs)` | Somewhere to keep a consumer's cursor between runs. |
| `KeepsGeneration` | `rakaia` | `(*args, **kwargs)` | An optional extra for a `ConsumerCursorStore`: the stream's stamp, kept beside the cursor and keyed the same way. |
| `InMemoryConsumerCursorStore` | `rakaia` | `() -> 'None'` | Cursors in a dict: the reference `ConsumerCursorStore`, for tests and demos. |
| `DjangoConsumerCursorStore` | `django_rakaia` | `(*, using: 'str \| None' = None) -> 'None'` | A `ConsumerCursorStore` over the ``ConsumerCursor`` table. |
| `CallerTransactionOpen` | `django_rakaia` | — | Raised when a run is started inside a transaction the caller opened. |
| `CursorMovedBackwards` | `django_rakaia` | — | Raised when a commit would put the cursor behind where it already is. |
| `consume` | `rakaia` | `(store: 'CursorStore', path: 'str', apply: 'Callable[[StreamMessage], Iterable[Outcome] \| None]', *, consumer: 'str', on_error: "OnErrorPolicy \| Literal['skip', 'halt']", cursor: 'Offset \| None' = None, commit: 'Callable[[Offset], None] \| None' = None, outcomes: 'OutcomeStore \| None' = None, subject_of: 'Callable[[StreamMessage], str] \| None' = None, sequence_of: 'Callable[[StreamMessage], str] \| None' = None, generation: 'str \| None' = None, commit_generation: 'Callable[[str], None] \| None' = None, transient: 'tuple[type[BaseException], ...] \| None' = None) -> 'Consumed'` | Poll `path`, apply each message, record any outcome, then commit. |
| `Consumed` | `rakaia` | `(status: 'PollStatus', applied: 'int', outcomes: 'tuple[Outcome, ...]', cursor: 'Offset \| None', halted: 'bool', transient: 'bool' = False) -> None` | What one pass of the consume loop did. |
| `OnErrorPolicy` | `rakaia` | `(*values)` | What the consume loop does with an event whose apply raised. |
| `Outcome` | `rakaia` | `(consumer: 'str', stream_path: 'str', subject: 'str', offset: 'str \| None', sequence_key: 'str', stage: 'Stage', status: 'OutcomeStatus', reasons: 'tuple[str, ...]' = (), params: 'dict[str, str]' = <factory>, attempt: 'int' = 1) -> None` | One event's failure to be applied cleanly, as a value. |
| `OutcomeStatus` | `rakaia` | `(*values)` | What happened, and therefore what recovery is wanted. |
| `Stage` | `rakaia` | `(*values)` | How far the event got before something went wrong. |
| `OutcomeStore` | `rakaia` | `(*args, **kwargs)` | Somewhere durable to keep outcomes. |
| `InMemoryOutcomeStore` | `rakaia` | `() -> 'None'` | An `OutcomeStore` held in a list. The reference implementation. |
| `JsonlOutcomeStore` | `rakaia` | `(root: 'str \| Path', *, fsync: 'bool' = True)` | Outcomes kept as JSONL, one file per `(consumer, stream_path)`. |
| `DjangoOutcomeStore` | `django_rakaia` | `(*, using: 'str \| None' = None) -> 'None'` | Outcomes kept as rows in ``rakaia_consumeroutcome``. |
| `encode_outcome` | `rakaia` | `(outcome: 'Outcome') -> 'str'` | The one translation from an outcome to the text a store keeps. |
| `decode_outcome` | `rakaia` | `(stored: 'str') -> 'Outcome \| None'` | The inverse of `encode_outcome`, or ``None`` if this version cannot build it. |

## Producer fencing

| Name | Import from | Signature | What it does |
|---|---|---|---|
| `ProducerState` | `rakaia` | `(epoch: 'int', last_seq: 'int', last_updated: 'float') -> None` | Producer state for idempotent writes. Tracks epoch and sequence number per producer ID for deduplication. |
| `ProducerAccepted` | `rakaia` | `(status: "Literal['accepted']" = 'accepted', is_new: 'bool' = False, producer_id: 'str' = '', proposed_state: 'ProducerState \| None' = None) -> None` | Producer validation: append accepted. |
| `ProducerDuplicate` | `rakaia` | `(status: "Literal['duplicate']" = 'duplicate', last_seq: 'int' = 0) -> None` | Producer validation: duplicate append (idempotent success). |
| `ProducerStaleEpoch` | `rakaia` | `(status: "Literal['stale_epoch']" = 'stale_epoch', current_epoch: 'int' = 0) -> None` | Producer validation: stale epoch (zombie fencing). |
| `ProducerSequenceGap` | `rakaia` | `(status: "Literal['sequence_gap']" = 'sequence_gap', expected_seq: 'int' = 0, received_seq: 'int' = 0) -> None` | Producer validation: sequence gap detected. |
| `ProducerInvalidEpochSeq` | `rakaia` | `(status: "Literal['invalid_epoch_seq']" = 'invalid_epoch_seq') -> None` | Producer validation: new epoch must start at seq=0. |
| `ProducerStreamClosed` | `rakaia` | `(status: "Literal['stream_closed']" = 'stream_closed') -> None` | Producer validation: stream is already closed. |
| `ProducerValidationResult` | `rakaia` | — | — |

## Django model integration

| Name | Import from | Signature | What it does |
|---|---|---|---|
| `stream_model` | `django_rakaia` | `(stream_paths: str \| collections.abc.Callable[[django.db.models.base.Model], str] \| list[str] \| collections.abc.Callable[[django.db.models.base.Model], list[str]], to_dataclass: collections.abc.Callable[[django.db.models.base.Model], typing.Any], on_delete: Optional[Literal['delete', 'update']] = 'delete', delete_to_dataclass: collections.abc.Callable[[django.db.models.base.Model], typing.Any] \| None = None) -> collections.abc.Callable[[type[django.db.models.base.Model]], type[django.db.models.base.Model]]` | Decorator to automatically stream Django model changes to stream events. |
| `AddEventDataIndex` | `django_rakaia` | `(key: 'str', *, concurrently: 'bool' = False) -> 'None'` | Index ``data -> key`` on rakaia's event table, from the project's migration. |
| `register_stream_event_admin` | `django_rakaia` | `(event_model_class: type[django_rakaia.models.StreamEvent]) -> None` | Register a concrete StreamEvent subclass with the admin. |
| `canonical_value` | `django_rakaia` | `(model: 'type', field_name: 'str', value: 'Any', normalizers: 'tuple[Normalizer, ...]' = (<function normalize_uuid>, <function normalize_decimal>, <function normalize_temporal>)) -> 'Any'` | Coerce ``value`` into the comparable form the column stores. |
| `DEFAULT_NORMALIZERS` | `django_rakaia` | — | — |
| `Normalizer` | `django_rakaia` | — | — |

## Constants

| Name | Import from | Signature | What it does |
|---|---|---|---|
| `__version__` | `rakaia` | — | — |
| `REASON_CODES` | `rakaia` | — | — |
| `UNHANDLED` | `rakaia` | — | — |
| `EXCEPTION_TYPE_KEY` | `rakaia` | — | — |
| `HANDLERS_META_STREAM` | `rakaia` | — | — |
| `REDUCERS_META_STREAM` | `rakaia` | — | — |
| `UPCASTERS_META_STREAM` | `rakaia` | — | — |
| `SCRATCH_PATH` | `django_rakaia` | — | — |

## Errors

| Name | Import from | Signature | What it does |
|---|---|---|---|
| `RakaiaError` | `rakaia` | — | Base for every failure rakaia raises from the apply path. |
| `StreamError` | `rakaia` | — | Base for store failures a protocol server maps to a status. |
| `StreamNotFound` | `rakaia` | — | The stream does not exist, or has expired. |
| `SequenceConflict` | `rakaia` | — | An append's `Stream-Seq` is not above the stream's last seq. |
| `ExpectedCountMismatch` | `rakaia` | `(expected: 'int', actual: 'int') -> 'None'` | An append's `expected_count` is not how many messages the stream holds. |
| `ContentTypeMismatch` | `rakaia` | — | An append's content type disagrees with the stream's. |
| `InvalidJson` | `rakaia` | — | A JSON-mode payload did not parse. |
| `InvalidOffset` | `rakaia` | — | An offset is syntactically valid but not one this store can read. |
| `OffsetGone` | `rakaia` | — | An offset from another copy of the stream, or past its end. |
| `ForeignOffset` | `rakaia` | — | An offset was used where its format does not belong — passed to a store that did not issue it, or compared against one from another store. |
| `EmptyJsonArray` | `rakaia` | — | A JSON-mode append carried an empty array. |
| `ExpiryNotAllowed` | `rakaia` | — | A create asked for a TTL or an expiry on a store whose streams are permanent. |
| `DeleteNotAllowed` | `rakaia` | — | A client asked to delete a stream on a store whose streams are permanent. |
| `SpareKeys` | `rakaia` | `(keys: 'list[dict[str, Any]]') -> None` | Spare rows from a delete or retire by composite natural key. |
| `StreamClosed` | `rakaia` | — | An append names a stream that has been closed, and the writer has no result to carry the refusal back in (a model save), so it raises. |
| `StreamConfigConflict` | `rakaia` | — | A create names an existing stream with a different configuration. |
| `HandlerDriftError` | `rakaia` | — | A handler/upcaster's source body differs from its registered hash. |
| `HandlerGapError` | `rakaia` | — | No registered version of a handler covers the requested sequence. |
| `HandlerOverlapError` | `rakaia` | — | Two versions of the same handler claim overlapping sequence ranges. |
| `EffectCollisionError` | `rakaia` | — | Two sibling effects target the same (model_label, lookup) row with overlapping keys in `defaults`, violating the disjoint-defaults invariant. |
| `DuplicateProducesError` | `rakaia` | — | Two effects in one batch declare the same `produces` id. The id would silently bind to the second producer's row, orphaning the first — always a bug, so it is rejected rather than resolved to the… |
| `UpcasterChainError` | `rakaia` | — | Cannot upcast: missing or ambiguous link in the upcaster chain. |
| `UpcasterConflictError` | `rakaia` | — | Two upcasters were registered for the same (event_match, from_version). |
| `MissingReaderError` | `rakaia` | — | A staged replay was asked to run with no projection reader. |
| `UndecodableEventError` | `rakaia` | — | An event's stored bytes are not decodable JSON. |
| `PayloadMismatchError` | `rakaia` | `(path: 'str', expected: 'str' = '') -> 'None'` | An event does not fit the dataclass it was to be read as. |
| `decode_payload` | `rakaia` | `(payload_type: 'type[T]', event: 'Mapping[str, Any]') -> 'T'` | Build a `payload_type` from an event's dict. |
| `encode_payload` | `rakaia` | `(payload: 'Any') -> 'dict[str, Any]'` | The event dict for a frozen dataclass; the inverse of `decode_payload`. |
| `MergeKeyError` | `rakaia` | — | A merge cannot order its events: the order key is missing from an event, or its values are not mutually comparable across them. |

---

## Appendix — coverage

240 exported names across 17 sections. 216 carry a docstring; 24 do not and show `—` above.

Undocumented: `AnyEffect`, `ChangeLabel`, `DEFAULT_NORMALIZERS`, `ENVELOPE_TS`, `EXCEPTION_TYPE_KEY`, `Effect`, `GREEN`, `HANDLERS_META_STREAM`, `HandlerResult`, `MAX_CORRELATION_ID_LENGTH`, `MAX_TAG_LENGTH`, `Normalizer`, `Offset`, `ProducerValidationResult`, `REASON_CODES`, `RED`, `REDUCERS_META_STREAM`, `RowAccessor`, `SCRATCH_PATH`, `UNHANDLED`, `UPCASTERS_META_STREAM`, `VACUOUS`, `__version__`, `app`.
