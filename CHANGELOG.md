# Changelog

All notable changes to Rakaia are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project follows
[Semantic Versioning](https://semver.org/).

New here? The [guided tour](docs/whats-new.md) walks these capabilities with a
runnable demo for each.

## [Unreleased]

## [0.17.1] - 2026-12-28

### Added

- **A store can say whether a create made the stream.** `get_or_create(path, ...)`
  returns the stream and whether this call made it, on the Django and file stores and
  through `StampedOffsetStore`. The contract is `ReportsCreated`, and it is optional for
  a store of your own; the server store contract suite checks it on a store that has it
  and skips those two tests on one that does not.

### Fixed

- **Of two clients creating one stream at once, only one is told it created it.** The
  protocol server answered `201 Created` to both on the Django and file stores, although
  the slower one's body was not stored; that one now gets `200 OK` (#456).
- **Creating a stream that has already expired no longer fails.** A `PUT` with a
  `Stream-Expires-At` in the past or a `Stream-TTL` of 0 raised inside the server, on
  every store. It now answers `201 Created`, and later reads answer 404 (#457).

## [0.17.0] - 2026-12-28

### Added

- **An append can say how many events it expects the stream to hold.**
  `AppendOptions(expected_count=n)` refuses the append with `ExpectedCountMismatch`,
  writing nothing, unless the stream holds exactly `n` messages when its lock is taken,
  so a writer that decided from a read cannot land after someone else wrote. Unlike
  `seq`, it sees every write, including model saves. All three stores honour it.
  **A store of your own** must now fill `StreamFacts.message_count` (always, or when
  `asks_for_count` says a batch needs it); until it does, an append stating a count
  raises `ValueError` there, and the server store contract suite fails nine tests.

- **A new event can wake a consumer.** `RAKAIA_WAKE_CONSUMERS` maps a stream path to
  functions of yours that run a consumer, and each append to that stream queues one
  Django task per function once it commits, so a consumer need not wait for the next
  scheduled run. Off unless set. Django has Tasks from 6.0; on 5.2 install the new
  `tasks` extra (`rakaia-streams[tasks]`). `manage.py check` reports a bad entry
  (`rakaia.E004`), a missing or unusable tasks framework (`rakaia.E005`) and a store
  that wakes nothing (`rakaia.W004`).
- **Replay events you already hold.** `replay_messages(messages, stream_path, executor,
  first_seq=...)` runs a list of messages through the handlers, numbering the first one
  `first_seq` so each gets the handler version a full replay would give it. `replay()` is
  now a read followed by it, and `fold_events` and `append_and_project` call it directly
  instead of wrapping their events in a throwaway store.
- **An append reports every message it stored.** `AppendResult.messages` lists them,
  oldest first: one, or one per element when a JSON stream splits an array. `message`
  is still the last of them. The store contract suite for the protocol server checks it.
- **A store can say where an offset falls in a stream.** `seq_of(path, offset)` gives
  how many events are at or before an offset, which is the position the next one
  gets, and at the stream's current offset its length. All three stores have it, named
  by the `ReportsSeq` contract; the Django store answers with one count, without
  loading the events. Writing and filling
  tables in one step (`append_and_project`) now numbers its events with it.
- **`DjangoStreamStore.using`** names the database alias the store writes to, so a
  caller can project in the same transaction as an append.
- **An event can be read as a frozen dataclass.** `decode_payload` builds one from an
  event's dict and `encode_payload` turns it back, using only the standard library. A
  value that does not fit raises `PayloadMismatchError`, which names the field and never
  the value; its reason code is `payload_mismatch`. See ADR 0011.
- **A handler can declare the class it is given.** Pass a frozen dataclass as
  `payload_type=` to `register_handler`, `register_simple` or `HandlerRegistry.register`
  and the handler receives an instance instead of a dict. With the two decorators, a type
  checker checks that the function takes that class. An event that does not fit fails like
  any other handler error. An edit to the class, or to a class or enum inside it, is
  reported as drift. Handlers that take a dict keep their fingerprints.
- **`append_event` and `fold_events` take a frozen dataclass** as well as a dict, and
  refuse a value that does not fit its field before anything is written. Only the fields
  of the class are stored, so include the one your handlers route on. For the other ways
  of writing an event, call `encode_payload` first.

### Changed

- **A position in a stream has its own type.** Offsets and cursors are typed `Offset`,
  so a type checker notices one swapped with a stream path or a consumer name. It is
  still plain text when the code runs.
- **A read answers with names.** `read` on rakaia's own stores, and `page_of`, return a
  `ReadPage` with `messages` and `up_to_date`. It still unpacks as a pair.
- **Fixed choices are enums.** `PollStatus`, `OnErrorPolicy`, `OnDriftPolicy` and
  `UpsertOutcome` are now `StrEnum`s, and `FindingKind`, the kind of an `OrderFinding`,
  is exported. Each member compares, prints and serialises as its plain text, and the
  text is still accepted for `on_error` and `on_drift`.
- **An outcome's `stage` and `status` are enums.** `Stage` and `OutcomeStatus` are
  `StrEnum`s. `Outcome` turns plain text into the matching member, and the stored text is
  unchanged, so outcomes already stored read back as before.
- **A type checker now catches a handler that returns the wrong thing.** `register_handler`,
  `register_simple` and `register_reducer` accept a function returning a `HandlerResult`:
  one effect, any iterable of them, or `None`. A decorated function, an upcaster
  included, also keeps its own type instead of becoming "any callable". Nothing changes
  at runtime.
- **More of the public interface has real types.** `create_app` and `get_asgi_app` return
  an ASGI application type, a store's `run_sync` returns what the call it was given
  returns, and `append_if_changed`, `fold_events` and `materialize_history` name the
  store and executor they take instead of accepting anything. Nothing changes at
  runtime; a type checker may now report a wrong argument it used to let through.

### Fixed

- **Two requests creating the same stream at the same moment no longer collide.** On
  Postgres the Django store's slower one used to raise `IntegrityError`, which also broke
  the transaction it was called in. It now gets the stream the other made, or
  `StreamConfigConflict` if it asked for a different configuration, and its
  `initial_data` is not written a second time.
- **A misspelt `on_error` or `on_drift` is refused.** `on_error="hault"` used to act as
  `"skip"`, passing over the failed event for good, and an unknown `on_drift` as
  `"warn"`. Both now raise `ValueError` before an event is applied. An executor reporting
  an unknown upsert outcome is refused too, instead of being counted as a write.
- **The admin sidebar says "Stream entries", not "Stream entrys".** Migration
  `0015_stream_entry_plural` records the new label; it changes no table, so
  `manage.py migrate` runs it as a no-op.
- **`create_app`'s usage note no longer says FastAPI's `mount` strips the prefix.**
  Starlette leaves the full path in `scope["path"]` and sets only `root_path`, so a
  stream mounted under `/streams` would be stored with that prefix in its id. The note
  now says to strip it yourself, as under Django.

## [0.16.0] - 2026-12-16

### Added

- **`RAKAIA_LONG_POLL_TIMEOUT` sets how long a caught-up long-poll waits.** Under Django
  the protocol app takes it from settings, like its other limits, when `get_asgi_app()` is
  called without `options`. As an environment variable it is read too, ahead of the older
  unprefixed `LONG_POLL_TIMEOUT`, so the name matches rakaia's other variables.
- **An event's envelope is one value.** `Envelope` holds the label, metadata, event
  time, tags and correlation id together, and `message.envelope` and `options.envelope`
  give it from a message read back or the options of an append. The separate fields
  stay where they were. See [The event envelope](docs/event-envelope.md).
- **The optional abilities of a store are named contracts.** `ReportsGeneration`,
  `AdoptsGeneration` and `ListsStreams` (and `KeepsGeneration` for a consumer's cursor
  store) describe `get_generation`, `adopt_generation`, `list_paths` and the cursor
  store's stamp methods, which rakaia used to look up by name. A store that has the
  methods qualifies without changing; a type checker can now see whether yours does.
  See [Write your own store](docs/write-your-own-store.md).

### Changed

- **A planned write (`PlannedWrite`) holds an `Envelope`** instead of the five envelope
  fields. Reading them by their old names still works; building one with those
  keywords now raises `TypeError`. See `UPGRADING.md`.
- **`LONG_POLL_TIMEOUT` is read when the server's options are built, not when the
  protocol server module loads.** Setting the variable after that used to be ignored
  without a word. The variable still works and still defaults to 3 seconds; a value that
  is not a number now stops the server starting with an error naming the variable.
- **An event that is not JSON raises the same error from every reader.** The latest-row
  and history builders used to raise a bare `json.JSONDecodeError` (or `UnicodeDecodeError`
  on bytes that are not UTF-8) that did not say which event it was; they now raise `UndecodableEventError` naming the event's offset, as
  replay already did with its stream and seq. It is still a `ValueError`. A merge's errors
  now say `seq=` where they said `offset=`, because the number is a count, not an offset.
- **A store's `append` and `append_many` say they take `AppendOptions`.** The store
  protocol, the file store, the Django store, the stamped-offset wrapper,
  `append_if_changed` and `append_and_project` typed their options as `Any`; they now
  say `AppendOptions | None`, as the in-memory store already did, and a type checker
  now flags options that are not one. Options built with `AppendOptions(...)` behave as
  before; an object that only looks like one and lacks some of its fields now raises
  `AttributeError`, where a missing field used to be read as unset. A store of your own
  still satisfies the protocol if its `append` takes `Any`.

## [0.15.0] - 2026-12-14

### Added

- **`django_rakaia.append_and_project` writes an event and its rows together.** It appends
  one event and runs the stream's handlers on it in the same transaction, so the next page
  shows the change, and a handler that fails takes the event back out. Handler versions are
  chosen as a full replay would choose them. See
  [Show a change on the next page](docs/project-as-you-append.md) and ADR 0009.
- **`django_rakaia.AddEventDataIndex` indexes a key inside event data.** Put
  `AddEventDataIndex("source")` in a migration of your own app and rakaia's event table
  gains an index on that key, so a query filtering on it stops reading every event.
  On a restore with 27,138 events in one stream, one such read went from 42 ms to 0.13 ms.
  Postgres only; it does nothing on SQLite. Reversing the migration drops it, and
  `concurrently=True` builds it without blocking writes. It analyses the event table
  after building, so the planner has statistics for the index from the start. See
  [Look up events by a key in their data](docs/django-integration.md#look-up-events-by-a-key-in-their-data).

### Changed

- **A large batch is faster when live subscribers are set up.** With the `channels`
  extra and a channel layer configured, the Django store started a new event loop
  for every event it announced, so most of a big `append_many` was spent there. A
  batch now goes out through one loop, with the same frames in the same order. With
  the in-memory channel layer on Postgres, 3,000 events went from 2.0 s to 0.5 s and
  8,850 from 5.7 s to 1.1 s; other channel layers were not measured.
- **The Django guide shows how to write many events at once.** A new section,
  *Writing many events at once*, explains why a seed, import or backfill should
  call `append_many` once per stream instead of `append` in a loop: on Postgres,
  3,000 appends in one transaction took 32 s one at a time and 0.4 s as a batch,
  with the same events recorded at the same offsets.

## [0.14.0] - 2026-12-12

### Changed

- **The admin can no longer add, change or delete events, streams or entries.** Only the
  outcomes page was read-only before, so any superuser could delete recorded events from
  the admin. Every page this library registers, including those `register_stream_event_admin`
  makes, now only shows rows. Removing events is still done through the store
  (`store.delete(path, force=True)`) or the `prune_orphan_events` command.
- **Django 5.2 is now the oldest supported release, up from 4.2.** Django stopped
  supporting 4.2 in April 2026, and nothing here was being tested below 6.0. CI now
  runs the Postgres suite on both Django 5.2, the current long-term release, and
  the newest one. See [UPGRADING](UPGRADING.md).
- **Building or reading back an outcome is about five times faster.** An `Outcome`
  read its own field declarations again every time one was built, and every outcome
  store, the admin and `prune_outcomes` build one for each record they read. It now
  reads them once: decoding a stored outcome drops from about 111 to about 21 µs, so
  reading 100,000 records spends about 2 s decoding instead of about 11 s.
- **Appending without the `channels` extra no longer retries a failed import each
  time.** The Django store tried to load its live-broadcast module on every append,
  and Python does not remember an import that failed, so a project without
  `channels` paid for that failure on every write. It now tries once per process,
  so installing the extra later, or recovering from a one-off failed import, needs
  a restart before appends broadcast.
- **Tested against Django 6.1.** The suite and the Postgres run now use Django
  6.1.4, up from 6.0.3, along with the latest release of every other dependency.
  Nothing changes for a project on 6.0.

## [0.13.1] - 2026-11-30

### Added

- **Every rule a store author needs is exported.** A stream's lifecycle rules — when
  a create makes a new stream or repeats one (`decide_create`, `StreamConfig`), when it
  closes (`decide_close`, `CloseVerdict`), when it has expired (`is_expired`,
  `check_expiry_allowed`, `reported_expiry`), when it may be deleted (`check_delete`,
  `check_protocol_delete`) — and when saved producer state lapses
  (`is_producer_state_expired`) are now public, the same rules the three built-in
  stores use. So are `outcome_order` for an outcome store of your own, and `own_stamp`,
  `clean_tags`, `MAX_TAG_LENGTH` and `MAX_CORRELATION_ID_LENGTH` for a store that
  writes one event to several streams or sizes database columns (#404, #372).

### Changed

- **A Django project with an access check can no longer start a server that skips
  it.** When `RAKAIA_AUTHORIZE` is set, building the streams server with plain
  `rakaia.create_app`, or with `get_asgi_app` given its own `options` and no
  `authorize`, now raises `RuntimeError` at startup naming the fix. Before, such a
  server answered every request unchecked, so a deny-all check still let writes
  through. A server that should allow everything says so with
  `ServerOptions(authorize=lambda scope, action: None)` (see `UPGRADING.md`) (#401).
- **A waiting live connection costs one database read less on each look when offsets
  are stamped.** With `StampedOffsetStore` over the Django store, each look read the
  stream's row twice, once more for its generation; the generation now comes from
  the first read (#400).

### Documentation

- **A whole store the protocol server can run on, built only from public names.**
  The store guide's appendix now has one that passes `ServerStoreContract` and
  `StoreContract` as printed, and a test runs it on every build, so the exported
  rules are shown to be enough (#372).

## [0.13.0] - 2026-11-30

### Added

- **Waiting readers on Postgres wake when a stream changes instead of polling.** With
  `RAKAIA_NOTIFY_READERS = True`, every append, close or delete sends a Postgres
  notification when it commits, and each process serving long-poll or SSE keeps one
  listening connection and wakes only the readers waiting on that stream. A waiting
  device used to cost about eighty queries a second; now it reads once when its wait
  ends, unless something changes first. Set it in every process that writes, not
  only the one that serves. Off by default and ignored on other databases, which keep
  polling. With psycopg 3 it needs 3.2 or later (#290).
- **Send a stream's events in another shape.** `ServerOptions(reshape_events={path: fn})`
  runs each stored event of a JSON stream through `fn` on the way out, for catch-up,
  long-poll and SSE alike, so a stream can store what happened and still hand readers
  the messages they expect. Returning `None` sends nothing for that event, and the
  reader still moves past it. Streams not named are sent as stored, and reshaped reads
  are sent uncached. From Django, `get_asgi_app(reshape_events=...)` applies it on top
  of the project's `RAKAIA_*` settings.
- **Offsets that answer 410 after a rebuild or a restore.** Wrapping a store in
  `StampedOffsetStore(store, stamp=...)` puts the stream's generation and a stamp the app
  supplies in front of every offset the protocol server hands out. An offset from before
  the stream was created again, or from before the app rotated its stamp on a restore, is
  answered `410 Gone`, which tells a client to read again from the start, where it would
  otherwise have skipped or repeated changes. A new failure, `OffsetGone`, carries it.
- **Readers woken by the same change share one read.** When an append wakes the
  long-poll and SSE readers waiting at the end of a stream, those at the same offset now
  read it once between them instead of once each. A thousand SSE connections waiting on
  a stream cost one read per append, not a thousand; a long-poll still looks the stream
  up once per device as it answers. Works on any store that signals new messages: the
  in-memory store, and the Django store with `RAKAIA_NOTIFY_READERS`.

### Fixed

- **A live (SSE) reader no longer misses the message that closed a stream.** If an
  append that also closed the stream landed while a live connection was reading,
  the connection could report the stream closed at the message before it and
  never send the last one. Long-poll and SSE now wait for changes the same way,
  which also means a long-poll woken by a burst of appends answers one page
  (`read_page_size`) instead of all of them, an SSE connection on a store that
  polls reads each message once rather than twice, and an idle SSE keep-alive
  looks the stream up without reading its messages, so it no longer extends
  the stream's TTL (see `UPGRADING.md`) (#395).

### Documentation

- **Appends to several streams can share one transaction.** A change that must put
  different events on different streams can wrap ordinary appends in one
  `transaction.atomic()`, and they land or roll back together, subscribers included.
  The transaction has to be on the store's own database: a bare `atomic()` does not
  hold a store built with `using=`. Documented in *Add streams to a Django model* and
  pinned by tests (#387); the behaviour itself is unchanged.

## [0.12.0] - 2026-11-16

### Added

- **Check the order of a pipeline's steps.** `check_order(steps)` takes a project's own
  steps, in the order it runs them, each a `PipelineStep` naming the tables or columns it
  reads and writes and the earlier steps it may overwrite. It returns an `OrderReport`
  of `OrderFinding`s: a read a later step still changes (`stale_read`), an overwrite the
  step does not name (`unnamed_overwrite`), rows of one table created or removed by
  more than one function named with `by=` (`shared_writer`), and reads no step fills
  (`outside_input`). A step that declares nothing is `undeclared`, and `report.ok` is
  true only with no stale read, no unnamed overwrite and no undeclared step.
  `PipelineStep.from_registry` builds a step from a registry's declared handler tables,
  one stage at a time with `stage=`; a handler without declarations, or any reducer,
  makes it undeclared. The order is checked, never worked out (#374).
- **Explainers: one form, step by step.** A new section of the documentation
  follows one village's month of forms through a six-step pipeline in plain
  words. It covers how a save and a rebuild share one list of steps, and why the
  email step is the one a rebuild leaves out. Each page names a command that
  shows its step. Behind it is a new example, `examples/partisipa_pipeline`
  (`just pipeline-demo`), the first to use `register_reducer` and
  `rebuild_and_verify` as they are documented.
- **A handler can say which tables it reads and writes.** `register`, `register_handler`
  and `register_simple` take `reads=` and `writes=`: each name is a table
  (`"app.Model"`, covering its rows and every column) or one column
  (`"app.Model.field"`, enough for an `Update` that sets only that column). During
  replay, an effect or a reader call outside them warns with `UndeclaredTableWarning`,
  at most once per handler and name in a replay (Python's default warning filter
  also hides a repeat in a later replay in the same process). Reads are seen only
  through the reader, so `reads=` on a stage-0 handler, which gets none, checks
  nothing. Reducers cannot declare tables yet and are not checked. Leaving them out
  checks nothing, as before. They are not
  part of the handler's identity, so a store-backed registry records nothing new when
  you add them; registering the same handler twice with different tables raises
  `ValueError`. Replay checks what a handler emits, not what an executor finally
  writes, and cannot see writes made outside effects or reads made outside the
  reader.

## [0.11.0] - 2026-11-12

### Added

- **`SqliteExecutor` and `SqliteProjectionReader`: replay into a SQLite database
  without Django.** Built on the standard library's `sqlite3` alone, they write
  replayed rows to a file or an in-memory database and read them back. A model label
  is a table created on first use, holding an integer `pk` and the row as JSON, so
  there is nothing to migrate and values must be JSON-serialisable; a batch lands
  whole or not at all. When your connection has no transaction open, each `apply`
  commits at the end of its batch; when you have one open, it stays open and
  nothing is committed. A `pk` in an upsert's lookup is used as the row's `pk`, a
  `pk` in `defaults` or a retire's `patch` raises `ValueError`, and `close()` closes
  only a connection the executor opened itself. Both are held to the same executor and reader contract suites
  as `InMemoryProjections`, and the new `sqlite_replay` example runs them.
- **A store can be asked for the events carrying given tags.** `read_tagged(path,
  *tags, newest_first=False, limit=None)` returns the messages that carry every one
  of the tags, the same messages `read` returns, without extending the stream's TTL
  window. `DjangoStreamStore` matches in the database and applies `limit` there; the
  in-memory and file stores filter the stream in Python. `StreamStore`, `JsonlStreamStore`
  and `DjangoStreamStore` all have it; the new `TaggedReads` protocol describes it
  and `rakaia.testing.tagged_reads_contract` holds a store of your own to it. A
  store that lacks it is unaffected, since it is not part of `StreamServerStore`.
- **`RAKAIA_STORE` can name a store of your own.** A value with a dot in it is the
  import path of a class or function that is called with no arguments and returns a
  store; the three short names work as before. A path that does not import, or a
  result that is not a `StreamServerStore`, raises `ImproperlyConfigured` rather
  than falling back, and `manage.py check` reports an unimportable path as
  `rakaia.E003`. `get_store()` now returns `StreamServerStore` instead of `Any`.
- **A store or executor written outside this repository can be built from the
  supported surface.** `plan_appends`, `plan_initial_write`, `StreamFacts`,
  `AppendPlan`, `AppendVerdict` and `PlannedWrite` (the rules for whether an append
  is allowed and what it writes), `page_of` and `check_page_size` (paging a read),
  and `apply_effects`, `UpsertOutcome`, `RowAccessor`, `ApplyReport` and
  `OnDriftPolicy` (applying a batch of effects) are exported from `rakaia`. They are
  the same functions the built-in stores and executors call.
- **`rakaia.testing`: the contract suites ship in the wheel.** `store_contract`,
  `server_store_contract`, `executor_contract`, `outcome_store_contract` and
  `projection_reader_contract` moved from `tests/` into the package, so a store,
  executor, outcome store or reader of your own is held to the same checks as the
  built-in ones. The package and the five module paths are Tier 1. Importing a suite
  needs pytest (all but `outcome_store_contract`) and says so if it is missing;
  `import rakaia` still needs nothing.
- **A new page, [Write your own store](docs/write-your-own-store.md),** with a
  working store and how to run the contract against it.

### Changed

- **The store protocols say what they return.** `WritableStore.append` returns
  `AppendResult`, `append_many` returns `list[AppendResult]` and
  `StreamServerStore.close_stream` returns `CloseResult | None`; they were `Any`.
  Every store in the package already did. Nothing changes at runtime; see
  `UPGRADING.md` if you implement these protocols.

### Fixed

- **A consumer that had run before was refused after a migration that said its
  position was valid.** `migrate_stream` reported `cursors_valid: True`, but the
  copy was given a new stream stamp, and a consumer stops with `replaced` when the
  stamp it saved no longer matches (#350). A copy that kept every offset and the
  head now keeps the source's stamp, so such a consumer resumes where it left off.
  A copy that renumbered keeps its own, and consumers still stop. Each store gains
  `adopt_generation(path, generation)` for this; a custom target without it leaves
  a note in `Migration.notes`.

## [0.10.0] - 2026-10-30

### Added

- **Access control on the protocol server.** `ServerOptions.authorize` is a hook,
  called with the ASGI scope and the action (`create`, `append`, `read`, `delete`),
  that allows a request or answers `401`/`403`; `ServerOptions.allowed_origins`
  narrows CORS from `*`. Under Django they are `RAKAIA_AUTHORIZE` and
  `RAKAIA_ALLOWED_ORIGINS`. Both default to open, so set them in production.
- **A request body limit.** A create or append over `ServerOptions.max_body_bytes`
  (`RAKAIA_MAX_BODY_BYTES`, 8 MiB) is refused with `413` without reading the rest.
- **`ServerOptions.sse_max_seconds`** (`RAKAIA_SSE_MAX_SECONDS`, 60) closes every
  live SSE connection on a timer, as the protocol asks, so clients reconnect.

- **`RAKAIA_STRICT_HANDLER_FINGERPRINTS`** (default `False`; also an environment
  variable for core, which Django's setting overrides only when the project defines
  it) turns the new impure-handler warning into an
  `ImpureHandlerError` at registration. A later release will make it the default.

### Changed

- **Python 3.13 or newer is now required.** partisipa-import, the main
  consumer, is moving to 3.13. On anything older, pip will not install this
  release; it picks `0.9.x` instead.
- **A dry run runs the checks a real write runs.** `CollectingExecutor` raises
  `EffectCollisionError`, `UnresolvedRefError` or `ValueError` for a batch the real
  write would reject, and returns a report with the upsert and retire-flip counts a
  write onto empty tables would give, so `manage.py replay --dry-run` prints a
  larger `external=`. `tests/executor_contract.py` holds it to the checking half of
  the executor contract. See `UPGRADING.md`.
- **`InMemoryProjections` matches the database more closely.** An upsert whose lookup
  matches several rows raises `MultipleRowsMatched` (reason code `multiple_rows_matched`) instead of updating the first,
  and flipped rows come back in key order (`1, 2, 10`, not `1, 10, 2`). Unwritten
  columns, type coercion and NOT NULL remain differences and are listed in
  `docs/dry-run-and-executors.md`.

### Fixed

- **The file store records its `segment_size` and refuses to be opened with
  another.** Changing it used to put new events into full segments, so reads came
  back out of order and a resume skipped events. `SegmentSizeMismatch` is new and
  exported. See `UPGRADING.md`.
- **Deleting or creating a stream in the file store now takes the stream's lock.**
  A delete during an append used to fail the writer with a bare `FileNotFoundError`,
  and two creates could each decide the stream was absent and reset its head. The
  retired high mark is now written with the same atomic replace as the rest of the
  store.
- **The file store's documentation no longer promises that a batch is all or
  nothing across a crash.** Each segment write is atomic; a batch that crosses a
  segment boundary is two writes, and recovery keeps the first.
- **Two workers on one consumer now take turns.** `django_consumer` runs each pass
  in one transaction that locks the consumer's cursor row, so a second worker waits
  and then reads the position the first saved, instead of applying the same events
  twice; the pass is one transaction over the whole backlog, so a crash loses that
  pass's progress. `commit_cursor` also refuses to move a position backwards, raising the new
  `CursorMovedBackwards`. See `UPGRADING.md`.
- **A consumer whose stream went backwards no longer re-applies it.** When the
  log is rebuilt shorter than a consumer's cursor, `consume` used to apply the
  re-read before the caller could reset what it had built. It now applies nothing,
  leaves the cursor alone, and returns status `rewound` with the new
  `Consumed.needs_rebuild` set. See `UPGRADING.md`.
- **`prune_outcomes` no longer turns a skipped event into a success.** A consumer
  writes nothing when an event works, so deleting the only failure record of an old
  event made it read as one that succeeded. The command now keeps the latest record
  for each consumer, stream and subject however old, and deletes only older attempts
  and records this version cannot read. See `UPGRADING.md`.
- **A consumer notices that its stream was deleted and recreated, or expired.**
  Offsets keep rising across a recreate, so the unread events were skipped without
  a word. Each stream now carries a stamp that changes when it is recreated
  (`get_generation` on the stores, a `generation` column on `Stream` and
  `ConsumerCursor`, migration `0014`); the consumer saves it beside its cursor and,
  on a mismatch, stops exactly as for a rewind, with status `replaced`. A cursor
  saved before the upgrade adopts the stream's current stamp. See `UPGRADING.md`.
- **Saving a cursor with `commit_cursor` can now carry the stream's stamp.** Pass
  `generation=poll.generation` (a new field on `Poll`) so `poll_consumer` reports
  `replaced` after a delete and recreate; without it the cursor has no stamp and
  adopts the stream's current one, as before. A file-backed stream written before
  stamps existed is now given one the first time it is asked for, so its first
  recreate after the upgrade is noticed too.
- **A dropped connection or a deadlock is no longer recorded as a failed event.**
  Under `on_error="skip"` it was skipped for good. `consume` now stops the pass
  with `Consumed.transient` set, writes no outcome and leaves the cursor below the
  event, so the next run retries it. `django_consumer` and `DjangoConsumer` treat
  `OperationalError` and `InterfaceError` as temporary; core `rakaia` takes
  `transient=` and treats nothing as temporary until told. See `UPGRADING.md`.
- **`rebuild_and_verify` now compares the rebuilt table with the live table in both
  directions.** A live row the log never produced, a row the log deleted that is still
  live, and a row a later event overwrote used to pass or fail by accident; each now
  fails, and the report names the model, key and which side holds the row. Two live
  rows behind one key are counted as two, not collapsed into one.
- **Saving a `@stream_model` model now follows the same rules as every other
  append.** The event used to be written straight to the database, so it landed in
  a closed stream and ignored `RAKAIA_STORE`. A closed stream now refuses it with
  the new `StreamClosed`, and the event goes to the store you configured. A save
  to several streams where one is closed now writes to none of them on the
  in-memory and file stores too, as it already did on the database one (unless a
  stream is closed between the check and the writes). See
  `UPGRADING.md`.
- **A handler's drift fingerprint now covers the helpers it calls and the
  constants it reads**, not only its own text, so changing `_helper()` or a
  module-level threshold shows up as drift. A handler that reaches something that
  cannot be fingerprinted (a mutable global, a module, a class that is not a
  dataclass, an `import` or `eval` in the body) warns at registration naming it.
  Fingerprints now start `v2:`; one stored by an older release reads as "re-record
  quietly", not drift. See `UPGRADING.md`.
- **A file-backed stream no longer reuses an offset after a crash.** If the
  process died just after writing an event and before saving the stream's
  bookkeeping, the next start handed the same offset to a new event. The store
  now takes the head from the log itself whenever it is ahead of the saved copy,
  at the cost of reading one line from the end of the last segment on each open.

- **An edited frozen handler is now drift after a restart, not only inside the
  process that edited it.** The hash a handler was first registered with is read
  back from the registration log and compared with the live function, so replay
  reports it under `on_drift` and `--strict-drift` as it would have in one
  process. See `UPGRADING.md`.
- **`fold_events` now requires `start_seq`, the position of its first event in
  the real stream**, so a live fold picks the same handler version a rebuild does
  once the stream is past a version boundary. It used to number every batch from
  0. See `UPGRADING.md`.
- **Live SSE connections ended only when the stream did.** The handler never
  noticed a client leaving, so it kept querying the store for a closed socket and
  a server asked to stop would not. It now stops with the client.
- **The dashboard's live event feed needed no login.** It now redirects an
  anonymous visitor to the login page like the other dashboard views.

## [0.9.0] - 2026-10-14

### Added

- **Permanent streams on every store.** `StreamStore` and `JsonlStreamStore` take
  `permanent=True`, and under Django `RAKAIA_PERMANENT_STREAMS` reaches whichever
  store `get_store()` builds rather than only the database one. All three accept
  `delete(path, force=True)`.

### Changed

- **The three stores now share one set of rules for expiry, re-creating, closing
  and deleting a stream**, and four small differences are settled: the database
  store's plain close now takes the stream lock like every other write, it only
  moves the activity clock on a stream with a TTL, and closing an already-closed
  stream counts as activity there too; and a read refused for its page size no
  longer extends a stream's lifetime on the in-memory and file stores. See
  `UPGRADING.md`.
- **Both executors now apply a batch through one shared loop.** Nothing about the
  rows they write changes. One edge moves on `InMemoryProjections`: a run of
  consecutive updates in which one names a `Ref` that cannot be resolved now
  applies none of them before raising, as `DjangoExecutor` already did, where it
  used to apply the ones ahead of the bad one.
- **The three stores now work out what an append writes in one shared place.**
  Stamping, provenance, tags, the correlation id, the JSON array split and what
  the append changes about the stream were each written separately in the
  in-memory, file and database stores, and had started to differ. Three
  differences are settled, each toward what most stores already did:
  `DjangoStreamStore` now stamps an append that sets no `event_ts` instead of
  storing `null`; a bad tag or correlation id is only refused on an append that
  will be written, so a closed stream answers "closed" on every store; and a
  stream's initial `PUT` body no longer records the ambient `provenance()` or
  correlation id on the database store. One change is new on every store:
  unstamped items in one batch now share one stamp, where the in-memory and file
  stores gave each its own. The database store also writes every event through
  one batch writer, so a single append and `@stream_model` publish their entries the same
  way a batch does — and, like a batch, no longer fire `post_save` on the event
  and entry rows. See `UPGRADING.md`.

- **The protocol server now does its own waiting and response framing, and a
  store only answers plain questions.** `StreamServerStore` loses
  `append_with_producer`, `close_stream_with_producer`, `wait_for_messages` and
  `format_response`. A fenced append is `append` with the producer options, a
  fenced close is `close_stream` with `producer_id`, `producer_epoch` and
  `producer_seq`, and the server long-polls through the new `peek`, which reads
  without extending a stream's TTL. `check_protocol_delete` is now part of the
  protocol rather than looked up by name. `run_sync` is the only async method
  left. Anyone who implements their own store has changes to make; see
  `UPGRADING.md`. Nothing a client relies on changes over HTTP. Code that calls
  the stores rakaia ships directly needs no change unless it called one of those
  four methods, which are gone from them too: the two fenced writes have a
  direct replacement, and the wait and the response formatting have none.

## [0.8.1] - 2026-10-14

### Fixed

- **A producer's write to a file-backed stream no longer stalls the server.**
  Fenced appends and fenced closes on `JsonlStreamStore` took the file lock on
  the server's event loop, so while another process held the file every open
  connection waited. They now run in a thread like the store's other calls.
- **A fenced close on `DjangoStreamStore` now reports the producer as
  accepted**, as the other two stores already did. The server treated the
  missing result as accepted, so nothing changed over HTTP; code calling the
  store directly got `None` instead of `ProducerAccepted`.
- **`deny_database_access` now also guards `DjangoStreamStore`'s fenced writes
  and long-poll.** They moved their database work to a thread without carrying
  the guard, the same gap #147 closed for `run_sync`, so a hermetic check could
  pass while they wrote.
- **Deleting a stream, or running `prune_orphan_events`, no longer costs a query
  per event for an app that extends `StreamEvent`.** Django fetched each
  subclass row's parent one at a time, payload included; the subclass rows are
  now deleted in bulk first, so the cost is per batch again.

## [0.8.0] - 2026-10-06

### Changed

- **The replay engine module is renamed from `rakaia.replay` to
  `rakaia.replaying`.** `from rakaia import replay` is unchanged. Code that
  imported from the module path now fails at import, and `UPGRADING.md` says
  what to change. The old name matched the function inside it, so `rakaia.replay`
  could be either one depending on import order. Patching anything inside the
  module through its dotted name silently did nothing. Drift warnings still go
  to the `rakaia.replay` logger.
- **The public API page now promises what the releases actually did.** It said a
  stable name would not change meaning "without a major version bump"; four of
  the six minors since it was written changed one, each with an upgrade note. The
  promise is now the narrower one the history supports: a Tier 1 name does not
  change on a patch, may change on a minor, and every change arrives with an
  `UPGRADING.md` entry. Nothing about the releases changes — the page was
  describing them wrongly.
- **The advice to "pin harder" for Tier 2 is gone, because it did nothing.**
  Over every version rakaia has published, `==0.2.*` admits exactly the releases
  `>=0.2,<0.3` does, so the tighter-looking spelling bought nothing. What actually
  differs between the tiers is notice, not timing, and the page now says so,
  tells you how to find out which tier you are on, and points at an exact pin as
  the only thing that is genuinely stricter.
- **The server-store protocol now says its page size is not optional to
  implement.** `StreamServerStore.read` declares `limit` with a default, which
  reads as though a store may leave it out; the protocol server passes it on
  every catch-up read, even with paging off, so a store without it fails with a
  `TypeError`. The signature is unchanged — the default is what lets replay and
  the other framework callers read the same store without one — and the
  docstring now says both. Nothing changes for a store that already works.

- **Permanent streams now refuse a delete from Python too, unless you say
  `force=True` — closing a hole in the 0.7.0 guard.** If you set
  `RAKAIA_PERMANENT_STREAMS` in 0.7.0 you were exposed to this; if you did not,
  nothing here affects you. The switch refused a client's protocol DELETE and
  stopped expiry reaping, but carried out `DjangoStreamStore.delete()` called
  from Python, on the reading that a Python call was already an operator's
  decision. A management command run by hand against a production restore is a
  Python call too, and a backfill's `--reset` flag is one word away from a normal
  run — so the switch covered the two ways a stream goes that nobody worried
  about and left open the one they did, while reading like protection against
  exactly it. The decision is still the operator's; it now has to be expressed.
  `delete(path, force=True)` behaves exactly as 0.7.0 did, and is accepted while
  the switch is off, where it does nothing — so a caller can pass it
  unconditionally rather than branch on a setting.

### Added

- **An example that drives formkit-ninja's real decomposition rather than a
  model of it.** `examples/formkit_emission` imports
  `formkit_ninja.form_submission.emit` and `wire` and appends what they produce
  to a rakaia log, so the seam between the two libraries finally has a test on
  this side of it — until now it was exercised only inside a consumer's private
  code, and neither library went red when the other changed its mind. It checks
  the property a log cannot recover from getting wrong: an absent key and a key
  set to `None` are different events, and both survive the store unchanged. It
  also pins the trap, which is that `.get()` answers `None` to both, so a
  consumer has to read with `in`. `just formkit-emission-demo`.

- **Events can carry tags and a correlation id, and be found by them.** An append
  takes `AppendOptions(tags=..., correlation_id=...)`, and every store reads both
  back on `StreamMessage`. The correlation id can also come from
  `provenance(correlation=...)`. On Django they are stored in a new table and
  column (one migration), found with `StreamEvent.objects.tagged()` and
  `.correlated()`, listed by a new `api/events/` endpoint, and filterable in the
  admin and on `api/streams/<id>/`. A bad tag or id raises `ValueError` before
  anything is written.
- **An append on the Django store says which event it wrote.**
  `AppendResult.event_id` is the new `StreamEvent` row's id. `append_event` returns
  the `AppendResult` instead of `None`, and takes `metadata`, `tags` and
  `correlation_id`.
- **A notebook that teaches rakaia from scratch.** `notebooks/how_rakaia_works.py`
  walks through fourteen ideas, from what a stream is to the protocol server and
  the Django integration. Each section has an example you can change and a short
  quiz. It runs the library from your checkout, in memory, with nothing else set
  up: `marimo edit --sandbox notebooks/how_rakaia_works.py`.

### Fixed

- **Type checkers can see the public names again.** Both packages built their
  list of public names at runtime, which works for Python but is invisible to a
  type checker, since it reads the file without running it. Under `mypy --strict`,
  or pyright before 1.1.410, every `from rakaia import ...` was reported as a
  private import, and every `django_rakaia` name came through as `Any`, so code
  using them was not really checked. The list is now written out, `django_rakaia`
  declares the types of its names, and the build fails if either goes back.
  Nothing changes at runtime.

## [0.7.0] - 2026-09-22

### Added

- **A check that a stream still covers the table it is written from.**
  `manage.py check_stream_coverage` compares each table listed in the new
  `RAKAIA_COVERAGE_CHECKS` setting with its stream, and reports rows no event
  names, rows changed since their newest event, and events whose row is gone. It
  exits non-zero on a missing or stale row, so a nightly timer can alert on it;
  events for deleted rows are reported and do not fail it. The change time can
  be a column or any annotation, such as the newest entry in a history table.
  `stream_coverage()` runs the same check from Python and returns a
  `StreamCoverage` report. Durable store only; three queries whatever the size
  of the table. See [the guide](docs/check-stream-coverage.md). (#285)
- **A worked example of the coverage check (`examples/stream_coverage`).** A
  small Django project that opens a gap between a table and its stream on
  purpose — rows loaded with `bulk_create` and rows changed with `update()`,
  neither of which writes an event — shows `check_stream_coverage` failing on
  both and naming the rows, and passing again once they are saved through the
  producer. It runs as part of `just demos`.
- **`RAKAIA_PERMANENT_STREAMS` makes every durable stream permanent.** Off by
  default. With it on, the durable store refuses a create that asks for a TTL or
  an expiry (`ExpiryNotAllowed`, a protocol `400`), the protocol server refuses
  `DELETE` (`DeleteNotAllowed`, a `405`), and a stream whose expiry has already
  passed is served instead of removed. `DjangoStreamStore.delete()` called from
  Python still works. The in-memory and file stores ignore the setting. (#291)
- **`manage.py prune_orphan_events`** deletes events no stream refers to, with
  `--dry-run`, `--batch-size` and `--database`. (#291)

### Changed

- **Deleting a durable stream deletes the events only it referred to.**
  `DjangoStreamStore.delete()`, and the removal of an expired stream, now take
  those events in the same transaction; an event that also appears in another
  stream is kept. Before, the payloads stayed in the table with nothing pointing
  at them. See `UPGRADING.md`. (#291)

## [0.6.1] - 2026-09-22

### Fixed

- **A model save and a protocol append on the same stream no longer deadlock
  each other.** A `@stream_model` save now locks its streams before reserving
  their offsets, the same order a protocol append uses, so on Postgres the
  second writer waits for the first instead of one being aborted. (#298)

## [0.6.0] - 2026-09-21

### Changed

- **The protocol server answers a catch-up read a page at a time.** At most
  `ServerOptions.read_page_size` messages per response, a thousand by default,
  set in Django with `RAKAIA_READ_PAGE_SIZE`; `None` turns it off. A page that
  stops short omits `Stream-Up-To-Date` and points `Stream-Next-Offset` at its
  last message, which the protocol allows, so conforming clients read on without
  change. On the durable store the page is a SQL `LIMIT`, so a first sync of a
  large stream no longer loads all of it. Every store's `read` takes a `limit`
  for this; code that reads a store directly still gets the whole stream by
  default. A read of a stream with no TTL writes nothing; one with a TTL still
  extends it, as the conformance suite requires. (#289)

### Fixed

- **Two saves fanning into the same streams in opposite orders no longer
  deadlock each other.** The stream locks are now taken in path order instead of
  the order the streams were listed, so the second save queues behind the first
  rather than one being aborted by Postgres. The entries still come
  back in the caller's order. (#293)
- **The time rakaia stamps on an event now agrees with its position.** The
  stamp is taken after the event's position is locked in, and is never earlier
  than the stream's previous stamp, so a clock stepping backwards repeats the
  last time instead of dating a later event before an earlier one. Replays that
  interleave streams by event time see each stream in the order it was written.
  A time the producer supplies is still stored exactly as sent. On the durable
  store this adds a column to the offset watermark: run
  `manage.py migrate django_rakaia` (migration `0012`). (#284)

## [0.5.0] - 2026-09-10

### Added

- **A consumer can say how the records written for it are named.**
  `django_consumer()` now takes `subject_of` and `sequence_of` and passes them to
  the loop, which has always accepted them. Without this the records a consumer
  writes itself name a row while the records the loop writes for a failed apply
  name the event's position in the log — two kinds of thing in one column, on the
  screen where comparing them is the whole point. The worked example passes both
  and asserts that every record it produces names a row. (#272)
- **The change label and the event metadata now have named types.**
  `ChangeLabel` lists the four labels rakaia acts on (`insert`, `create`,
  `update`, `delete`), and `EnvelopeMetadata` lists the metadata keys it reads or
  writes (`user`, `url`, `causation`). The `label` and `metadata` fields on
  `AppendOptions` and `StreamMessage` are annotated with them, so an editor can
  offer the known values. Both still accept any string or dictionary, so an
  application label such as `import`, or an extra metadata key, is not a type
  error — and for the same reason a misspelling is not one either. (#277, #278)

### Changed

- **Documentation for what 0.4.0 added.** The failure-record screen had no page
  outside the release notes, and the reason codes had no entry in the guided
  tour; both are written up now, the screen beside the retention command it
  belongs with. The machine-readable knowledge bundle under `okf/` gained the
  consuming loop as a seventh concept group — it had no entry for any of it —
  and two checks so it cannot drift again: every example directory must have a
  page there, and the names in its prose are swept for resolution along with the
  rest of the documentation.

## [0.4.0] - 2026-09-08

### Changed

- **Two modules renamed for what they serve.** `rakaia.handler` is the Durable
  Streams protocol server — the ASGI surface, the wire semantics, producer
  fencing — and had nothing to do with a handler in this library's own sense, the
  pure function that turns an event into effects. It is now
  `rakaia.protocol_server`. `rakaia.cursor` holds the response cursor that lets a
  CDN collapse identical long-poll requests, not the reading position a consumer
  keeps; it is now `rakaia.response_cursor`. Every exported name is importable
  from `rakaia` exactly as before and none of them changed, so this is a break
  only for code that imported the submodule directly.

### Added

- **A failure record now names the failure, not a class name.** Everything rakaia
  raises while applying an event carries a short, stable reason code, and those
  codes are a published closed set. The loop records the code rather than the
  exception's class name, so renaming something internal no longer rewrites the
  vocabulary an operator has been counting and filtering on. Anything that is not
  rakaia's own — a bug in your own apply — is recorded under one code,
  `unhandled`, with the exception's type name beside it and its message left out.
  Three failures in a replay that used to arrive as a bare `ValueError` (a staged
  replay with no reader, an event that will not decode, a missing or unusable
  merge key) now have names of their own; each still subclasses `ValueError`, so
  code already catching that keeps working. Catch `RakaiaError` to catch anything
  the library raises from an apply in one clause. (#257)

- **A worked example of the consuming loop (`examples/partisipa_intake`).** The
  loop that reads a stream, applies each event, records what it could not apply
  and commits the reading position had nothing under `examples/` using it, so the
  documentation described something no working code demonstrated. The new example
  is a small Django project that submits progress forms with repeating rows and
  consumes them: a row the rules decline never reaches the log and leaves a record
  with no offset, an event that fails to apply leaves a record with the reading
  position stopped below it, one lands in a closed reporting period and is
  skipped on purpose, and a fresh consumer reads the position and every record
  back out of the database. It runs as part of `just demos`. (#254)

- **`RecordingExecutor` — apply for real, and keep what you applied.** A replay
  reports how many effects it applied, never which ones, so anything needing the
  detail had to wrap the executor itself; that workaround lived privately in the
  Django package, which meant the core could not answer a question about its own
  replay. `RecordingExecutor(inner)` wraps any executor, applies through it and
  holds the effects it passed on in `.effects`. It is transparent by contract:
  the wrapped executor's report comes back unchanged, an exception it raises
  propagates, and the batch is materialised so a generator is never recorded and
  then applied nowhere. `rebuild_and_verify` now composes it in place of its
  private copy, with no change to the report it returns. `CollectingExecutor` is
  unaffected — it stays the terminal, writes-nothing case. (#265)

- **`Consumer` and `django_consumer()` — the consume loop as a thing you hold.**
  `consume()` takes the store, the stream, the consumer name, somewhere to load
  the cursor, somewhere to commit it and somewhere to keep outcomes on every
  call, and two of those are optional in a way that makes the wrong wiring look
  right: omit the outcome store and the loop runs, the cursor advances and
  nothing is ever recorded — which, under ADR 0007, reads back as "every event
  succeeded". A `Consumer` holds the five together and asks for the outcome store
  by construction, so there is no shape of it that silently records nothing, and
  the consumer name and the stream path are said once instead of three times.
  `on_error` still has no default. (#255)

- **`django_consumer()` refuses to start inside a transaction you opened.** ADR
  0007 keeps an outcome out of the executor's transaction and then names what it
  cannot reach: a caller who wraps the whole run in `atomic()` and rolls back
  takes the record with it, measured at 0 of 1 outcomes surviving. The core loop
  cannot see a Django transaction; the Django entry point can, and now raises
  `CallerTransactionOpen` rather than leaving the hazard as prose in three
  docstrings. `load_cursor()` and `commit_cursor()` also take `using=` now, so a
  consumer can keep its watermark on the same alias as its outcomes. (#255)

- **`manage.py prune_outcomes` — a retention sweep for the outcome table, plus an
  index on the timestamp it filters.** Failure records are written only when a
  consumer cannot apply an event and nothing ever removed them, so an
  installation with a long-running intermittent problem accumulated them with no
  way to clear the old ones short of hand-written SQL. The command takes the age
  to keep and deletes what is older:
  `python manage.py prune_outcomes --older-than-days 365`.

  **`--older-than-days` has no default and the command refuses to run without
  it** — the right retention period differs by installation, and a guess destroys
  the evidence of a problem someone may still be investigating. `--dry-run`
  reports the count and deletes nothing, deletion is batched (`--batch-size`,
  default 1000) so a first prune over a backlog is not one long lock, and
  `--database` targets a named alias. "Older than" is strict: a record stamped
  exactly on the cutoff is kept. Migration `0011` adds the index the sweep needs;
  see `docs/deployment.md`. (#253)

- **A screen for the outcome records.** The database-backed store keeps a row for
  every event a consumer could not apply, and until now reading one meant querying
  the table by hand. The Django admin lists them newest first, with the consumer,
  the stream, the subject, the position, the stage, the status and the reasons —
  decoded from the stored record rather than read off the two index columns beside
  it, which hold a percent-encoded form of the value and would show
  `submission%2Ftf611` for a stream named `submission/tf611`.

  Read-only on purpose: nothing can be added, changed or deleted from it. These
  are a record of what happened, and clearing them out is a retention job rather
  than a button. A record written by a version this one cannot read still gets a
  row, marked as unreadable, because a dropped record is the failure the table
  exists to prevent. (#252)

- **`JsonlStreamStore` — keep a log in plain text files instead of a database.**
  A stream is a directory of JSON-lines segments; an event is a line. Nothing but
  the filesystem is involved, so a consumer who wants durability without running
  Postgres now has a third option beside the in-memory store (which loses the log
  on restart) and the database-backed one. Select it from Django with
  `RAKAIA_STORE = "jsonl"` and `RAKAIA_JSONL_ROOT` pointing at the directory;
  `RAKAIA_JSONL_SEGMENT_SIZE` (default 10,000 events per segment) and
  `RAKAIA_JSONL_FSYNC` (default on) tune the trade between durability and speed.

  It holds the same store contract the other two do, including cross-process
  concurrent appends and `wait_for_messages`, which it implements by watching the
  directory — so live updates work across processes with no broker. A Django
  system check fails startup if `RAKAIA_STORE` is `"jsonl"` without a root set.
  See `docs/store-streams-in-files.md`. (#238)

- **`migrate_stream`, `migrate_all` and `Migration` — move a log between
  backends.** Changing `RAKAIA_STORE` and restarting does not move anything: the
  app comes up against an empty log while every saved position is still
  syntactically valid, so consumers resume into silence rather than failing.
  Moving a log is a copy, and now there is a call that performs one and reports
  what it could not carry — whether offsets and the head position survived, in
  `Migration.notes`. ADR 0006 records the reasoning. (#238, #239)

- **`get_asgi_app()` and `reset_store_cache()` in `django_rakaia`.** The ASGI
  entry point resolved its store internally, so the only way to drive it was to
  reconfigure a process-wide cache — which is why it had no tests. It accepts a
  store now, as the replay entry point already did, and the store cache has a
  documented way to be dropped instead of tests reaching into a private
  dict. (#237)

- **A record of what happened to an event a consumer tried to apply.** A cursor
  says how far a consumer got, not whether it got there cleanly, so an event that
  was skipped, refused or lost looks exactly like one that worked. ADR 0007
  proposes what to record instead, and this adds the record, the seam a backend
  implements, and two backends held to one shared suite.

  **Partial when it landed, and no longer.** The loop arrived in #248 and a
  database-backed place to keep the records in #249; retrying a failure is still
  absent and the ADR says so. Exported and supported as of #251 — import from
  `rakaia`, not from the module. (#243, #248, #249, #251)

### Changed

- **Importing `rakaia` no longer builds a server or a store.** The package root
  imported everything eagerly, so reaching for the event-sourcing half pulled in
  all ten protocol-server modules, and `app = create_app()` at module scope built
  an in-memory store in every process that imported the package — served a
  request or not. Measured at 80 ms and one unwanted store, against 37 ms for the
  framework alone.

  Names resolve on first use now (PEP 562), the way the Django package already
  did. A framework consumer loads no server module and pays 3 ms; a server
  consumer loads the seven it needs; `uvicorn rakaia:app` still gets one object,
  built under a lock so concurrent first access cannot produce several. Every
  public name still imports from `rakaia` exactly as before. One exception is
  deliberate: `replay` is both an export and a submodule, so it stays bound
  eagerly rather than resolving to a function or a module depending on import
  order. (#240)

- **The server no longer decides what another store's positions look like.** The
  check in front of the protocol server was described as a guard against junk in
  a web address and was really a list of rakaia's own two position formats —
  so anyone plugging their own storage in behind the same server, which this
  library invites, had positions refused before their storage was ever asked.
  This had already happened in-house once, when the database-backed store could
  sit behind the server and every resume failed on a position the server had
  itself just issued.

  The rule now says what the specification says: a position is a single opaque
  token, must not contain the five characters that would split it across query
  parameters, and should be short and URL-safe. Nothing about shape. Widening it
  lets nothing through that was not already refused one layer down — a store
  still rejects a position it did not issue, with the same status. (#241)

- **A resolved-item notification has one definition.** The payload was invented
  in the replay orchestrator with its state written as a bare literal, while the
  `Transition` that requests one is defined elsewhere. It now has a single
  definition beside that request. (#237)

- **The polyglot example keeps its log in files and serves live updates from
  rakaia's own protocol server**, mounted alongside Django rather than going
  through the channel layer. A save from any process now reaches every open
  browser, so the stress command's `--direct` mode is no longer live-blind, and
  the example runs multi-worker off one log with no broker between the
  workers. (#242)

- **Two stores now issue the same position format**, so a position can no longer
  be told apart by its shape. That was never a designed guarantee, only an
  accident of the two formats having differed; ADR 0005 now says so, and which
  pairs of formats refuse each other is pinned by tests rather than left as
  prose. (#239, #241)

- **The framework/protocol-server split question is settled: the two halves stay
  in one distribution.** ADR 0002's trigger fired, and the question has now been
  measured twice with the same answer. The last argument for splitting was that
  importing the framework dragged the whole server in, and that is fixed, so a
  consumer already pays only for the half it uses. The spent trigger is replaced
  with four that would each make a split buy something. (#240)

## [0.3.1] - 2026-08-24

### Fixed

- **Polling no longer requires the live-updates library.** A consumer that only
  reads a stream by polling still had to install `channels` — and on a production
  tier a Redis channel layer with it — because `django_rakaia/urls.py` imported
  the SSE view at module scope. `RAKAIA_ENABLE_SSE = False` could not help:
  Django imports a URLconf while loading URLs, long before an `AppConfig` gets a
  say, so following the `include("django_rakaia.urls")` instruction in that
  file's own docstring raised `ModuleNotFoundError` on a tier that never opens a
  socket. The route is now loaded through the same three-state gate `apps.py`
  uses for its signal handlers, which has moved into `django_rakaia.sse_gate` so
  the two cannot drift again. Opting *in* without the extra installed still
  fails loudly. (#230)

- **A stream whose name contains a slash can be addressed again.** Stream names
  are the server's own business — the protocol says so, and rakaia puts no
  restriction on them: `_scratch/fold` is one the library generates itself. The
  shipped URL file routed them with Django's `str` converter, which matches
  anything except a slash, so such a stream could be created, appended to and
  read back through the store while the dashboard and the read API returned a
  bare 404. The routes now use the `path` converter. (#231)

  Note for anyone with their own copy of these routes: `path` is greedy where
  `str` is not, so the catch-all stream-detail route has to be listed **last** or
  it claims `api/streams/<name>/` as a stream called `api/streams/<name>` and the
  read API starts returning HTML. Tests that reverse a URL name agree with that
  mistake; the ones added here resolve real paths.

## [0.3.0] - 2026-08-23


### Added

- **`DriftLedger` — one object that knows whether a rule's code has changed.**
  Warning that the code behind a stored handler, reducer or upcaster has been
  edited since it was registered used to be three near-identical checks, and the
  entry point into the third took two options that had to agree: pass the report
  callback without the hash memo and every event re-read the source, pass the memo
  without the callback and the check was skipped in silence. One object now owns
  all three questions — has this rule drifted, have I already said so, what have I
  hashed — so there is one check reached three ways and one option to pass.

  `ReplayResult.warnings` and `.drift_detected` still read the same, but they are
  now views onto `ReplayResult.drift` rather than lists of their own, so the result
  and the log cannot disagree. Constructing a `ReplayResult` with `warnings=` or
  `drift_detected=` is no longer accepted; pass `drift=DriftLedger(...)`.

  `upcast()` — normalising one event on read, outside a replay — takes a `drift=`
  ledger and is silent without one, which is the path that previously had no way
  to ask. See `docs/versioned-handlers.md`.

- **`rakaia.offsets` — a stream position's rules, one home each.** An offset has
  about five rules: what the first one is, how wide it is, how to make the next
  one, how to tell a valid one, and how to compare two. The durable store kept
  four of its five in one file. The in-memory store had them spread across two
  files with the field width written out three times — and a comment saying a
  change must update them "in lockstep", which is a rule announcing that it has
  no home. **The fifth, comparison, had no home in either**, so the one place
  that needed it carried its own guess.

  `OffsetFormat` now owns all five per store, as `COMPOUND` (the in-memory
  `{seq}_{byte}`) and `PLAIN` (the durable padded integer). The hand-picked
  widths are written once each, and the shape that recognises a token is derived
  from the field count that renders it, so a format cannot be checked against a
  shape it no longer produces. `ForeignOffset` is exported for consumers that
  catch it; it subclasses `InvalidOffset`, which both stores already raised.

  The refusal is narrow on purpose: it fires only when both tokens are
  recognisably from *different* rakaia stores, the one pair with no answer. A
  format this library does not recognise — a third-party `CursorStore` issuing
  ULIDs or timestamps, which `protocols` documents as a supported backend — is
  still compared byte-wise, which is the ordering rule the protocol states for
  any opaque offset.

- **`DjangoExecutor(batch_updates=True)` collapses a fanned-out `Update` into one
  statement.** A handler that fans one change across many rows emits one `Update`
  per row — on purpose, so a verification pass can diff them one at a time — and
  pays one statement per row. Saving a form with eight repeating rows runs nine
  identical `UPDATE`s.

  *Collapses:* consecutive updates on one model, each matching a single field by
  equality on a non-null value, all writing the same plain values — a string,
  bytes, an integer, a boolean, `None`, or a `models.TextChoices` /
  `IntegerChoices` member over one of those.

  *May not:* anything else is applied one statement at a time, exactly as with the
  flag off — an expression such as `F("total") + 1`, a composite or traversing
  lookup, a lookup matching `NULL`, an unhashable value such as a JSON dict, or a
  value of any other type, including a `Decimal`, a `float`, and a date or
  datetime. Declining costs a statement, never a wrong row.

  *Worth it for:* a replay, reconcile or backfill. Each statement not issued is
  worth about 0.4 ms (Postgres, and mostly query-building rather than network — the
  same benchmark against in-memory SQLite still saves 0.13 ms), and the bound is
  the number of tables rather than the number of rows. On the shapes the consumer
  of #199 emits that is 1.3x for a typical form save, 4.7x for their worst one, and
  20x for a reconcile over 500 rows. See `docs/dry-run-and-executors.md`.

  **Off by default.** The rows come out the same either way, and that is checked
  by running the same effects down both paths and comparing every column — not
  argued. But the rule deciding what may collapse was wrong four times, and each
  time it wrote wrong data rather than raising, so a consumer opts in knowingly
  and a suspected write anomaly stays bisectable against it.

- **`rebuild_and_verify()` — one call for "can the log rebuild this, and does it
  match?"** Getting a trustworthy answer previously meant composing six
  interfaces in the right order — move the log off the database being guarded,
  arm `assert_no_live_writes` outside and `deny_database_access` inside, record
  the effects while still applying them (so a stage > 0 handler can read what
  stage 0 wrote), replay, build a `PreloadedProjectionReader`, diff — and then
  separately remembering the part written down nowhere: *a pass means nothing
  unless the guards were actually armed*. `hermeticity.py` asked the caller to
  check that by hand; ADR 0003 records the first production consumer leaving the
  read guard unwired for months.

  The new call does the composition and checks its own work. It trips the read
  guard on purpose and raises `GuardNotArmed` if nothing happens, so a green
  verdict cannot be obtained with the guard off. It refuses a from-scratch claim
  it cannot honour — `ScratchAliasNotEmpty` when the disposable alias still holds
  rows from an earlier run, which a stage > 0 handler would otherwise read as if
  the log had produced them. It returns the same `DiffReport`, so `verdict` still
  separates "nothing disagreed" from "nothing was compared". `live_models` is
  required rather than defaulted to empty: defaulting it would disarm the write
  guard without saying so, which is the failure this exists to stop.

  The individual pieces stay exported. This is the shortest route to a
  trustworthy answer, not the only permitted one.

- **`diff_effects_against_rows(effects, preload=True)` — the bulk verification
  path as one option.** Avoiding one query per row used to mean building a
  `PreloadedProjectionReader` with your effects and then passing *the same*
  effects to the diff, with nothing enforcing the "same". Get it wrong and you
  got a report rather than an error: one resting partly on a snapshot of a
  different batch, or — handing a generator to both — on nothing at all. The flag
  builds the reader from the list the diff is already given, so there is no second
  list to keep in step, and `using=` names the alias that reader reads from.

  The bulk fetch is a point-in-time snapshot, so the flag is for read-only
  verification and stays off during live staged replay, where the rows change as
  the replay writes them. `PreloadedProjectionReader` remains exported for a
  caller that needs it standalone, but handing one back to the diff now has to
  cover that call's effects — `PreloadMismatch`, a new exported error, instead of
  a half-snapshot answer — and `reader=` together with `preload=`/`using=` is a
  `TypeError` rather than one of them quietly winning. `rebuild_and_verify()`
  keeps its single bulk read and no longer composes the reader itself.

- **`DjangoExecutor(normalizers=...)`, and `Normalizer` as an exported name.**
  Deciding whether a stored value differs from the one the log carries is one
  question, and two paths asked it: `diff_effects_against_rows` to check that
  replaying reproduces the rows already there, and
  `DjangoExecutor(skip_unchanged=True)` to decide whether a write is a no-op it
  can skip. Only the first could be given a custom normalizer set, so a consumer
  with a domain-specific rule — a currency rounding convention, say — had a diff
  that honoured it and a skip path that did not, and no argument that would fix
  it: the diff would certify a row as unchanged while the executor rewrote it on
  every replay. Both now take `normalizers=`, both default to
  `DEFAULT_NORMALIZERS`, and handing the same sequence to each makes "unchanged"
  mean one thing. `Normalizer` is exported because it is the element type of a
  public parameter and could otherwise only be named by importing a submodule.

### Changed

- **A replay now hands the executor a whole stage's changes at once.** It used to
  apply one event's worth at a time, so the batching added for a fanned-out
  change could never do anything on the path that produces most of the changes —
  a run of one is never collapsed. On the reported form save, nine events became
  nine separate database transactions: eighteen of the hundred and thirty-five
  statements the save issued were the opening and closing of those transactions.
  Measured on the same shape, it is now one transaction and one statement.

  Widening a batch is only safe if nothing can tell, so the batch is broken the
  moment holding one more change back would alter the outcome: a write arriving
  behind a delete, a second write to the same column of the same row, a repeated
  correlation id, or a soft-delete that asked for notifications. Passes whose
  handlers are handed a reader are left alone entirely — they can see the
  database, so they keep applying event by event. One deliberate widening: a
  reference to a row created by an earlier event in the same pass now resolves,
  where it used to fail. (#207)

- **A replay now says how far it gets before failing.** `replay` and
  `merge_replay` share one staging pipeline, but `replay` kept a *second*
  hand-written loop for its single-stage path, and the reason was real: it
  decodes one event at a time, so a malformed event at offset N fails with the
  first N already applied. `merge_replay` always read everything up front and
  never said so. Nothing tested the difference, so the behaviour the second loop
  existed to protect was uncovered.

  That difference now has a name — `EventSource`, the events a replay will
  dispatch, deliberately an `Iterable` rather than a `Sequence` — and one loop
  serves both: `run_passes` consumes its source as it arrives when one pass will
  do, and materialises it when it needs more than one. **No caller sees anything
  different.** What changed is that the rule is written down: a single unstaged
  pass applies the events before a malformed one; a staged replay or a merge
  applies nothing, because more than one pass has to see every event and a merge
  cannot know the order until every stream is read.

  The pipeline tests used to import `build_pipeline` and `run_passes` and drive
  them on a fabricated list of events. They now go through `replay` and
  `merge_replay`, each shared behaviour run against both, since there is no
  longer anything behind them worth reaching past (#189).

- **A single append reads the stream row once, not twice.** Every
  `DjangoStreamStore.append` did two `SELECT`s of the same row: an unlocked one
  before the transaction opened, purely so that an expired stream would still be
  reaped when the write went on to report `StreamNotFound` — the reap is a
  delete, and the rollback that reports the 404 would otherwise undo it — and
  then the locked one the write actually decides against. The expiry now leaves
  the transaction as a signal and is reaped on the far side of the rollback, so
  the locked read does both jobs.

  A steady-state append is **7 statements, down from 8** — `BEGIN`, the locked
  stream read, the event `INSERT`, the locked high-water read, its `UPDATE`, the
  entry `INSERT`, `COMMIT` — and each one of them now does something. The
  reporter of #202 measured 13 against 0.2.0 and named three statements that
  looked redundant; the other two, a high-water read repeated either side of a
  get-or-create and a `MAX(offset)` scan beside the watermark it duplicates, both
  went in #175 and are already absent from a steady-state append. The
  set of statements is now pinned per append shape by
  `tests/test_django_rakaia/test_append_query_cost.py`, because none of this
  changes an observable outcome and so nothing else in the suite notices when a
  statement comes back.

  The first append to a path still costs four more: the high-water row has to be
  created, and seeded from a `MAX(offset)` scan, because `high = 0` means either
  "new path" or "install upgraded across migration 0005" and only the entry table
  can tell those apart. That is once per path, ever.

- **The value-equality rule moved to `django_rakaia.canonicalisation`.**
  `canonical_value`, `Normalizer`, `DEFAULT_NORMALIZERS` and the three
  `normalize_*` functions were defined in `verification.py`, which meant the write
  path imported the verify path to reach them. They now live in a module both
  import and neither owns.

  **No import needs to change.** `django_rakaia.canonical_value` and
  `from django_rakaia.verification import canonical_value` both still work — the
  exported *names* are Tier 1, the module defining them is not. One thing does
  improve: reaching `canonical_value` no longer pulls in the projection reader or
  the effect types, so the laziness `django_rakaia.__init__` exists for now holds
  one level further down.

- **A durable append no longer scans the entry table to find its place.** Every
  append recomputed the stream's high offset with an aggregate over all of its
  entries, and read the offset high-water row twice — once to create it, once to
  lock it. Allocation is now two queries: one locked read, one write. Reading the
  stream head drops the same scan — `Stream.current_offset` is one query, and
  `DjangoStreamStore.get_current_offset` two, the extra one being its own
  expiry check.

  The high-water row is authoritative once it has been advanced, so the scan
  survives for the single case that needs it: a watermark still at zero, which
  means either a brand-new stream or an install upgraded across migration `0005`
  (it creates the table without backfilling it). That runs once per stream and
  seeds the row for every allocation after it. No migration is required and no
  offset changes.

  **Worth knowing if you write `StreamEntry` rows directly.** An entry inserted
  without going through `Stream.get_next_offset_block` no longer advances the
  head, where the old aggregate would have absorbed it. The row is still stored
  and still returned by a read — but it sits *out of order*: with a watermark at
  1 and a hand-written entry at offset 99, the head stays at 1, the next
  allocations are 2, 3, 4 …, and a subscriber resuming past 99 never sees them.
  Allocation eventually reaches 99 and collides with the unique constraint.

  Nothing in rakaia writes entries that way, and `StreamEntry` is a Tier 2 read
  surface (see `docs/public-api.md`), so this is a narrowing of what the log
  tolerates rather than a break. A consumer inserting its own rows should
  allocate through the stream.

### Fixed

- **A renamed effect field no longer loses references in silence.** Substituting
  a symbolic reference (`Ref`) used to work by trying three field names in turn —
  `lookup`, `defaults`, `patch` — and asking each effect whether it had one. An
  effect that did not answer to a name was skipped without a word, so renaming a
  field, or adding a fifth kind of effect carrying a mapping the list had never
  heard of, left references in it unresolved and wrote the placeholder object
  itself to the database.

  Each effect now names its own reference-bearing fields in code the type checker
  reads, and the four kinds are matched exhaustively, so both cases are a
  `just typecheck` failure instead of wrong data. Verified by mutation: renaming
  `Retire.patch` produced **no** error inside the resolver before and produces two
  now, and adding a fifth variant to `Effect` fails the exhaustiveness check.
  `Retire.patch` and a `Delete`'s flat `Exclude` had no test coverage at all —
  which is why those two renames were the silent ones — and now do. (#161 item 2)

### Documentation

- **Recorded why stream positions stay a counted number.** The protocol allows a
  time-based identifier instead, which would remove both the size limit we chose
  by hand and the brief lock every write takes to hand out the next position. The
  decision record works through that trade and declines it for now: the lock is
  what makes a position record the order writes actually arrived in, and a clock
  cannot give that back once it is gone.

  Two of the three original arguments for switching had already been answered by
  other work — the size limit now lives in one place and is a one-line change, and
  the repeated table scan on every write is gone — which is most of why the answer
  came out this way. The record also names three costs the original write-up
  missed, including that our own server would currently reject a time-based
  position as malformed. (ADR 0005, #138)

## [0.2.0] - 2026-08-15

The first release that describes the library. `0.1.0` was the initial
groundwork; everything below landed on `main` afterwards and, until now, was
reachable only by pinning a git revision — which is what every consumer was
doing, because the version number could not tell them what they had.

Several entries are breaking. See [UPGRADING.md](UPGRADING.md) for what to do
about each; it is organised by release from this version on.

**Known limitation.** Rakaia passes the Durable Streams conformance suite except
the stream-forking family — `Stream-Forked-From`, `Stream-Fork-Offset` and
`Stream-Fork-Sub-Offset`, 56 tests. Forking is not implemented. The gap is
baselined in `conformance/expected-failures.txt` so a real regression stays
distinguishable from it, and tracked in
[#61](https://github.com/joshbrooks/rakaia/issues/61). Everything else in the
protocol is covered by both stores.

### Added

- **`ApplyReport` says how much a batch actually wrote.** `skip_unchanged`
  computes exactly which columns differ and then threw the answer away, so a
  replay that rewrote every row and one that wrote nothing reported the same
  thing — converged state, and silence. The question the option exists to answer,
  *how much write churn did this cause*, could only be reached by counting
  queries around the call. `ApplyReport` now carries `upserts_created`,
  `upserts_written` and `upserts_skipped`, with
  `written + skipped == <number of upsert effects>` and `written - created` the
  number of updates. Scoped to `update_or_create` on purpose: that is where
  `skip_unchanged` is wired, because `update` already issues one UPDATE that does
  not advance `auto_now`, and deletes and retires are counted by their own
  effects. `InMemoryProjections` reports them too — it writes unconditionally, so
  its `skipped` is always 0, which is also what `DjangoExecutor` reports with the
  option off — and `tests/executor_contract.py` pins them for every executor.
  Additive fields with defaults; nothing breaks.

- **`rakaia.InMemoryProjections`, and shared contracts for the executor and reader
  seams.** Rakaia had four ways to apply effects and four ways to read
  projections back, and — unlike the store seam, which has two adapters and two
  shared conformance suites — nothing checked that any of them agreed. Rebuild
  verification rests entirely on `DjangoProjectionReader` and
  `PreloadedProjectionReader` giving identical answers, and a disagreement there
  would not have failed; it would have reported a clean rebuild that was not.

  Two suites close that: `tests/executor_contract.py` pins the batch semantics a
  handler author relies on (three ordered passes — every write, then every
  delete, then every retire, so convergence never depends on emission order; one
  `RefResolver` per `apply()`; `check_disjoint_defaults` before the first write;
  `retire_flips` only for retires that opted in), and
  `tests/projection_reader_contract.py` pins the reader surface, **including
  `model_label` being positional-only** — a signature divergence `isinstance`
  cannot see. `Executor` is now `@runtime_checkable`, matching every protocol in
  `protocols.py`.

  `InMemoryProjections` is the one in-memory implementation both halves are bound
  to: an `Executor` *and* a `ProjectionReader` over dict-backed tables, with all
  five ops, real `Ref` resolution against synthetic primary keys, and
  `__in`/`__isnull` matching. It replaces two half-implementations — a
  reader-only one in the replay tests and a writer-only one in
  `examples/multi_owner` — and the three example `Refs` classes are now
  `DjangoProjectionReader`, which they were strictly weaker copies of (no
  `using=` alias, so none of them could take part in rebuild verification).

- **`rakaia.seed_stream` — putting events into a stream is one call.** Getting a
  handful of events into a stream took four lines (create, loop, `json.dumps`,
  `.encode()`) and rakaia never shipped a way to do it, so the test suite carried
  six hand-rolled copies in three different shapes and the examples twelve more,
  four of them wrapped in a locally-defined `_append`. Setup in the worst test ran
  to sixty-eight lines before the first assertion.

  `seed_stream(path, events, store=..., encoder=...)` builds an in-memory
  `StreamStore` when no store is given, accepts any `WritableStore` when one is,
  and returns it either way. Payloads may be dicts or pre-encoded bytes; the
  label/metadata/`event_ts` envelope is **per event** — pair a payload with an
  `AppendOptions` — because a batch-level label is not what the callers needed.
  Creation is idempotent and non-destructive, so seeding an existing path appends
  and no caller needs a `has()` guard.

  The `encoder` parameter is the point: `django_rakaia.envelope.append_event` and
  `fold_events` are now built on it, passing `DjangoJSONEncoder` in, so there is
  exactly one `json.dumps` rule in the codebase rather than the drifting second
  copy `envelope.py` warns about. `append_event`'s output is unchanged, byte for
  byte, and a test pins that.

- **A declared public API, and a contract for it.**
  [`docs/public-api.md`](docs/public-api.md) sets out three tiers: **Tier 1**
  (`rakaia.__all__` + the new `django_rakaia.__all__`) which does not change
  without a major bump and an `UPGRADING.md` entry; **Tier 2**, the ORM models
  and schema — usable, deliberately *not* exported, and free to change in a
  minor release; and **Tier 3**, everything else. It also says plainly to depend
  on rakaia with an **upper bound** (`>=0.2,<0.3`), because on a pre-1.0 library
  an unbounded `>=` admits every future breaking change and takes it silently on
  the next lockfile refresh.

  `django_rakaia` previously exported **nothing** — 44 lines of docstring naming
  a "Public API" that was not importable — so every consumer import had to name
  an internal module, pinning the module *layout* rather than the surface. It now
  exports 34 names, resolved lazily (PEP 562) so importing the package still does
  not pull in the ORM, which is what made eager exports impossible and is now
  pinned by a test. Both surfaces are pinned name-by-name, so changing one is a
  deliberate act rather than a diff.

  The examples and docs were the main offender and are converted: **72
  submodule imports** now use the package root.


- **`StreamServerStore` — the protocol-server store surface, named.** `create_app`
  was typed against the concrete in-memory `StreamStore`, so nothing else could
  back the protocol server. The new protocol (exported from `rakaia`) covers
  the full surface the server actually calls — the protocol lifecycle methods
  it declares itself plus the framework read/write methods inherited from
  `WritableStore` — and `create_app` is typed against it.

- **`DjangoStreamStore` now backs a protocol server.** It implements the whole
  `StreamServerStore` surface — producer epoch/seq fencing, stream close, the TTL
  sliding window, long-poll and response formatting — so `rakaia.create_app` can
  serve the Durable Streams protocol directly off the database. Both stores are
  held to one shared conformance suite (`tests/server_store_contract.py`), and
  the fencing rules live in a single pure module (`rakaia.producer`) that both
  call, so the two cannot drift apart.

  It also holds the payloads the protocol allows but a JSON column does not.
  A stream may declare **any** content type; `text/plain`, `text/csv` and
  binary bodies are stored verbatim (base64 when not valid UTF-8) and read back
  byte for byte, recorded by a new `StreamEvent.payload_encoding` column.
  Streams with no declared content type keep storing parsed JSON exactly as
  before, which is what `replay()`, the admin and the channel-layer signals
  read. In JSON mode a top-level array is flattened one level on append, as the
  protocol specifies and the in-memory store already did — `[a, b]` is two
  messages, not one message that is an array.

  This closes what `tests/store_contract.py` previously called "genuine,
  permanent architectural divergences": conflict detection on `create`, stream
  close, Stream-Seq and producer fencing were all documented as concerns the
  durable store would never model. It models them now. The only remaining
  backend-specific behaviour is the offset *format*, which the protocol leaves
  open (§6).

- **Named store failures.** A store now raises one of `StreamNotFound`,
  `StreamConfigConflict`, `SequenceConflict`, `ContentTypeMismatch`,
  `InvalidJson`, `EmptyJsonArray` or `InvalidOffset` (all exported from
  `rakaia`) instead of a bare `ValueError`/`KeyError`, and the ASGI server maps
  them to a status by type via `rakaia.handler.STORE_FAILURE_STATUS` —
  resolved along the MRO, so a backend that specializes a failure inherits its
  status rather than falling through to a 500. Previously the server picked
  the status by matching English in `str(e)`, so rewording a message in
  `store.py` silently turned a 4xx into an unhandled 500 — and any other store
  implementation had to reproduce five exact strings to behave the same. Each
  failure subclasses the builtin it replaced, so existing `except ValueError` /
  `except KeyError` code and tests are unaffected. A new failure type without a
  status now fails the suite rather than 500ing at runtime.

- **`append_event` and `fold_events` — the two rituals every consumer retypes.**
  Appending an enveloped event (JSON-encode with `DjangoJSONEncoder`,
  create-the-stream-if-missing, wrap label/actor/`event_ts` in `AppendOptions`)
  and folding a batch live (seed a scratch in-memory `StreamStore`, replay it
  through a registry with a reader bound) were hand-written at nearly every
  durable call site — ~37 and 11 copies respectively in the first production
  consumer, whose own module carried the warning that motivates this: *"a second
  write path which re-implements the envelope is a path no gate covers."* Both
  now ship from `django_rakaia.envelope`, pinned byte-for-byte against the
  longhand they replace — with one deliberate departure: `append_event` omits
  `metadata["user"]` when no actor is passed, rather than writing `None`.
  `merge_provenance` layers ambient under explicit, so the copies in the wild
  clobber the actor `ProvenanceMiddleware` stamped on the request whenever a
  call site doesn't repeat it, and `envelope_actor` then falls back to the
  payload's owner FK. Upstreamed as its ADR-0020 anticipated.

  The store contract also gained the property that makes the create-if-missing
  shorthand safe: a redundant `create()` on a populated stream preserves its
  messages and does not rewind its offsets. Both stores already satisfied it;
  nothing had said so, and `test_create_is_idempotent` would have passed a
  `create()` that truncated. With it pinned, the `has()`/`create()` dance is
  provably redundant — `registry.py`'s three copies are now a single `create()`.

- **One registration log instead of three.** The meta-stream mechanism —
  create the stream, read back what is recorded, append if new — was written
  three times in `registry.py` (handlers, reducers, upcasters), alongside six
  module-level identity functions in hand-mirrored pairs: one building a tuple
  from the object, one rebuilding the same tuple from stored JSON, with nothing
  checking that they agreed. The tuples were then read back **positionally**
  (`ident[4]` for a handler's dotted path, `ident[2]` for a reducer's), and two
  of the builders carried comments warning editors to append new fields at the
  end so those indices stayed valid.

  `rakaia.registration_log.RegistrationLog` owns the mechanism once, and each
  record type owns its own `identity` / `to_payload` / `identity_from_payload` —
  so the round trip is a property of the type rather than an agreement between
  two functions, and `modules()` reads `dotted_path` by name. No behaviour
  change; `registry.py` loses 89 lines and every positional index lookup, and
  the log is now testable against a bare in-memory store with no decorators,
  no source hashing and no import machinery.

- **`PreloadedProjectionReader` — bulk-fetch a verification sweep.**
  `diff_effects_against_rows` does one `reader.get` per effect (one round-trip
  each), which is thousands of round-trips on a full reconcile. Pass the same
  effect batch to `django_rakaia.verification.PreloadedProjectionReader(effects,
  using=...)` and it fetches every lookup up front — one query per `(model,
  lookup-shape)` group — then serves each `get` from an in-memory snapshot;
  lookups outside the batch (or relation-spanning ones) fall back to a live,
  memoised read. A point-in-time snapshot: for read-only verification, not live
  staged replay. Upstreamed from the Partisipa migration's `PreloadReader`
  workaround. → [`docs/projection-cookbook.md`](docs/projection-cookbook.md).

- **`assert_no_live_writes` — the rebuild gate's write-side guard** (ADR 0003).
  `django_rakaia.hermeticity` has documented this as the mirror of
  `deny_database_access` since ADR 0003 landed, but only shipped the read half;
  the write half lived in the first consumer's tree and every adopter would have
  re-derived it. It now ships here: wrap a from-scratch rebuild in
  `assert_no_live_writes(*models, using="default")` and any change to the live
  database's row counts raises `LiveWriteLeaked` naming the drift. The leak it
  exists to catch is a `post_save`/`pre_save` receiver saving without a `using=`
  — which Postgres' `session_replication_role = replica` does *not* disable, so
  a rebuild can silently mutate production while reporting itself green.
  Unlike the read guard (an `execute_wrapper`, so it cannot be armed where any
  legitimate query to the alias happens), counting rows tolerates reads — so this
  is the guard that can wrap a whole rebuild whose event log lives on the
  guarded alias.

- **Handler hermeticity guard** (P1, [ADR 0003](docs/adr/0003-handler-hermeticity.md)).
  `django_rakaia.hermeticity.deny_database_access(*aliases)` raises
  `AmbientDatabaseAccess` on any query to the named aliases — the read-side
  mirror of the rebuild gate's write-side `assert_no_live_writes`. Wrap the
  handler-dispatch region of a from-scratch rebuild in
  `deny_database_access("default")` and an ambient `Model.objects` read inside a
  handler (which would make a green rebuild lie) becomes a loud failure instead
  of a silent determinism leak. Read the log from an in-memory `StreamStore` (or
  another alias) so the event source doesn't trip it.

- **Machine-resolution transitions for `reconcile_by_key`** (#32). A retire that
  soft-deletes stale rows can now notify. Opt in with
  `reconcile_by_key(..., transition_kind="alert_transition")`: the executor
  captures the identities of the rows the open-guarded retire actually flipped
  (NULL→set) and returns them in `ApplyReport.retire_flips`, and the replay
  orchestrator emits one `external` transition per real resolution — skipped and
  counted on replay by default, delivered under `include_external=True`, so a
  rebuild never re-spams. `Executor.apply` now returns an `ApplyReport` (was
  `None`). → [`docs/alerts-projection.md`](docs/alerts-projection.md).

- **Versioned event handlers, upcasters & replay** (#3). Register handlers
  against a sequence range so old events run through the business logic that was
  correct *when they happened*; replay is idempotent and detects handler drift.
  Schema changes are absorbed by upcasters applied on read.
  → [`docs/versioned-handlers.md`](docs/versioned-handlers.md),
  [`examples/orders`](examples/orders/) (`just orders-demo`, #4).

- **Projections & fan-out with `reconcile_children`** (#6). Project one event
  into many rows without orphans — upserts plus a reconcile delete in a single
  transaction, so a shrinking collection prunes its dropped children.
  → [`docs/projections-and-fan-out.md`](docs/projections-and-fan-out.md).

- **Durable `DjangoStreamStore`** (#6). A database-backed store selected by the
  `RAKAIA_STORE = "durable"` setting, so the event log survives across processes
  and `manage.py replay <stream>` works outside the emitting process.
  → [Adopting the durable store](docs/django-integration.md#adopting-the-durable-store).

- **Delete effects & migration tooling** (#6). An `Effect(op="delete", …)` op and
  a dry-run path (`CollectingExecutor`) for previewing exactly what a replay
  would write before committing.
  → [`docs/dry-run-and-executors.md`](docs/dry-run-and-executors.md).

- **Durable Streams conformance suite in CI** (#10). Rakaia is checked against
  the upstream, language-agnostic `@durable-streams/server-conformance-tests`
  suite as a non-blocking CI job; run locally with `just conformance`. Closes
  several protocol gaps (TTL sliding window, HEAD TTL/Expires-At, offset=now
  long-poll, SSE data→control pairing, CORS `If-None-Match`).
  → [`conformance/README.md`](conformance/README.md).

- **`reconcile_tree` & `reconcile_aggregate` in core** (#17). Orphan-safe
  siblings of `reconcile_children` for unbounded nested repeaters and for grouped
  rollup summaries.
  → [`docs/projections-and-fan-out.md`](docs/projections-and-fan-out.md),
  [`docs/tree-reconcile.md`](docs/tree-reconcile.md).

- **Opt-in `skip_unchanged` executor** (#18). `DjangoExecutor(skip_unchanged=True)`
  writes only changed columns, avoiding no-op `UPDATE`s that churn `auto_now`
  fields, `post_save` signals, and replication when re-materialising large
  collections.
  → [`docs/dry-run-and-executors.md`](docs/dry-run-and-executors.md).

- **Staged replay in core** (#19). Handlers declare a `stage=`; replay runs
  stages in order and hands later stages a read-only projection reader, so a
  form can resolve references produced by another form — deterministic and
  self-healing, no backfills.
  → [`docs/staged-replay.md`](docs/staged-replay.md).

- **Adoption spike: `formkit-ninja`** (#6). A worked example proving a rakaia
  replay reproduces `formkit-ninja`'s direct `to_model()` rows byte-identically,
  while adding time-correct history.
  → [`examples/formkit_submissions`](examples/formkit_submissions/) (`just formkit-demo`).

- **Guided "What's new" tour, dry-run/executors reference, and a `just demo`
  recipe** that runs the scripted demos end-to-end.
  → [`docs/whats-new.md`](docs/whats-new.md).

### Changed

- **BREAKING — one `Effect` with an `op=` becomes four types, one per
  operation.** `Effect` carried thirteen fields, ten of which were meaningless on
  any given `op`, and needed five runtime `ValueError` checks to police the
  combinations that shouldn't have been writable at all. It is now `Upsert`,
  `Update`, `Delete` and `Retire`, sharing a `RowEffect` base (`model_label` and
  `lookup`, now both required), with `Effect` kept as the union of the four so a
  `-> list[Effect]` annotation still reads the same. Three of the five checks
  vanish because the field no longer exists on the wrong variant; the other two
  are modelled away — a delete's two alternative row-sparing mechanisms become
  one `spare` field with two shapes (`Exclude` or `SpareKeys`), and the
  `transition_kind`/`transition_key_fields` pair becomes one `Transition`. **The
  cross-field validation in `Effect.__post_init__` is now empty**; the only rule
  left is `Transition` rejecting empty `key_fields`, inside a two-field object
  rather than across a thirteen-field one. `EffectOp` is gone.
  → [UPGRADING.md](UPGRADING.md#effect-is-now-four-types-one-per-operation).

- **BREAKING — `external` effects leave the Effect family.** An `ExternalEffect`
  (an email, a webhook) names no row and no executor ever applied one — replay
  filtered them out before the executor, then either counted and dropped them or,
  under `include_external=True`, handed them to the *database* executor mixed
  into a write batch, which is why an example executor needed an `op="external"`
  branch. Now `replay()` collects them into **`ReplayResult.external:
  list[ExternalEffect]`** and returns them, replacing the
  `external_effects_skipped` count with the effects themselves. The
  `include_external=` parameter is gone from `replay()`, `merge_replay()` and
  `replay_stream`, along with `--include-external` on `manage.py replay`. A
  rebuild still delivers nothing by itself, but a caller who *wants* the
  transitions now has enough to send them.

- **BREAKING — `rakaia.types.Stream` no longer carries `messages`.** It is the
  metadata a store's `get()` returns, and the durable store documented the field
  as permanently empty — a lie on one of the two backends. The in-memory store
  keeps its messages in its own storage; read a stream with `read()`.

- **`diff_effects_against_rows(ops=...)` is now `kinds=`**, taking effect classes
  instead of op strings and defaulting to `(Upsert, Update)`. Callers on the
  default need no change.

- **One uv version, so the lockfile stops rewriting itself.** CI pinned the
  `setup-uv` action but not uv itself, so it installed whatever was latest and
  reserialised `uv.lock` in the newer style — a version-bump PR arrived carrying
  a few hundred lines of unrelated dependency-marker churn that nobody had asked
  for. Every workflow now pins the same uv, and `[tool.uv] required-version`
  refuses a local uv outside that range rather than quietly rewriting the lock
  under you.

- **One writer for the enveloped event** (#131). "Write an event into the Django
  models" was implemented twice — once in `DjangoStreamStore._write`, once in
  `create_stream_event`, the `@stream_model` decorator's door — and the two
  copies had drifted. The store records a labelless append under a stable
  `"append"` sentinel that its reader inverts back to "no label"; the decorator
  wrote the label through raw, so an event from that door could never be
  recognised as labelless. Each also called its own offset helper and resolved
  `metadata` its own way. `django_rakaia.envelope`'s module docstring already
  warned that a second copy of the envelope "produces events that replay
  differently from every other event in the same stream, and no test anywhere is
  looking at the difference" — this was that copy.
  Both doors now write through `write_enveloped_event`, which owns the sentinel,
  the ambient-`provenance()` merge, `{}` rather than NULL metadata, `event_ts`
  passthrough, and locking offset allocation. It takes a *list* of streams, so
  `@stream_model`'s fan-out is still one event with one envelope shared by N
  entries. `tests/test_django_rakaia/test_envelope_writer.py` drives both doors
  with the same envelope and compares the rows.
  Behaviour is unchanged except that a `@stream_model` event with an empty
  action string is now stored as `"append"` rather than `""` — the same shape
  the store has always written, and the same thing both read back as.

- **One content-routing rule, one registration record** (#132). Handlers and
  upcasters each answered the same question — *what string does this
  registration's glob get tested against?* — in their own method, the second
  carrying a comment saying it mirrored the first. `reset()` and `rehydrate()`
  were written out twice; the "a frozenset serialises as a sorted list" rule
  three times; and `identity` / `to_payload` / `identity_from_payload` once per
  record type, nine methods that had to agree pairwise with nothing checking
  that they did. Content routing is now one function both registries call, the
  meta-stream mechanics are one base class both registries inherit, and each
  record type declares its persisted fields once and derives the round trip from
  the declaration. `rakaia.registration_log` made the same move one level down;
  its module docstring says why. Routing behaviour is unchanged, and pinned
  first by tests that put identical inputs through both registries — including
  the two edges that carry the weight: a missing key routes as `""` and does not
  match, and a content-routed registration matched with no event raises.
  Content routing for upcasters (ADR 0002 item 3) is untouched; this is where
  that decision lands rather than a walk-back of it.

- **One producer response table instead of three.** The five-arm `isinstance`
  ladder over `ProducerValidationResult` — duplicate → 204, stale epoch → 403,
  bad epoch opening → 400, sequence gap → 409, closed stream → 409, each with
  its own headers — was written out three times inside `_handle_append`, the
  largest function in the largest module. The exception half of the same mapping
  had already been deepened into a single `_status_for` lookup; the union-typed
  half never followed. `producer_response(result, *, producer_epoch, offset,
  stream_closed)` now sits beside `_status_for`, and the three call sites pass
  what differs rather than restating the table. `_handle_append` drops from 244
  to 164 lines, and the status/header mapping is testable as a table — no ASGI
  round trip, no live store.

- **`replay` and `merge_replay` share one staging pipeline.** Reading one stream
  in order and k-way-merging several by an order key are genuinely different
  jobs — but everything *after* that was written twice: registry defaulting, a
  byte-identical `_upcaster_drift` closure, a `_ReplayCtx` with the same seven
  fields, the `any(stage > 0) or has_reducers()` test, the reader-required
  check, the stage-pass loop, and `events_processed`. Around sixty lines, in two
  control-flow shapes that had already drifted apart, so any change to staging
  semantics had to be made twice and correctly in both.

  `build_pipeline()` / `run_passes()` now own that; the two entry points are
  event *sources* that hand over `(seq, match_str, event)` tuples. `replay`
  drops 129 → 102 lines and `merge_replay` 144 → 119. Staging is now testable on
  a fabricated list of events — no store, no bytes, no upcasters — which is what
  the new tests use.

  `replay`'s single-stage path deliberately keeps its own streaming loop rather
  than going through `run_passes`: decoding lazily means a malformed event at
  offset N fails *after* the first N-1 have been dispatched, which is the
  partial-progress behaviour replay had before staging existed.

- **Type checking is a CI gate, not a report** (#143). `pyright src/` ran with
  `continue-on-error: true`, so its 34 errors were printed and discarded on
  every green build. That mattered more after the `Effect` split: the guarantee
  that an invalid effect is *unconstructible* is enforced by the type system and
  by nothing else, so a checker CI ignores is a guarantee CI does not hold. The
  step now fails the build.

  Getting to zero needed no new dependency and no loosened settings. Django's
  synthesised attributes — reverse accessors, the implicit `id` primary key —
  are declared on `Stream`, `StreamEvent` and `StreamEntry` under
  `if TYPE_CHECKING`, using the `RelatedManager` stub `django-types` already
  ships; `annotate()` aliases, which no stub can know about because the query
  invents them, are named in a `Protocol` beside the query that produces them.
  Neither construction runs. The old admin idiom of assigning
  `.short_description` onto a method is now `@admin.display(description=…)`,
  which is what Django has documented since 3.2.

  Two of the errors were worth having: `HandlerRegistry.reducers_for_stage` took
  `stage: int` while replay's non-staged pass passed `None`, working only
  because the comparison inside it never matched — the parameter is now
  `int | None` with the rule stated; and `@stream_model`'s check that
  `to_dataclass` returned a dataclass accepted a dataclass *class*, which then
  failed obscurely inside `asdict` instead of with the clear message every other
  wrong return already got.

### Fixed

- **The fault-injection endpoint is no longer reachable on a deployed server**
  (#130). `/_test/inject-error` was matched before any stream routing, with no
  gate of any kind. An unauthenticated `POST` of
  `{"path": "orders", "status": 500, "count": 999999}` made every subsequent
  request to that path fail, indefinitely, for every client — a denial of
  service any anonymous caller could aim at any stream. Harmless while the
  server only ever ran on a laptop; not once the package is published and
  someone deploys it.
  The endpoint is now off unless `RAKAIA_ENABLE_FAULT_INJECTION` is set to a
  truthy value, via a new `ServerOptions.enable_fault_injection` that reads it
  the same way `long_poll_timeout` reads `LONG_POLL_TIMEOUT`. The environment
  variable is what matters: `uvicorn rakaia:app` builds the module-level app
  with default `ServerOptions()`, so a constructor argument alone could never
  reach it. While off the path is not routed at all and answers `404` like any
  other unknown path — deliberately not `403`, which would confirm that the
  endpoint exists. Nothing needs the flag today: the upstream conformance suite
  never calls the endpoint, so `conformance/run.sh` does not set it and the
  baseline in `conformance/expected-failures.txt` is unchanged.
  Six of `InjectedFault`'s ten fields were also stored and never read —
  `delayMs`, `dropConnection`, `truncateBodyBytes`, `corruptBody`, `jitterMs`
  and `injectSseEvent` — so a caller asking for a 200ms delay got no delay and
  no error either. They are gone; `count`, `status`, `retryAfter` and `method`
  are the four that ever did anything.

- **A handler registered somewhere other than where it is defined comes back
  from a restart** (#117). `rehydrate()` restores registrations by re-importing
  modules and letting their `@register_handler` decorators run again, and it
  worked out which modules to import by chopping the last segment off the
  function's dotted path. That assumed the decorator ran in the module the
  function was defined in. Binding a dependency with
  `functools.partial(fn, **deps)` — the documented way to do it — breaks that
  assumption by design: the partial is built in your app's `handlers.py` while
  `fn` lives in a shared module, so rakaia imported the shared module, no
  decorator ran, and the handler was simply absent after a restart with nothing
  logged. The same line mis-derived a handler defined as a method, whose
  qualname `pkg.mod.Class.method` chopped down to the *class*. A registration
  now records `registered_in` — the module of the frame that registered it —
  and that is what `rehydrate()` imports; `dotted_path` keeps meaning "where the
  logic is" for drift reporting. Meta-streams written before the field existed
  fall back to the old derivation, which is correct for exactly the cases that
  used to work, so upgrading does not re-append an existing log.
- **The dashboard views refuse an offset the durable store never issued** (#122).
  Two Django views parsed a client-supplied offset with bare `int()`, outside
  any store's ownership check: `after_offset` on the JSON events endpoint, and
  the `Last-Event-ID` header the browser sends when an `EventSource` reconnects.
  Python reads `_` as a digit separator, so the in-memory store's compound
  `{seq}_{byte}` offset — `int("0_5")` is `5` — resolved to an unrelated
  position: the JSON API returned the wrong window with a `200`, and the SSE
  endpoint resumed in the wrong place. An offset that did not parse at all fell
  into `except ValueError: 0` and silently replayed the entire stream to a
  client that believed it was resuming. Both now parse through the durable
  store's own strict check and answer `400`; failing a connection is visible,
  and neither wrong answer was.

  That check has moved to `django_rakaia.offsets` alongside `format_offset`,
  which also settles a layering inversion: `Stream.current_offset` used to
  import `format_offset` back out of the store module for its own property, and
  duplicated `DjangoStreamStore.get_current_offset`'s watermark query verbatim.
  The store now delegates to the model property; all it adds is the expiry
  check and the absent-stream `None`.
- **A closed stream answers the same way on both stores, whichever append door
  you use** (#119). `append_with_producer` on the durable store ran its own
  admission sequence — producer fencing *before* the closed check, and never
  reading who closed the stream. A producer whose sequence had also drifted was
  told about the gap instead of being told the stream was closed, and a producer
  retrying its own closing append was never recognised as a duplicate; the
  in-memory store got both right. Both doors on both stores now ask
  `rakaia.append_decision`, the one shared admission sequence, and the shared
  store contract drives the combination that was missing, which is why the drift
  had gone unseen. A refusal on a closed stream now always carries a producer
  result — `ProducerDuplicate` for a retry of the closing tuple, otherwise
  `ProducerStreamClosed` — which is the same 409 (or 204) on the wire as before,
  since the server already synthesised the closed result when the store gave it
  nothing.


- **A handler can take an injected dependency without losing drift detection.**
  A stage-0 handler is called `fn(event)`, so a dependency had nowhere to go, and
  both routes out were broken. `functools.partial` was rejected outright by
  `hash_function_source` — with a message claiming the handler was not in an
  importable source file, which was untrue — pushing callers to a closure
  factory, which was accepted and silently harmful: its `dotted_path` carries
  `<locals>` so `rehydrate()` cannot restore it, and its `source_hash` covers the
  four-line wrapper rather than the function holding the logic. Rewriting the
  wrapped function entirely produced an **identical hash**, so drift detection —
  the feature that exists to catch exactly that edit — was blind, with the
  library reporting success throughout. `partial` is now unwrapped for both, and
  a *persisting* registry warns when a registration is not importable. Found in
  the first production consumer, which had four handlers in this state and a
  comment explaining why it had chosen the closure.


- **The two rebuild guards compose in either nesting order** (#101).
  `assert_no_live_writes` counts rows on the alias `deny_database_access`
  forbids reading, so nesting them the "wrong" way round made the closing
  `COUNT(*)` trip the read guard — and the `AmbientDatabaseAccess` it raised
  said *"replay touched the 'default' database directly"*, blaming the rebuild
  for a query the guard itself issued. In a tool whose only job is to say where
  a leak is, that sends the reader after one that does not exist. The guard now
  suspends rakaia's own deny wrappers while taking its counts — checking for a
  leak is bookkeeping, not the rebuild reading live data. A consumer's own
  `execute_wrapper` is left armed, and a genuine leak is still caught in either
  order.

- **`fold_events` no longer defaults to another project's vocabulary** (#100).
  `SCRATCH_PATH` was `"produce/submission"` — domain language from the first
  consumer, sitting in the generic Django integration. The value is arbitrary
  (the store is in-memory and discarded per call) but *load-bearing*, because a
  registry's `event_match` has to name it, so every other consumer was
  registering handlers against a stranger's stream naming. It is now
  `"_scratch/fold"`, namespaced so it cannot collide with a consumer's paths,
  and the docstrings say plainly that the value is arbitrary but must match
  `event_match`.

- **A payload timestamp now compares equal to the column it was encoded from**
  (#83). `canonical_value` had no temporal normalizer, so a `DateTimeField`
  projection reported a difference on every replay and never stopped: the event
  encoder truncates a datetime to **milliseconds** while the database stores
  microseconds, so a stored `…05.123456` never equalled the log's `…05.123`. A
  `DateField` was worse — its payload is the string `"2026-01-02"` and the
  column reads back as a `date`, which are never equal at all. Because
  `canonical_value` is shared with `DjangoExecutor(skip_unchanged=True)`, this
  also meant every replay re-`UPDATE`d every row carrying a timestamp, churning
  `auto_now` fields, `post_save` receivers and replication for a value that had
  not changed.

  `normalize_temporal` joins `DEFAULT_NORMALIZERS`, covering `DateTimeField`,
  `DateField` and `TimeField`. **Both sides truncate to milliseconds** —
  parsing the payload alone is not enough, since a parsed `…05.123` still would
  not equal a stored `…05.123456`. The accepted cost is that a genuine
  sub-millisecond change reads as unchanged; sub-millisecond precision cannot
  survive the log in the first place. It is a comparison device only: the column
  keeps its full precision. Note `DateTimeField` subclasses `DateField` in
  Django, so the checks are ordered — otherwise every timestamp would be
  truncated to its calendar date.

- **`RAKAIA_STORE` no longer fails open.** `get_store()` returned the
  *in-memory* store for any backend string that wasn't exactly `"durable"`, so a
  one-character typo (`"durrable"`, a stray space from a `.env` file, `"Durable"`)
  selected a process-local dict while the deployment believed it was durable:
  appends succeeded, nothing warned, and the entire event log vanished on the
  next restart. An unknown backend now raises `ImproperlyConfigured` naming the
  valid choices, and a refused backend is not cached, so correcting the setting
  works without a restart. A new system check reports the same problem at
  startup (`rakaia.E001`) rather than on the first append — which in a worker
  process could be hours in — and `"memory"` with `DEBUG = False` warns
  (`rakaia.W001`). ADR 0002 named this gap ("`RAKAIA_STORE` swaps stores by
  string with no interface check"); the first production consumer had written
  its own check downstream to catch it.

- **A verification sweep no longer certifies a population of zero.**
  `diff_effects_against_rows(...).ok` answers "did anything disagree?", which is
  vacuously `True` when nothing was compared — so an empty effect list reported
  a clean bill of health with nothing behind it. The ways that happens are all
  ordinary: a store on the wrong backend, a replay over a renamed stream path,
  an `event_match` filter that stopped matching, a registry that failed to
  autodiscover. `DiffReport` now carries a three-state `verdict`
  (`GREEN`/`RED`/`VACUOUS`) plus `compared` and `certified`, and
  `raise_if_diff()` raises the new `VacuousVerification` rather than passing.
  Failures are checked **before** vacuity, so a real failure is never hidden
  behind "empty"; pass `allow_empty=True` where a zero population is genuinely
  expected. `ok` keeps its original meaning, so existing callers are unaffected.
  Upstreamed from the first production consumer, which named this **the vacuous
  green** and had built the same guard downstream.
  → [`docs/projection-cookbook.md`](docs/projection-cookbook.md)

- **`@stream_model` now records the ambient envelope.** The decorator wrote
  `StreamEvent` rows directly rather than through a store, so `metadata` was
  always `{}` and `event_ts` always `NULL` — on the most-used append path in the
  Django integration. Two consequences: `ProvenanceMiddleware`, which exists to
  stamp actor and URL onto envelopes, could not reach the appends it was built
  for, and `history.envelope_actor` silently fell back to the payload's owner FK,
  answering "who owns this" in place of "who saved this". `event_ts` being NULL
  also forced `merge_replay` onto transport time, the ordering trap ADR 0002
  item 5 closed. The decorator now calls `merge_provenance` and sets `event_ts`
  exactly as both stores do; a fan-out to several streams shares one envelope,
  since it is one event. Appends outside a `provenance()` block are unchanged.

- **A bulk append now reaches live subscribers** (#82). `append_many` persists
  with `bulk_create`, which does not fire `post_save` — and on the durable store
  publication *was* a `post_save` receiver on `StreamEntry`, so every bulk append
  was silently invisible to SSE subscribers. The docstring's promise that it is
  "semantically identical to calling `append` once per item" was true of the rows
  written and false of the subscribers reached; nothing caught it because that
  semantic was never in the interface. The wire frame now has a single definition
  (`channels_signals.broadcast_entries`) which both the receiver and the store
  call, and `DjangoStreamStore` publishes its own appends rather than relying on
  a signal that its own write strategy bypasses. Restoring the signal by saving
  rows one at a time would have undone the reason `append_many` exists.

- **`append` now honours producer options on both stores.** `StreamStore.append`
  validated producer epoch/seq inline and recognised the idempotent
  close-duplicate; `DjangoStreamStore.append` ignored `options.producer_id`
  entirely — while its docstring claimed "outcomes, all now matching the
  in-memory store". Nothing caught it because every producer test routed through
  `append_with_producer`, but `WritableStore.append` is public and its
  `AppendOptions` carries those fields, so a consumer calling it directly got
  adapter-dependent behaviour.

  The whole admission sequence — closed → content-type → producer fencing →
  Stream-Seq — now lives in one pure module, `rakaia.append_decision`, which both
  stores ask. The ordering is the subtle part and was previously encoded only as
  the order of if-statements in two separate methods: fencing runs **before**
  Stream-Seq, because a retried append carries the same `Stream-Seq` it did the
  first time, so checking Stream-Seq first would raise `SequenceConflict` on
  exactly the retry that fencing exists to absorb. Seven new cases in
  `tests/server_store_contract.py` hold both stores to the same verdicts, and the
  rules themselves are now unit-testable as a table with no store, no database
  and no async.

- **A broken demo now fails instead of printing ✗ and exiting 0.** Seven checks
  across three examples computed a verdict, styled it red on failure, wrote it to
  stdout — and returned success. `just demo` reported a clean run on a library
  that had stopped upholding the guarantee the demo exists to show. Every check
  now raises `CommandError`, so "it ran" and "it was right" are the same
  outcome. A new `just demos` runs all eleven demos, and CI runs it: `examples/`
  was outside `testpaths` *and* outside `ruff check src/ tests/`, so nothing
  there was executed or linted by CI at all — which is how it drifted far enough
  to need a repair pass. `ruff` now covers `examples/` too.

- **`StreamServerStore.get` is typed, and the contract asserts it.** It was
  declared `-> Any`, and the conformance suite only checked `hasattr` for the six
  fields a server reads — which a backend's own row object satisfies too. So when
  `DjangoStreamStore.get` changed from returning its ORM `Stream` row to a
  `rakaia.types.Stream` metadata snapshot, nothing noticed, and the first
  downstream consumer broke on it. The snapshot is the right shape (a protocol
  server is async and reads these fields outside the `run_sync` bridge, so
  anything lazy would fail there); the mistake was that nothing said so. `get` is
  now `-> Stream | None` and two contract cases assert the type and its inertness
  on both backends. A new [`UPGRADING.md`](UPGRADING.md) documents this and the
  other breaks since `5e4a6e3`, with the exact edits.

- **A store now refuses an offset it did not issue.** Both stores accepted the
  other's offset format and resolved it to an unrelated position instead of
  failing: `int("0_5")` is `5` in Python, so the durable store read the wrong
  window, while the in-memory store's lexicographic comparison put a plain
  integer above every offset it emits, so a resume returned nothing and
  reported the client up to date. Either way a resume silently skipped
  messages. Both now raise `InvalidOffset` (400). `VALID_OFFSET_PATTERN` cannot
  make this call — offsets are opaque, not uniform (§6), so only the issuing
  store knows its own.

- **A non-dict event payload crashed the channel-layer signal.** `post_save` on
  `StreamEvent` called `.get()` on `data` unconditionally, so an append
  carrying a JSON array, string or number raised `AttributeError` — failing the
  append *after* the write had landed.
- **The offset pattern rejected the durable store's own offsets.**
  `VALID_OFFSET_PATTERN` accepted only the in-memory store's compound
  `{seq}_{byte}` form, so once the durable store backed the protocol server
  every resume read (`GET ?offset=…`) 400'd on an offset the server had just
  issued. It now accepts a plain integer too. The protocol makes offsets opaque,
  not identically formatted (§6), so this is a syntactic guard against junk in a
  URL and nothing more — deciding whether a token is *this* store's offset is
  the store's job, and each now raises `InvalidOffset` for the other's (400)
  rather than reading from whatever position it parses to.

- **Channel group names broke on any stream id containing a slash.** The
  sanitizer replaced colons only, which sufficed while ids looked like
  `user:1:projects`; a protocol path is `/orders`, and the slash raised
  `TypeError` from inside `post_save` — an append over HTTP failed at the
  broadcast, after the write had landed. Anything outside the channel layer's
  allowed set is now replaced, and over-long names are truncated.

- **`Stream-Seq` is an opaque string, compared byte-wise**
  ([#137](https://github.com/joshbrooks/rakaia/issues/137)). Rakaia spent part
  of this cycle parsing the header as a decimal integer, comparing it
  numerically, and returning `400 Bad Request` for anything that was not one.
  The protocol specifies none of that: `Stream-Seq` values are opaque strings
  that **MUST** compare using simple byte-wise lexicographic ordering, so any
  value is well-formed and a ULID is as valid as a digit string.

  **If you send unpadded decimals, pad them.** Byte-wise, `"10"` sorts below
  `"9"`, so `Stream-Seq: 10` after `9` is a `409 Conflict` — correctly. Send
  `"09"` then `"10"`, at whatever fixed width your writer will reach; rakaia's
  own offsets zero-pad for exactly this reason. Nothing else in the header's
  behaviour changed, and a writer already padding or using a ULID is unaffected.

  Seven conformance tests were failing on the numeric comparison. They pass now,
  leaving the stream-forking family as the only known gap.

- **`@stream_model` no longer appends phantom events for fixture loads** (#80).
  `handle_post_save` now honours Django's `raw` kwarg, so `manage.py loaddata`
  and `serialized_rollback=True` test restores no longer write one bogus
  `create`/`update` event per fixture row (multiplying on every restore), and
  can no longer crash mid-`loaddata` on a raw instance whose foreign-key rows
  are not loaded yet.

- **Event payloads are JSON-encoded end to end** (#80). A payload containing a
  `UUID`, `datetime`, or `Decimal` used to raise `TypeError` at insert time —
  from inside the consumer's `post_save`, i.e. crashing the very save being
  audited — forcing every transformer to pre-stringify. `StreamEvent.data` and
  `.metadata` now use `DjangoJSONEncoder`, and `create_stream_event` encodes the
  payload before the insert so the in-memory event carries the same primitives
  the row does — the SSE fan-out broadcasts that in-memory object, and a raw
  `UUID` there fails just as hard (msgpack under `channels_redis`, `json.dumps`
  under the SSE view). Consumers can now hand model field values straight
  through. Python-side only: the accompanying migration (`0006`) is a no-op on
  the schema.

- **Channels SSE receivers honour `raw`** (#80). `handle_stream_event_created`
  and `handle_stream_entry_created` no longer broadcast phantom frames for rows
  restored by `loaddata`/`serialized_rollback`, nor dereference `instance.stream`
  / `instance.event` mid-load when those parent rows are not restored yet.

### Removed

- **BREAKING — `django_rakaia.protocol_views` is gone.** It was a second,
  partial implementation of the Durable Streams protocol that did not use
  `DjangoStreamStore`, and it disagreed with the real one on nearly everything
  the protocol specifies: it routed by verb-in-path (`/streams/x/append`)
  rather than by HTTP method, returned newline-delimited JSON rather than a JSON
  array, dropped the envelope, and had no producer fencing, close, TTL,
  long-poll, ETag or CORS at all. It also carried two live defects — a
  handler-issued offset passed validation and then silently read the wrong
  window, and `?offset=now` returned the entire stream instead of nothing.

  Serve the protocol over the database by mounting `rakaia.create_app` — the
  same implementation the standalone server runs — via
  `django_rakaia.integration.get_asgi_app()` in `asgi.py`. It is an ASGI app,
  not a Django view, so it does not go in `urls.py`.
  → [`docs/django-integration.md`](docs/django-integration.md#protocol-http-api).

### Removed

- **The `Translatable` demo has left the library.** `django_rakaia` shipped a
  translations model and manager, an admin, an HTMX dashboard, JSON endpoints, a
  translations SSE feed and three templates. That is demo domain, not library
  surface — its `langcode` choices were hard-coded to `tet`/`pt`/`id` — and
  because the model sat in `0001_initial`, **every** consumer got a
  `django_rakaia_translatable` table whether they used it or not. It has moved
  to `examples/polyglot`, which was the only thing that ever used it (and whose
  own `signals.py` already carried the argument: *"we don't decorate the
  library's `Translatable` model itself — that would push demo concerns into the
  library"*).

  Migration `0008` **drops the table**; dump it first if you have rows.
  [`UPGRADING.md`](UPGRADING.md) carries the model definition to paste into your
  own app, and the removed URL list. The stream dashboard, the stream SSE
  endpoint and everything else under `/streams/` are unaffected — nothing in the
  core imported anything from the translations feature. One incidental routing
  change: a stream literally named `translations` now resolves to the stream
  detail page.

- **Three helpers nobody was using are gone.** All three were added after
  `0.1.0` and never appeared in a tagged release, so **no upgrade note is
  needed** and no released code can break: there is nothing to migrate from.

  - `send_sse_event` — an internal helper for writing a Server-Sent Event that
    nothing in the library ever called. It was also the unsafe twin of the code
    the protocol server actually uses: the real one normalises carriage returns
    so a payload cannot forge an event boundary, and this copy did not.
  - `dispatch_external` — routed the "external" effects rakaia deliberately
    never applies (email, webhooks) to per-kind handlers. Its own documentation
    described the alternative: a two-line loop in your own code. The
    `multi_owner` example now writes that loop.
  - `recover_peak_snapshot` — recovered a record's most complete historical
    snapshot after a legacy blank save. Once the audit rows exist this is a
    one-line scan over them, and each application wants a slightly different
    version, so the `partisipa_history` example keeps its own — as it always
    did.

  `check_disjoint_defaults`, in the same module as one of these, stays: it runs
  on every effect apply.

### Changed

- **BREAKING — `DjangoStreamStore.append` and `.append_many` return
  `AppendResult`,** not the `StreamEntry` row (and a list of them). This is what
  lets one protocol server implementation run on either store. The message is at
  `result.message`; a closed stream reports `result.stream_closed` instead of
  writing. Reach for the ORM rows via `read()` or the models directly.

- **BREAKING — `DjangoStreamStore.create` validates its configuration.** It
  records `content_type` / `ttl_seconds` / `expires_at` / `closed`, so a
  re-`create` with a *different* configuration now raises `StreamConfigConflict`
  where it previously ignored the mismatch silently. Re-creating with matching
  configuration is still idempotent.

  Both changes need the accompanying migration (`0007`), which adds the
  lifecycle columns to `Stream` and the `StreamProducer` table.

- **BREAKING — `AppendOptions.seq` and `Stream.last_seq` are `str | None`,** and
  the durable `Stream.last_seq` column is text rather than an integer. See the
  `Stream-Seq` entry under Fixed. Needs migration `0009`, which widens the
  column; the values it held were decimal digits and survive unchanged.

- **BREAKING — `StreamServerStore` requires `run_sync`.** The protocol server
  is async but most of the store surface is synchronous, and how that sync work
  runs is the store's business: the in-memory store calls straight through,
  while `DjangoStreamStore` hands it to a thread (the ORM refuses async-context
  access). The server now routes every sync store call through
  `store.run_sync(fn, *args)`, so a third-party `StreamServerStore`
  implementation must provide it — subclassing either shipped store, or
  defining the one-line pass-through, satisfies the contract.

- **`@stream_model` takes `on_delete=` and `delete_to_dataclass=`** (#80), for
  soft-delete models. Under `pgtrigger.SoftDelete` a `DELETE` becomes `UPDATE
  is_active=false` and the row survives, but Django still fires `post_delete` —
  so the stream recorded a hard delete that never happened, with a stale
  pre-delete payload. Use `on_delete="update"` to emit the update that actually
  occurred, with `delete_to_dataclass=` supplying the post-delete payload — the
  trigger performs the flip inside the database, so `post_delete` is the *only*
  signal Django fires and it is the one place the soft delete can be caught.
  `on_delete=None` registers no `post_delete` receiver at all, for models that
  soft-delete in Python or whose deletes are not worth streaming. The default
  stays `on_delete="delete"`. →
  [`docs/django-integration.md`](docs/django-integration.md).

- **`skip_unchanged` compares through the field's canonical form, not raw `!=`**
  (P4). The executor's opt-in skip path now normalises both the stored value and
  the effect's `defaults` via the shared `canonical_value` (the same UUID/Decimal
  normalizer `diff_effects_against_rows` uses), so a value the column would round
  or re-type — a JSON `float` for a `DecimalField`, a UUID string for a
  `UUIDField` — is no longer counted as a change. Without this, replaying such a
  log rewrote the row on every pass, defeating the optimisation. With the default
  normalizers, "unchanged" now means the same thing in the migration diff and on
  the write path. (The skip path always uses `DEFAULT_NORMALIZERS`; a
  `diff_effects_against_rows` call given a *custom* `normalizers=` set is on its
  own — `DjangoExecutor` has no hook to match it.)

### Spikes / prototypes

Exploratory examples validating specific adoption stories (not production APIs):

- Streams-native audit log to retire `pghistory` (#12) —
  [`examples/partisipa_history`](examples/partisipa_history/) (`just partisipa-history-demo`).
- Staged replay for late-arriving cross-form links (#8) —
  [`examples/partisipa_staged`](examples/partisipa_staged/) (`just partisipa-demo`).
- Close-precondition state machine / guarded transition (#13) —
  [`examples/partisipa_close`](examples/partisipa_close/) (`just partisipa-close-demo`).
- Multi-stream merge replay across SF/TF/FF pipelines (#14) —
  [`examples/partisipa_merge`](examples/partisipa_merge/) (`just partisipa-merge-demo`).
- Tree-reconcile for unbounded nested repeaters (#16) —
  [`examples/partisipa_repeaters`](examples/partisipa_repeaters/) (`just partisipa-tree-demo`).

## [0.1.0]

- Initial Durable Streams protocol server (zero-dependency ASGI app) and the
  `django_rakaia` integration: normalized stream models, the `@stream_model`
  decorator, Channels-based SSE broadcasting, and the admin interface.
  → [`examples/chat`](examples/chat/).
