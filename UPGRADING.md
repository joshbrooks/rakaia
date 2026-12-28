---
icon: lucide/arrow-up-circle
---

# Upgrading

Breaking changes, and what to do about each, organised by the release that
carries them. Find the releases you are crossing and apply their changes in
order.

If you pin rakaia to a git revision rather than a version — which every consumer
did before `0.2.0`, since `0.1.0` predates nearly everything here — each section
below also names the revision the change landed in, so you can work out which
ones you are crossing.

---

# 0.17.1

## The protocol server creates through `get_or_create`

On a store that has `get_or_create`, which the Django and file stores and
`StampedOffsetStore` now do, a `PUT` calls it and no longer calls `create`. If you subclass one of them and override
`create`, your override stops running for a client's `PUT`, and nothing says so: override
`get_or_create` as well. Calls to `create` from Python are unchanged, and so is a store
of your own without `get_or_create`.

---

# 0.17.0

## A store you wrote yourself must fill `AppendResult.messages`

The protocol server's store contract (`ServerStoreContract`) now checks that each
append's result lists every message it stored, oldest first, and an empty tuple when
nothing was written. A store that only sets `message` fails that one test. Build the
result as `AppendResult(message=stored[-1] if stored else None, messages=tuple(stored),
...)`; [Write your own store](docs/write-your-own-store.md) shows it. Nothing else
changes for such a store, and nothing changes for a caller of the three built-in ones.

## A misspelt `on_error` or `on_drift` now raises

`consume`, `Consumer.run` and the Django consumer raise `ValueError` for an `on_error`
that is not `"skip"` or `"halt"`; anything else used to act as `"skip"`. The replay
functions do the same for an `on_drift` that is not `"warn"` or `"raise"`; anything else
used to act as `"warn"`. If yours now raises, correct the spelling. A consumer that ran
with a misspelt `"halt"` may have passed over events: look for `failed` records in its
outcome store.

An `upsert` function given to `apply_effects` must return `"created"`, `"written"` or
`"skipped"`, as text or as an `UpsertOutcome`.

## The fixed choices are enums, not `Literal` types

`PollStatus`, `OnErrorPolicy`, `OnDriftPolicy` and `UpsertOutcome` are `StrEnum`s, and so
is `OrderFinding.kind`. Comparing with plain text, printing and JSON are unchanged, but
code that insists on an exact `str` needs `str(status)`: putting a poll status into the
`params` or `reasons` of an `Outcome` raises without it, and so does PyYAML's
`safe_dump`. `repr()` now shows the member, and `typing.get_args(PollStatus)` is empty, so
use `list(PollStatus)`. A type checker rejects plain text where one is the declared type
of your own variable or argument.

## `Outcome.stage` and `Outcome.status` hold enums

Building an `Outcome` with plain text still works when it runs, and stored outcomes need no
change. A type checker now asks for `Stage.PROJECT` rather than `"project"`, and
`OutcomeStatus.FAILED` rather than `"failed"`. Comparing with plain text still works; use
`str(outcome.status)` where an exact `str` is needed.

`typing.get_args(OutcomeStatus)` and `typing.get_args(Stage)` are now empty, so a list of
choices built from them would be too: use `list(OutcomeStatus)`. For a type checker to see
that a `match` covers every status, match the members, as in `case OutcomeStatus.FAILED`.
`repr(outcome)` shows the members.

## A type checker asks for `Offset` where a stream position goes

`Offset` is plain text with a name, and nothing changes when the code runs. A type checker
reports plain text passed as a position; code without annotations is not checked and will
not be told. Wrap the text once, where it enters your code, as in `Offset(row.position)`.

- This applies to `read`, `peek`, `seq_of`, `poll`, `consume(cursor=...)`,
  `commit_cursor`, `commit` on a cursor store, and building a `StreamMessage`, `Stream` or
  `CloseResult`.
- The offsets on messages, polls and rakaia's own stores are `Offset` already. These are
  still `str` and need wrapping: `Outcome.offset`, `ConsumerCursor.offset`, and what you get
  through a protocol type such as `CursorStore`.
- A store or `commit` function of your own that declares `offset: str`, or returns a plain
  pair from `read`, still fits rakaia's protocols. A subclass of one of rakaia's stores
  that overrides `read` must be declared to return `ReadPage`.
- A protocol or callback type of your own that rakaia's objects have to fit, such as
  `Callable[[str, str, str], None]` for `commit_cursor`, needs `Offset` too.

## A type checker may report calls it used to let through

Several public signatures accepted or returned anything and now name a type. Nothing changes at runtime,
so there is nothing to do unless you run mypy or pyright over code that calls these:

- `append_if_changed` takes a `WritableStore`, and `materialize_history` a
  `ReadableStore`. A test double with only `append` still works but needs a cast.
- `fold_events` and `materialize_history` take an `Executor` or `None`, and an
  executor's `apply` must accept any iterable of effects, not only a list.
- A store's `run_sync` returns what the call returns, and checks its arguments.
- `create` on the store protocols returns `object`. If you used its result, annotate
  the concrete store, or call `get(path)`, which `StreamServerStore` has.
- `create_app` and `get_asgi_app` return an ASGI application type.
- A handler or reducer that returns something other than a `HandlerResult` (an effect,
  an iterable of effects, or `None`) is reported where it is registered. So is a correct
  one annotated with something wider, such as `object` or `RowEffect`: annotate it
  `Effect`, or `AnyEffect` if it can return an `ExternalEffect`.
- A decorated handler keeps its own return type, where calling it used to give `Any`. A
  test that reads `handler(event).lookup` from one declared `-> Effect | None` must check
  for `None` first, or declare the exact effect it returns.
- Calling `fn` on a `HandlerVersion` or `ReducerVersion` gives a `HandlerResult`, which
  may be one effect, several or `None`; check which before looping over it.

---

# 0.16.0

## `LONG_POLL_TIMEOUT` now takes effect when set late

The variable used to be read once, when rakaia's protocol server module first loaded,
so setting it later did nothing and the wait stayed at 3 seconds. It is now read when
the server's options are built. A process that set it late, perhaps without noticing,
now gets the wait it asked for, and one that set it to something other than a number
now fails at startup instead of quietly keeping 3 seconds.

`RAKAIA_LONG_POLL_TIMEOUT`, as an environment variable, now wins over
`LONG_POLL_TIMEOUT`. Under Django the setting of that name wins over both, when
`get_asgi_app()` is called without `options`.

## A `PlannedWrite` is built with an `envelope`

`PlannedWrite` holds its label, metadata, event time, tags and correlation id as one
`Envelope`. Reading `write.label`, `write.tags` and the rest works as before. Building
one yourself with those keywords (`PlannedWrite(payloads, label=...)`) now raises
`TypeError`; pass `envelope=Envelope(label=...)` instead. Only a store that plans its own
writes builds one, and the planners in `rakaia.append_decision` build them for every store in this
package.

## A bad event from the latest-row or history builder is `UndecodableEventError`

`project_latest` and `history_effects` raised `json.JSONDecodeError` on an event that
was not JSON, and `UnicodeDecodeError` on one that was not UTF-8. They now raise `rakaia.UndecodableEventError`, which names the event's
offset. Both are `ValueError`s, so `except ValueError` still catches it; an
`except json.JSONDecodeError` or `except UnicodeDecodeError` around either call no
longer does.

## A store that forwards through `__getattr__` loses its optional abilities

rakaia now asks whether a store can report a stream's stamp, take one, list its
streams or report its head through contracts (`ReportsGeneration`,
`AdoptsGeneration`, `ListsStreams`, `CursorStore`) checked with `isinstance`, where it
used to look the method up by name. `isinstance` does not see methods a
`__getattr__` supplies, so a wrapper that forwards to another store that way now
reads as a store without them. Most places fail quietly: a consumer stops noticing a
replaced stream, and a migration reports the head as not kept. Two raise `TypeError`:
`StampedOffsetStore(...)` and `migrate_all`. A cursor store needs both
`load_generation` and `commit_generation` now; one with only the first no longer has
its stamp loaded. Give such a wrapper the
methods it forwards, as real methods or as attributes set in `__init__`. A store that
defines them itself needs no change.

---

# 0.14.0

## The admin no longer deletes events, streams or entries

Every admin page this library registers, including those `register_stream_event_admin`
makes, now only shows rows, for superusers too. A project that removed events from the
admin must call the store instead (`store.delete(path, force=True)`) or run
`manage.py prune_orphan_events`.

## Django 5.2 is now the oldest supported release

rakaia now requires Django 5.2 or newer, up from 4.2, which Django itself stopped
supporting in April 2026. A project still on 4.2, 5.0 or 5.1 that pins this
release will have the install refused; one that does not pin will quietly stay on
an older rakaia. Move to Django 5.2 (the current long-term release) first. Nothing
else changes: CI now runs the Postgres suite on both 5.2 and the newest release.

---

# 0.13.1

## A server that skips the project's access check now refuses to start

If your Django settings set `RAKAIA_AUTHORIZE` and you build the streams server with
`rakaia.create_app(...)`, or call `get_asgi_app(options=ServerOptions(...))` without
an `authorize`, startup now raises `RuntimeError`. That server was serving every
request unchecked: `create_app` reads no Django settings, and passing `options` to
`get_asgi_app` replaces all of them.

Build it with `get_asgi_app()` (optionally with `store=` or `reshape_events=`), which
applies `RAKAIA_AUTHORIZE` and the other `RAKAIA_*` settings. If you pass your own
`options`, include `authorize=`. A server that really should allow every request
passes `authorize=lambda scope, action: None` (#401).

---

# 0.13.0

## An idle live connection no longer keeps a stream's TTL alive

A stream created with `Stream-TTL` used to have its window extended every few
seconds by any SSE connection waiting on it, because each keep-alive read the
stream. A keep-alive now only looks the stream up, the way a waiting long-poll
always has, so the window moves when a connection opens, when a reader is sent
messages, and when a client reads or appends, but not while a connection waits. A stream that nothing writes to and that only idle live
connections watch now expires on time. If you relied on that, give the stream a
longer TTL, or no TTL, rather than relying on readers (#395).

---

# 0.11.0

## The store protocols say what they return

If you wrote your own store and type-check it, `append` must now be annotated as
returning `rakaia.AppendResult`, `append_many` as `list[AppendResult]` and
`close_stream` as `CloseResult | None`; the protocols declared `Any` before, so a
store that returned something else type-checked and now does not. Nothing changes
at runtime, and the stores in this package already returned these types.
`create` is unchanged.

`django_rakaia.get_store()` is now declared as returning
`rakaia.StreamServerStore` rather than `Any`. Code that calls a method only one
store has on what `get_store()` returns still runs, and now fails type checking
until it narrows the type first.

`RAKAIA_STORE` now also takes the dotted import path of a store. Changing it, to
a path or from one, still moves no data: the new store starts with whatever it
already holds.

## The contract suites moved out of `tests/`

`tests/store_contract.py`, `server_store_contract.py`, `executor_contract.py`,
`outcome_store_contract.py` and `projection_reader_contract.py` are now
`rakaia.testing.<same name>`, in the wheel as well as the sdist. Anything that
imported them from a checkout or an unpacked sdist as `tests.store_contract` (and so
on) fails with `ModuleNotFoundError`: change it to `from rakaia.testing.store_contract
import StoreContract`. The suites themselves are unchanged, and pytest is still not
installed for you.

---

# 0.10.0

## The file store refuses a different `segment_size`

`JsonlStreamStore` now writes its `segment_size` into each stream's `meta.json`
and raises `SegmentSizeMismatch`, naming both values, when you open a stream with
another one. Before, it quietly wrote new events into segments that were already
full, which broke read order and made a resume skip events. Open existing data
with the size it was written with; a stream whose `meta.json` predates this takes
the size its segment filenames show. One still in its first segment shows none, so
it is opened with the size you pass only if every entry already fits that size's
first segment, and otherwise refused as written with a larger size: open it with the
size it was written with, which was not recorded. There is no way to change the size
of a stream that has data.

## One worker at a time per consumer, and cursors only move forward

`DjangoConsumer.run` (with the database cursor store) now holds a lock on the
consumer's cursor row for the whole pass, so a second worker with the same consumer
name waits for the first, and each `apply` runs in its own savepoint on the cursor
store's database. A pass is now one transaction over the whole backlog, with no
limit ([#297](https://github.com/joshbrooks/rakaia/issues/297)): a big first run or
catch-up holds the lock throughout, and a crash or a lost connection before it
commits loses that pass's progress, where before each event committed as it went.
A lost connection raises out of `run` instead of returning a `transient` result,
and the next run retries. Nothing else changes for one worker: the pass's cursor and
same-database outcomes land together or not at all, and a `ConsumerCursor` row
exists, with an empty `offset`, as soon as a pass starts (`load_cursor` still
returns `None` for it). `commit_cursor` now raises `CursorMovedBackwards` for an
offset behind the saved one; to start a consumer over, delete its `ConsumerCursor`
row as before. The lock is real on Postgres only; on SQLite the pass's first write
takes the database-wide write lock until the pass ends.

## `prune_outcomes` keeps each event's latest record

If you run `manage.py prune_outcomes`, the outcome table no longer shrinks to
nothing: for every consumer, stream and subject the latest record stays however
old it is, because a subject with no record reads as an event that succeeded.
Nothing raises and no signature changes, but the same `--older-than-days` now
deletes fewer rows, and `--dry-run` counts them the same way. To drop a kept
record, delete that row yourself, knowing the event will then read as succeeded.

## Handler fingerprints now follow helpers and constants

A handler's drift fingerprint used to cover only the handler's own text, so
editing a helper it calls or a constant it reads went unnoticed. It now covers
the plain functions the handler calls, the values of the constants it reads
(globals, closure variables, default arguments) and the source of dataclasses,
enums and named tuples you defined. **Expect new warnings on upgrade:** a handler
that also reaches something that cannot be fingerprinted (a mutable global such
as a list or dict, a module that is not part of the standard library or an
installed package, a class that is not a dataclass, an `import` or `eval` inside
the body) now logs an `ImpureHandlerWarning` at registration, naming each thing.
Fix it by making the constant a plain value, the helper a plain function, or
passing the dependency in with `functools.partial`; there is no silencing it
short of that, apart from Python's own `warnings` filters. Set
`RAKAIA_STRICT_HANDLER_FINGERPRINTS = True` (a Django setting, or the environment
variable for core) to make it an error now; a later release will make that the
default.

Fingerprints now begin `v2:`. A fingerprint recorded by an older release is
treated as unknown, not as drift: it is re-recorded the first time the handler
registers, and drift is measured from that record onwards. An edit made *between*
your last old-format registration and the upgrade is therefore not caught. A
comment-only edit still counts as a change, as before, since the fingerprint
hashes source text rather than bytecode.

## Python 3.13 is now the minimum

rakaia now requires Python 3.13 or newer. On an older Python nothing fails
loudly: pip quietly resolves the last release that still allowed it, `0.9.x`,
so an unpinned install looks like an upgrade that did nothing. Move to 3.13
before taking this release.

## A rebuild check that used to certify can now fail

`rebuild_and_verify` now compares the rebuilt table with the live table over every
model in `live_models`, in both directions, instead of checking each write against the
live row. A rebuild that passed only because nobody looked for extra or deleted live
rows will now come back red, naming the model, key and side (`only in the live table`,
`only in the rebuilt table`) -- that is the check working. Columns the database fills in
itself (`auto_now`, `auto_now_add`) are not compared; a column that legitimately differs
between a rebuild and production needs a normalizer.

Two consequences to check before you rely on it. A model you list in `live_models`
that no effect writes now fails if it has live rows, because those are rows the log
never produced: leave out any table the log does not own. And a row is matched by
the lookup fields its upsert uses (a model with no upsert is matched by primary key),
and rows that share those fields are counted: a different number on each side fails,
and equal numbers are compared as a set.

## Replay can now report drift that used to pass in silence

A handler edited between two process starts is now compared with the hash it was
**first** registered with, which is read back from the registration log. A replay
that was clean before a deploy can therefore warn, or raise under
`--strict-drift`, after it. That is the check working: the old events were
projected by different code from the code that would now replay them. Either
revert the edit, or close the old range and register the new code as a new
version.

Any edit to the function's text counts, a comment or a decorator included, since
the hash covers the source as written. Close a version's range without touching
its body.

## `fold_events` needs `start_seq`

`fold_events` took no position, so it numbered each batch from 0 and always
chose the handler for the start of the stream. It now requires the keyword
`start_seq`: pass the entity stream's event count before this batch. Every call
without it raises `TypeError` until you add it. With it, a live fold chooses the
handler version a rebuild would, so a stream already past a version boundary can
now get a different version live than it did before.

## A dry run now fails where the real write would

`CollectingExecutor` used to record a batch and report nothing. It now runs the
checks the real write runs, so a replay that passed as a dry run can raise:
`EffectCollisionError` for two effects writing one column of one row,
`UnresolvedRefError` for a `Ref` no earlier effect produced, and `ValueError` for
a retire with an empty patch. That is the point, and a dry run that starts failing
was passing a batch the real write rejects. The report it returns is no longer
empty either: every upsert counts as created, and a retire that asked for a
`Transition` counts as flipping one row, so `manage.py replay --dry-run` prints a
larger `external=` than before. A dry run holds no rows, so it counts one flip per
retire however many rows match, and the figure can be above or below a real run's. Code that checked
`ApplyReport` from a `CollectingExecutor` for being zero needs updating.

`InMemoryProjections` now raises `MultipleRowsMatched` (a `RakaiaError`, with the new
reason code `multiple_rows_matched`) when an upsert's lookup
matches more than one row, where it used to update the first. A lookup that names
the natural key never does. It also reports flipped rows in key order, so integer
keys read `1, 2, 10` where they read `1, 10, 2`.

## Saving a `@stream_model` model now follows `RAKAIA_STORE`, and a closed stream refuses it

The event a model save writes used to go straight to the database tables whatever
`RAKAIA_STORE` said, and it was accepted by a closed stream. It now goes through the
configured store like any other append. If you never set `RAKAIA_STORE` you are on the
default, `"memory"`, so those events now live in the process and are gone on
restart: set `RAKAIA_STORE = "durable"` to keep them in the database, which is
where they were before. `manage.py check` now warns (`rakaia.W003`) when a
`@stream_model` model exists and the store is `"memory"`. A save whose stream is closed now raises
`rakaia.StreamClosed` (a `StreamError`) out of `save()`; inside an `atomic()` block
the row is rolled back with it, and in autocommit the row stays and only the event
is refused. `create_stream_event` returns `None` rather than a `StreamEvent` when the
store is not the durable one. With a memory or file store the event is written at
once and is not rolled back with the row, and a model that writes several streams
makes one append per stream rather than one shared event, though every stream is
checked first, so one closed stream refuses the whole save and none is written
(unless a stream is closed between that check and the writes, in which case the
streams before it have already been written).

## Set `RAKAIA_AUTHORIZE` and `RAKAIA_ALLOWED_ORIGINS` before you expose the protocol app

Nothing breaks, and nothing changes by default: the protocol server still allows
every request from every origin, and the Django mount you set up in `asgi.py`
bypasses Django's auth middleware, so `login_required` and sessions never applied
to it. Production should set both. See
[Protect the protocol app](docs/django-integration.md#protect-the-protocol-app).

## Three things that now behave differently

- **A request body over 8 MiB is refused with `413`.** Set `RAKAIA_MAX_BODY_BYTES`
  (or `ServerOptions(max_body_bytes=...)`, `None` for no limit) if you append more
  than that in one request.
- **Live SSE connections close after 60 seconds.** A client that follows the
  protocol reconnects from its last offset. A client that reopens the same URL, as
  a browser `EventSource` does, now starts again from the offset in its URL every
  minute, so a stream it tails from `offset=0` is replayed each time. Change it
  with `RAKAIA_SSE_MAX_SECONDS`, or `None` for never.
- **The dashboard's live feed (`stream_events_sse`) needs a signed-in user.** An
  anonymous request is redirected to the login page, where it used to be served.

## A consumer now stops, applying nothing, when its stream is not the one it was reading

`consume` and `Consumer.run` return status `rewound` (the log is shorter than the
cursor) or `replaced` (the stream was deleted and recreated, or expired and
recreated, since the cursor was saved) with `applied == 0` and the cursor
unchanged; `Consumed.needs_rebuild` is true for either. Before, `rewound` re-applied
the whole re-read and `replaced` was not detected at all, so a consumer that does
not look at `status` used to carry on and now makes no progress, quietly, on every
run. Check `needs_rebuild`, rebuild the consumer's derived state, and delete its
`ConsumerCursor` row (or start with a new consumer name) to let it read again.

Run `manage.py migrate django_rakaia`: `0014_generation` adds a `generation` column
to `Stream` and to `ConsumerCursor`. A cursor saved before the upgrade has none and
adopts the stream's current stamp the first time it runs, so it does not stop; a
stream deleted and recreated *before* that first run cannot be told from the
original. A file-backed stream written before stamps existed is given one the first
time anything asks for it, so recreates after that are noticed. If you poll with
`poll_consumer` and `commit_cursor` by hand, pass `generation=result.generation`
to `commit_cursor`, or the cursor has no stamp and cannot report `replaced`.
A custom `ConsumerCursorStore` keeps working but cannot detect a replaced stream
until it adds `load_generation` and `commit_generation`; a custom stream
store likewise needs `get_generation`.

## A dropped connection no longer counts as a bad event

`OperationalError` and `InterfaceError` raised by an apply used to be written as a
`failed` outcome and, under `on_error="skip"`, skipped for good. They now stop the
pass (`Consumed.transient` and `halted` set), record nothing and leave the cursor
below the event, so the next run retries it. A consumer that schedules runs needs
no change; one that read `halted` as "`on_error="halt"` fired" should also check
`transient`. Only
`django_consumer` and `DjangoConsumer` know these two types; a bare `consume(...)`
needs `transient=(OperationalError, InterfaceError)`. A database error that stays
(a missing column raises `OperationalError` too) is no longer recorded and skipped:
it stalls the consumer with a warning on every run until the cause is fixed.

---

# 0.9.0

## Permanent streams reach every store

If you set `RAKAIA_PERMANENT_STREAMS = True` and `RAKAIA_STORE` is `"memory"` or
`"jsonl"`, the setting used to do nothing and now does what it always did on the
database store: a create with a TTL or an expiry raises `ExpiryNotAllowed`,
nothing expires, a client's `DELETE` gets `405`, and `store.delete(path)` raises
`DeleteNotAllowed` unless you pass `force=True`. Code that deletes streams on
those stores with the switch on needs `force=True`, which is accepted everywhere
and does nothing while the switch is off. The in-memory and file stores read the
setting once, when `get_store()` builds them; call `reset_store_cache()` after
changing it in a test.

Four smaller differences between the stores are settled, none of which raises:
the database store's plain close now waits for the stream's row lock like every
other write; it writes `last_activity_at` only on a stream with a TTL; closing an
already-closed stream now extends a TTL there as it did elsewhere; and a `read`
refused for `limit < 1` no longer extends the TTL on the in-memory and file
stores, as it already did not on the database one.

## A custom protocol store is synchronous now

This only reaches you if you wrote your own `StreamServerStore` to put the
protocol server on a backend rakaia does not ship. If you only call
`create_app` with `StreamStore`, `JsonlStreamStore` or `DjangoStreamStore`, or
call the stores' methods directly, there is nothing to do here except the
direct-caller changes below.

The server now does the waiting and the response framing itself, so a store
answers plain synchronous questions and keeps
one async method, `run_sync`, which says how to call it from the event loop.

- **Delete** `append_with_producer`, `close_stream_with_producer`,
  `wait_for_messages` and `format_response`. The server no longer calls them.
- **A fenced append is `append`.** The server passes the producer triple on the
  `AppendOptions`, so your `append` must check the producer inside the same lock
  that orders its writes. The three stores rakaia ships already did; a per-producer
  `asyncio.Lock` held around the call is no longer there to cover for one that
  does not.
- **A fenced close is `close_stream`**, which now takes keyword-only
  `producer_id`, `producer_epoch` and `producer_seq` and fences when all three
  are given. A store that has not been updated fails with a `TypeError` on the
  first fenced close rather than quietly closing unfenced.
- **Add `peek(path, offset)`**: the messages after `offset`, like `read` but
  without extending the TTL window, raising `StreamNotFound` for an absent or
  expired stream. The server's long-poll calls it every 50 ms.
- **Add `check_protocol_delete(path)`.** It was optional and found by name; it is
  part of the protocol now. A store that never refuses a client's `DELETE`
  implements it as a no-op.
- **Optionally add `new_messages_event(path) -> asyncio.Event`** if your store's
  writes run on the server's event loop, as `StreamStore`'s do: its `run_sync`
  calls straight through. The server waits on that event instead of polling.
  A store whose `run_sync` hops to a thread cannot offer one, because an
  `asyncio.Event` may only be set from its own loop; the file and database
  stores are polled.

**The rename, for direct callers.** Code calling
`await store.append_with_producer(path, data, options)` calls
`store.append(path, data, options)`; code calling
`await store.close_stream_with_producer(path, pid, epoch, seq)` calls
`store.close_stream(path, producer_id=pid, producer_epoch=epoch, producer_seq=seq)`.
Both are synchronous, so from async code on a database store go through
`await store.run_sync(...)`, as before.

**`wait_for_messages` and `format_response` are gone from the shipped stores
too**, and calling either now raises `AttributeError`. Neither has a public
replacement: waiting for new messages and framing a response are the protocol
server's job now, so serve the stream and read it over HTTP rather than waiting
on the store from Python. Do not stand in `peek` for the old wait: it exists so
the server can watch a stream without keeping it alive, and a reader that only
peeks lets a stream with a TTL expire under it.

## Five quiet changes to what an append records

Nothing here raises, which is why it is written down.

- **The rows rakaia writes no longer fire `post_save`.** A single append and a
  `@stream_model` save created their `StreamEvent` and `StreamEntry` rows one at a
  time, so a receiver on either model ran for them; a batch never fired it. Every
  path now writes in bulk, as the batch did. rakaia's own live-update publishing
  does not depend on the signal. A receiver of your own on those two models stops
  seeing rakaia's writes: read the stream, or subscribe to its channel group,
  instead.

- **`DjangoStreamStore` stamps an append that sets no `event_ts`.** It stored
  `NULL` in `StreamEvent.event_ts` for a plain protocol append, and readers fell
  back to the row's insert time; it now stores the same stamp the other two
  stores and `@stream_model` take, `max(the stream's last stamp, now)`. Anything
  reading `StreamMessage.event_ts` sees nearly the same value as before. Code that
  queries the column directly and treats `NULL` as "a raw append" will find new
  rows filled in; existing rows are not touched, so no migration runs.
- **A bad tag or correlation id on an append that is refused anyway is no longer
  an error.** The stores disagreed: the in-memory store, and a batch on the file
  store, checked them whatever the decision, so a bad tag on a closed stream
  raised `ValueError` there, while the database store and a single append on the file
  store answered "closed". Every store now checks them
  only for an append that will be written, as it already did for the body.
- **A stream's initial `PUT` body no longer records the ambient `provenance()` or
  correlation id on `DjangoStreamStore`.** A create inside
  `with provenance(correlation=...)` used to fill that first event's
  `correlation_id` and metadata; both are now empty, as the other two stores
  always left them. The same body is now stamped like any append, where it used
  to store `NULL` in `event_ts`.
- **Unstamped items in one batch share one `event_ts` on the in-memory and file
  stores.** Each used to take its own stamp a moment after the last; a batch is
  now stamped once, the same on every store. Order within a stream is still its
  offsets, so only code that treats `event_ts` as unique inside a stream
  notices.

---

# 0.8.0

## One migration, and an append that now returns something

`django_rakaia` 0.8 adds migration `0013_event_tags_and_correlation`. It only adds:
a new `rakaia_streameventtag` table, and a nullable `correlation_id` column on
`rakaia_streamevent` with an index. Nothing is backfilled, and no existing column
changes, so every existing event reads back with no tags and no correlation id.

**The one cost to plan for** is that index. On Postgres, building it reads the whole
event table and blocks writes to it until it finishes. That is quick on a small log
and is not on a large one, so run `migrate` in a quiet window.
`sqlmigrate django_rakaia 0013` prints the exact statements if you want to see
what will run first. Adding the column itself is instant: it is nullable and has
no default.

Two return values change, and neither breaks code that ignored the old one:

- `AppendResult` has a new `event_id` field. `DjangoStreamStore` fills it in; the
  in-memory and JSONL stores leave it `None`.
- `django_rakaia.append_event` returns the store's `AppendResult` instead of `None`.

**One quiet change.** A `correlation` key in `provenance(...)` used to be ordinary
metadata. It still lands in `metadata`, but it now also becomes the event's
correlation id, on every append and every `@stream_model` save inside the block. If
you already used that key for something that is not a string of 1 to 128
characters, with no NUL and valid UTF-8, the `provenance(...)` block itself now raises `ValueError` as it
opens, before anything inside it runs. Rename your key. The value also stays in
`metadata["correlation"]` as before, so an append that passes its own
`correlation_id` inside such a block carries both, and they can differ.

If you query the models directly (Tier 2), `StreamEvent` has a new column and a
`tags` reverse relation, and its default manager now has `tagged()` and
`correlated()`. `Stream` and `StreamEntry` are unchanged, and so are the related
names between the three.

## The replay engine module is now `rakaia.replaying`

`from rakaia.replay import ...` raises `ModuleNotFoundError`. The function
itself has not moved: `from rakaia import replay` worked before this change and
still does, and so does every other name the package exports.

The module was named after the function it holds, so the package attribute
`rakaia.replay` was either the function or the module, depending on which was
bound last. The package made the function win, which left the module
unreachable as an attribute. A `monkeypatch.setattr("rakaia.replay.<name>", ...)`
then patched nothing and raised nothing.

**What to do.** Change `from rakaia.replay import X` to `from rakaia import X`
for any `X` in `rakaia.__all__`, which includes `replay`, `merge_replay`,
`ReplayResult` and `TouchedSubject`. For a name the package does not export,
such as a private helper a test leans on, import it from `rakaia.replaying`.
Patch targets of the form `"rakaia.replay.<name>"` become
`"rakaia.replaying.<name>"`, and now work.

The drift warnings (`RAKAIA_DRIFT`) still go to the `rakaia.replay` logger, so
a log filter or alert on that name keeps working.

## A permanent stream now refuses a delete from Python

Only if you set `RAKAIA_PERMANENT_STREAMS`, which is off by default and new in
0.7.0. With it on, `DjangoStreamStore.delete()` now raises `DeleteNotAllowed`
unless you call it as `delete(path, force=True)`.

0.7.0 refused a client's protocol DELETE and carried out a Python one, reasoning
that a call from Python was already an operator's decision. But a management
command run by hand against a production restore is a Python call, and it is the
operation someone switching this on is most likely to think they have covered —
which made the switch read as protection while giving none against the likeliest
way to lose a stream.

**What to do.** Add `force=True` to any `store.delete(...)` your own code makes
on purpose — a backfill that reseeds a stream is the usual one. It is accepted
and does nothing while the switch is off, so you can pass it unconditionally
rather than branch on a setting, and the same line then works on both sides of
the change. The failure is loud and immediate, so nothing gets past a first run.

---

# 0.7.0

## Deleting a stream now deletes its payloads

`delete()` now removes payloads no stream references; export first if you need
them. Before, `DjangoStreamStore.delete()` removed the stream and its entries
but left the events themselves in the table, so a stream deleted and rebuilt —
a backfill with a `--reset`, say — still had its old payloads sitting there,
recoverable by hand. They are now deleted in the same transaction, and nothing
fails or warns when that happens. An event that also appears in another stream
is kept. A stream removed because its expiry ran out loses its events the same
way. Your database backup is the way back.

Payloads left behind by earlier deletes are still there. They go only if you run
`manage.py prune_orphan_events`, which has a `--dry-run`.

Nothing else changes unless you set the new `RAKAIA_PERMANENT_STREAMS`, which is
off by default.

---

# 0.6.0

## Protocol reads come back in pages, and nothing says so unless you look

A `GET` on a stream now returns at most a thousand messages. A client that
follows the protocol — reading on until `Stream-Up-To-Date: true` — sees no
difference. A client that treated one response as the whole stream now sees
only its first thousand messages, and nothing fails. Check any hand-written
client, or set `RAKAIA_READ_PAGE_SIZE = None` (Django) or
`ServerOptions(read_page_size=None)` to keep the old behaviour while you do.

If you wrote your own store to put under the protocol server, its `read` must
now accept a keyword `limit`: the server passes it on every catch-up read, and a
store without it fails with a `TypeError`. `limit=None` means everything; a
number means at most that many, with the second return value `False` when more
remain.

## The durable store needs a migration

`django_rakaia` migration `0012` adds a column to the offset watermark, where
each stream now keeps the last event time rakaia stamped on it. Run
`manage.py migrate django_rakaia` before the new code saves anything; until you
do, a model save fails on the missing column. The change only adds a column
that may be empty, and needs no backfill: a stream with no stamp recorded takes
the clock on its next save.

---

# 0.4.0

## Two module paths changed, and there is no shim

`rakaia.handler` is now `rakaia.protocol_server`, and `rakaia.cursor` is now
`rakaia.response_cursor`. Both were named after something they are not: the first
is the protocol server, not a handler in this library's sense — the pure function
that turns an event into effects, which lives in `rakaia.registry` — and the second
holds the response cursor a CDN uses to collapse identical long-poll requests, not
the reading position a consumer keeps between runs.

Nothing exported moved. Every name is importable from `rakaia` exactly as before,
so `from rakaia import create_app` and the rest are unaffected. If you imported
either submodule directly — `from rakaia.handler import ServerOptions` — change the
path. The failure is an `ImportError` at the import, so nothing gets past a first
run.

## Recorded reason codes changed value, and nothing raises about it

A failure the loop recorded used to carry the exception's class name as its reason
code — `HandlerGapError`, `UpcasterChainError`, `ValueError`. It now carries a
short code from a published closed set: `handler_gap`, `upcaster_chain`,
`undecodable_event`, and so on, with anything that is not rakaia's own recorded as
`unhandled` and its type name in `params` under `exception_type`.

Nothing warns and nothing breaks at import. A dashboard, alert or query filtering
on the old strings simply stops matching, and under this library's own model an
absent record reads as nothing having gone wrong — which is the failure worth
naming here. Records already stored keep the old values; only new ones use the new
codes. Update whatever reads them; the full set is tabulated in
`docs/subscriber-cursors.md`, under "The reason codes rakaia records for itself".

## Outcomes are part of the stable surface now

`Outcome`, `OutcomeStatus`, `Stage`, `OutcomeStore`, `InMemoryOutcomeStore`,
`JsonlOutcomeStore`, `encode_outcome`, `decode_outcome`, `consume`, `Consumed` and
`OnErrorPolicy` are importable from `rakaia`, and `DjangoOutcomeStore` from
`django_rakaia`.

**Two of those were renamed on the way out, and there is no shim.** The codec was
`rakaia.outcomes.encode` / `.decode` and is now `encode_outcome` / `decode_outcome`.
Nothing shipped depended on it — it was never exported, and this is its first
release — so this is a break only for anyone who adopted it from the module before
it was supported. If that is you, the import fails loudly at start-up rather than
doing anything subtle. The new names say what they encode, which `encode` and
`decode` alone did not — this package encodes several things.

Everything else here is an addition. If you adopted any of the other names early by
importing the module they live in, that still works — but import from the package
now, because the module layout is not what was promised.

Two things worth knowing before you build on it. `consume` takes `on_error` with **no
default**, so you have to say `"skip"` or `"halt"` at every call site; that is
deliberate, because the two answers suit continuous consuming and rebuilding
respectively and a default would be silently wrong for one of them. And if your own
code already has a class called `Outcome` — a verdict enum, say — import this one
under another name rather than letting it shadow yours.

`ConsumerOutcome` stays out of `__all__` with the other models. Its `payload` column
holds what `encode_outcome` produced: read it with `decode_outcome`, and do not parse
it yourself.

## A new table for the outcomes a consumer records

*(This section was filed under `0.3.1` until 2026-09-23. The migration it
describes ships in `0.4.0` — `v0.3.1`'s tree stops at `0009` — so anyone
following it from the `0.3.1` notes applied a migration a release early.)*


There is a new migration, `django_rakaia` `0010`, adding one table:
`rakaia_consumeroutcome`. Run `manage.py migrate django_rakaia` when you upgrade.

Nothing existing changes and nothing writes to the table on its own. It is where
`django_rakaia.outcomes.DjangoOutcomeStore` keeps a record of an event a consumer
could not apply — the third place outcomes can be kept, after the in-memory
reference and the JSONL files — and only a consumer that asks for that store ever
puts a row in it. A consumer that never fails, or never uses the store, carries an
empty table and nothing else; outcomes record exceptions only, so there is no row
per applied event.

Recording never refuses. Whatever your consumer names its streams and subjects —
any length, any character — the record is kept whole, so a bad name cannot turn
into a failed write on the path whose job is to record that something already went
wrong.

The one thing to know if you plan to read the table directly rather than through
the store. The `payload` column is the record: it holds the whole outcome as text,
and `rakaia.decode_outcome` turns it back into one. The two columns ending in
`_key` are the scope index over that text, not a copy of it — each holds a
percent-encoded, possibly shortened form of the value, so `stream_path_key` for
`submission/tf611` reads `submission%2Ftf611`. Use them to find the rows for a
consumer and a stream; read everything else, the subject and offset included, out
of the payload.

One more thing to know if you wrap your own consuming in a transaction. By
default the store writes on whichever connection is already open, so a record
written inside a block that later rolls back is rolled back with it — the record
of the failure goes down with the failure. Pass `using=` a database alias your
own transaction does not cover if you need the record to survive that; there is a
test stating both numbers.

---

## Changing `RAKAIA_STORE` does not move your log

This is not a break in the usual sense — nothing that worked stops working — but
it is the one trap the new file-backed store introduces, and it fails quietly.

Switching the setting and restarting brings the app up against a **different,
empty log**. Every consumer position you have saved is still syntactically valid,
because two of the three backends issue the same position format, so nothing
raises: consumers resume into silence and a dashboard shows an empty stream next
to a database still full of rows.

**What to do.** Treat a backend change as a copy, and run it before you switch
the setting:

```python
from rakaia import migrate_all

for result in migrate_all(old_store, new_store):
    print(result.path, result.events, result.offsets_preserved, result.notes)
```

`Migration.notes` names anything the copy could not carry. `migrate_stream` does
one stream if you would rather move them individually. The reasoning is in
[ADR 0006](docs/adr/0006-changing-backends-is-a-copy.md).

## `import rakaia` no longer imports every submodule eagerly

Public names are unaffected: `from rakaia import Upsert, replay, StreamStore` and
every other exported name resolves exactly as before, and `uvicorn rakaia:app`
still works. The change is that the package root resolves names on first use
rather than importing all ten protocol-server modules at import time.

**What to check.** Only one pattern is affected: reaching a **submodule** through
the package without importing it first. `import rakaia` followed by
`rakaia.jsonl_store.something` worked incidentally before, because some other
module had already imported it; it now depends on what else your process has
imported. Import the submodule explicitly instead:

```python
import rakaia.jsonl_store  # not: import rakaia; rakaia.jsonl_store...
```

`rakaia.replay` is deliberately exempt and stays bound eagerly (until 0.8, which
renamed the module to `rakaia.replaying`), because it is both an export and a
submodule, and resolving it lazily would return a function or a
module depending on import order.

## A third-party store behind the protocol server no longer has its positions refused

The server's validation of an incoming position was a list of rakaia's own two
formats. If you plug your own storage in behind the same server, positions it
issued were rejected before your store was ever consulted. The rule now matches
the specification — an opaque token, short, URL-safe, without the five characters
that would split it across query parameters — and the store remains the authority
on whether it issued a given position.

This is a widening, so no action is needed unless you were relying on the server
to reject a shape on your behalf. It no longer does; your store's own rejection is
what answers now, with the same status.

---

# 0.3.1

Both changes in this release are fixes, and neither needs action if you include
`django_rakaia.urls` as shipped. One matters if you have copied those routes into
your own URLconf.

## If you copied the stream routes, the catch-all must be listed last

Stream names may contain a slash — `_scratch/fold` is one the library generates
itself — so the routes now use Django's `path` converter where they used `str`.
`path` is greedy where `str` is not, so the catch-all stream-detail route has to
come **last** in your list or it claims `api/streams/<name>/` as a stream called
`api/streams/<name>`, and the read API starts returning HTML.

A test that reverses a URL name will agree with that mistake. Resolve real paths
instead if you want cover for it.

## Polling no longer requires `channels`

If you only read streams by polling, you no longer need `channels` installed (nor
a Redis channel layer on a production tier) to include `django_rakaia.urls`. The
SSE route is loaded behind the same gate `apps.py` uses, so `RAKAIA_ENABLE_SSE`
now works as documented. Opting *in* without the extra installed still fails
loudly, which is intended.
# 0.3.0

## A replay applies a whole pass of effects at once, not one event at a time

`replay()` used to call `executor.apply()` once per event. It now buffers a pass's
effects and hands them over in as few batches as it can, breaking the batch
whenever holding one more back would change the outcome — a write arriving behind
a delete, a second write to the same column of the same row, a repeated
`produces=` id, or a retire that asked for notifications. Passes whose handlers
receive a reader are not batched at all, because a buffered write would be
invisible to them.

**What changes for you.** For most consumers, only the transaction and statement
count: on a nine-event save this went from nine `transaction.atomic()` blocks to
one, and with `DjangoExecutor(batch_updates=True)` from nine `UPDATE`s to one. The
rows written, and the order they are written in, are unchanged — there is a test
that replays the same effects both ways and compares.

Three cases are worth checking against your own code:

- **A custom executor sees fewer, larger batches.** If yours does per-call work —
  opens a connection, logs a line, counts calls in a test — the count drops. The
  flat sequence of effects it receives is identical.
- **A `Ref` to an earlier event's `produces=` row now resolves.** It used to raise
  `UnresolvedRefError`, because refs do not cross an `apply()` call and each event
  was its own call. Within one pass they can now be in the same batch. This is a
  widening: code that worked still works, and code that was relying on the failure
  was relying on a batch boundary that was never part of the contract. The
  executor-level rule is unchanged — refs still do not resolve across two explicit
  `apply()` calls, which `tests/executor_contract.py` pins.
- **A failure part-way through a pass now rolls back more.** `DjangoExecutor`
  wraps each `apply()` in a transaction, so a failing effect discards its whole
  batch rather than just its own event's effects. Events dispatched before the
  batch started are unaffected, and a malformed event still leaves everything
  before it applied. If you were depending on per-event commit granularity within
  a pass, you no longer have it.

**If you never call `replay()` directly**, and reach it only through
`django_rakaia.replay.replay_stream` or a rebuild, this needs no action.

## `poll` refuses a cursor from another store instead of reporting `rewound`

`rakaia.subscription.poll` compares your saved cursor against the stream head to
decide whether the log was rebuilt beneath you. If the cursor came from a
*different* store than the one being read, that comparison had no correct answer
to give and gave a wrong one: an in-memory cursor four events into a stream was
judged to be beyond a durable head at forty-two, because the two formats are
padded to different widths and the comparison fell back to text order.

It now raises `ForeignOffset` (a subclass of the existing `InvalidOffset`, so
`except InvalidOffset` still catches it).

**What changes for you.** Nothing, unless a cursor really is crossing stores —
in which case you previously got `Poll(status="rewound")`, which instructs a
consumer to discard its derived state and re-read the whole stream. The final
state was correct; the stated reason was not. If you have a consumer branching on
`.rewound`, it will now see an exception on that path instead. Clear the saved
cursor when you change stores.

Realistically this arises in a test that builds a cursor with the wrong store, or
from a corrupted saved value — the in-memory store is for tests, demos and the
conformance suite, so no deployment accumulates a cursor under it and then
switches.

**If you supply your own store, nothing changes at all.** The refusal fires only
when rakaia can see that both tokens came from its own two formats and that those
formats differ. A third-party `CursorStore` issuing ULIDs, timestamps or hex
offsets matches neither, and its cursors are compared byte-wise exactly as before
— which is the ordering rule the protocol states for any opaque offset.

---

# 0.2.0

Everything in this file so far. `0.1.0` was the initial groundwork and `0.2.0`
is the first release describing the library, so a consumer moving off a pinned
revision is crossing all of the below at once.

## Start here if you installed `rakaia-streams==0.1.0` from PyPI

The sections below are keyed to the revisions their changes landed in, which is
what a SHA-pinned consumer needs — but the **published** `0.1.0` is not the
oldest of those revisions, so part of the work below is already behind you.

`v0.1.0` is `f676302`, which is `5e4a6e3` plus exactly two commits: `5d576b6`
(the issue #80 Django fixes) and the packaging commit itself. So from published
`0.1.0`:

| Change | From published `0.1.0` |
|---|---|
| The distribution rename to `rakaia-streams` | **Already done** — `f676302` *is* that commit, so you installed under the new name. |
| Migration `0006` | **Already applied** — it shipped in `0.1.0`. |
| `DjangoStreamStore.get()` returns metadata, not the ORM row | **Still to cross.** This is your one code change. |
| Migrations `0007` and `0008` | **New.** Apply both; `0008` drops a table. |

### The one break that matters, and why testing may not show it

`store.get()` no longer returns the `django_rakaia.models.Stream` ORM row, so
anything that hands the result to the ORM breaks:

```python
stream = store.get(path)
entries = StreamEntry.objects.filter(stream=stream)  # <-- TypeError
```

```
TypeError: Field 'id' expected a number but got Stream(path='history/tf',
  content_type=None, messages=[], current_offset='00000000000000014678', ...)
```

The fix is one line, and it is one query instead of two:

```diff
-entries = StreamEntry.objects.filter(stream=store.get(path))
+entries = StreamEntry.objects.filter(stream__stream_id=path)
```

**Test this against a database that already has streams in it.** In the first
production consumer every one of these calls sat behind an `if store.has(path):`
guard, so on an empty database the branch is never taken, the upgrade looks
clean, and the failure only appears on the *second* run once the stream exists.
A consumer who validates the upgrade on a fresh database will conclude it is
clean and ship the break. Grep for `store.get(` and check what each result is
passed to.

### `0007` walks every `Stream` row

`0007` carries a data migration seeding `last_activity_at` from `created_at`,
one row at a time. On a fresh install that costs nothing — a consumer whose
production database had never installed `django_rakaia` measured the entire
`migrate`, `0001` through `0008`, at **8 seconds** against empty tables. On a
database that already holds streams the cost is proportional to how many: that
same deployment reached **95,635 events across 31 streams** once seeded. If your
log is already large, plan a window.

## Upgrading past `5e4a6e3` (`append_many`, 2026-08-08)

Three changes need action. Nothing else in this range requires a code change.

### 1. The distribution is now `rakaia-streams`

`rakaia` was already taken on PyPI by an unrelated placeholder, so the published
distribution is **`rakaia-streams`**. **The import name is unchanged** — it is
still `import rakaia` and `import django_rakaia`. Only the packaging name moved.

This matters even if you install from git: `uv` resolves the requirement name
against the name the source builds, so a source pinned past `f676302` no longer
satisfies a requirement spelled `rakaia`, and `uv sync` fails.

```diff
 dependencies = [
-    "rakaia",
+    "rakaia-streams",
 ]

 [tool.uv.sources]
-rakaia = { git = "https://github.com/joshbrooks/rakaia.git", rev = "<old>" }
+rakaia-streams = { git = "https://github.com/joshbrooks/rakaia.git", rev = "<new>" }
```

From PyPI instead: `pip install rakaia-streams` / `uv add rakaia-streams`.
No import statement changes.

### 2. `DjangoStreamStore.get()` returns metadata, not the ORM row

`get()` used to return the `django_rakaia.models.Stream` **row**. It now returns
a `rakaia.types.Stream` — a plain metadata snapshot, the same type the in-memory
store returns.

The change is deliberate. A protocol server is async, and an ORM row is lazy:
reading `stream.current_offset` off one issues a query at attribute access,
outside the store's `run_sync` bridge, which Django refuses from an async
context. Everything a server reads is now resolved inside the sync call and
handed over inert. That is what lets one protocol server run on either store.

The snapshot carries `path`, `content_type`, `current_offset`, `last_seq`,
`ttl_seconds`, `expires_at`, `created_at`, `last_activity_at`, `closed` and
`closed_by`. It carries no messages at all — read the stream with `read()`. (This
paragraph said the `messages` list "is always empty" until 2026-09-23, which
contradicted the section below removing the field in this same release.)

**If you were using the result as an ORM row**, query the row directly. You do
not need `get()` at all for this:

```diff
-stream = store.get(path)
-entries = StreamEntry.objects.filter(stream=stream)
+entries = StreamEntry.objects.filter(stream__stream_id=path)
```

That is one query instead of two, and it does not go through the store — which
is the point: the ORM row was never part of the store interface, it just happened
to be what came back.

Where you genuinely want the row (admin, a migration, a data fix), reach for it
by name: `Stream.objects.get(stream_id=path)`.

`StreamServerStore.get` is now declared `-> Stream | None` rather than `-> Any`,
and `tests/server_store_contract.py` asserts the type on both backends — so this
particular change cannot happen again unannounced.

### 3. Two migrations to apply

```bash
python manage.py migrate django_rakaia
```

- `0006` — re-declares `StreamEvent.data` and `.metadata` with
  `encoder=DjangoJSONEncoder`, so a payload containing a `UUID`, `datetime` or
  `Decimal` no longer raises `TypeError` at insert time. No data is rewritten.
- `0007` — adds the protocol-lifecycle columns to `Stream` (content type, TTL,
  expiry, closed/closed-by, last-seq, last-activity) and the `StreamProducer`
  table. It carries a **data migration** seeding `last_activity_at` from
  `created_at` for existing rows, so plan for it to touch every `Stream` row.

Both are additive; neither drops a column.

### Not a break, despite looking like one

`read()` now raises `StreamNotFound` where it used to raise a bare `KeyError`,
and `InvalidOffset` for an offset the store did not issue. Every named store
failure subclasses the builtin it replaced (`StreamNotFound` is a `KeyError`,
`StreamConfigConflict` and the rest are `ValueError`s), so existing
`except KeyError` / `except ValueError` code keeps working. Catching the named
types is better, but it is not required to upgrade.

`append()` now returns an `AppendResult` on the durable store rather than the
`StreamEntry` row. If you were discarding the return value — as every known
consumer was — nothing changes. The entry is still reachable via `read()`.

`create()` gained keyword-only options (`content_type`, `ttl_seconds`,
`expires_at`, `initial_data`, `closed`). `create(path)` is unchanged.

`AppendOptions.seq` and `Stream.last_seq` are `str | None`, and the durable
`Stream.last_seq` column is text — migration `0009` widens it. `Stream-Seq` is
an opaque string compared byte-wise, as the protocol requires, so any value is
accepted and none is rejected as malformed.

**If your writer sends unpadded decimals, pad them.** Byte-wise, `"10"` sorts
below `"9"`, so `Stream-Seq: 10` after `9` is a `409 Conflict`. Send `"09"` then
`"10"` — zero-padded to whatever width your writer will reach — or use a ULID.
A writer already padding, or not sending `Stream-Seq` at all, needs no change.

---

## The `Translatable` model has left the library

`django_rakaia` shipped a translations demo — a `Translatable` model and manager,
an admin, an HTMX dashboard, JSON endpoints and a translations SSE feed. It was
demo domain rather than library surface (its `langcode` choices were hard-coded
to `tet`/`pt`/`id`), and because the model was declared in `0001_initial`,
**every** consumer got a `django_rakaia_translatable` table whether they used it
or not. It has moved to `examples/polyglot`, the only thing that ever used it.

**Migration `0008` drops the table.** If you have rows in it, copy them out
first:

```bash
python manage.py dumpdata django_rakaia.Translatable > translatable.json
python manage.py migrate django_rakaia
```

Nothing else in rakaia referenced it, so if you never used it there is nothing
to do — the table simply goes away.

**If you were using it**, the model is small and self-contained; declare it in
your own app rather than depending on the library for it:

```python
from django.db import models
from django.utils import timezone


class Translatable(models.Model):
    msgid = models.CharField(max_length=2048)
    msgstr = models.CharField(max_length=2048, null=True, blank=True)
    domain = models.CharField(max_length=2048, null=True, blank=True)
    msgctxt = models.CharField(max_length=2048, null=True, blank=True)
    langcode = models.CharField(max_length=3, default="en")
    deleted = models.DateTimeField(null=True, blank=True)

    class Meta:
        unique_together = [["msgid", "msgctxt", "langcode"]]
        indexes = [models.Index(fields=["msgid", "msgctxt", "langcode"])]
```

The gettext-mirroring manager (`gettext`, `ngettext`, `pgettext`, `npgettext`)
is in [`examples/polyglot/polyglot/models.py`](https://github.com/joshbrooks/rakaia/blob/main/examples/polyglot/polyglot/models.py)
— copy it if you want it. Note polyglot's table is `polyglot_translatable`, a
*different* table, so loading a dump into it needs the app label changed.

**Also removed** with it: the `/streams/translations/` page, the
`/streams/api/translations/…` endpoints (JSON, HTMX and SSE), the
`TranslatableAdmin`, and the `post_save` receiver that broadcast events carrying
a `translatable_id` to a `"translations"` channel group. The stream dashboard,
the stream SSE endpoint and everything else under `/streams/` are unaffected.

One incidental routing change: a stream literally named `translations` now
resolves to the stream detail page, because `/streams/translations/` is no
longer claimed by the dashboard.

---

## `Effect` is now four types, one per operation

This is the largest break in `0.2.0`. `Effect` shipped in `0.1.0` and was
exported, so every handler you have written constructs one.

The single `Effect` dataclass carried thirteen fields and an `op=` string
selecting which of them were meaningful. Ten of the thirteen were meaningless on
any given `op`, which is why the class needed five runtime `ValueError` checks to
police combinations that should never have been writable in the first place. It
is now four dataclasses, one per operation, each carrying only its own fields:

```python
from rakaia import Upsert, Update, Delete, Retire, ExternalEffect
```

`Effect` still exists and is still importable — it is now the union
`Upsert | Update | Delete | Retire`, so a `-> list[Effect]` annotation on your
handler needs no change. `RowEffect` is the shared base carrying `model_label`
and `lookup`; both are now **required**, where they were `None`-defaulted before.
`EffectOp` is gone.

### The five ops, before and after

```diff
-Effect(op="update_or_create", model_label="app.Room", lookup={"id": 5},
-       defaults={"name": "general"}, produces="room")
+Upsert(model_label="app.Room", lookup={"id": 5},
+       defaults={"name": "general"}, produces="room")

-Effect(op="update", model_label="app.Order", lookup={"ref": "A"},
-       defaults={"bonus": 50})
+Update(model_label="app.Order", lookup={"ref": "A"}, defaults={"bonus": 50})

-Effect(op="delete", model_label="app.Child", lookup={"parent_id": 7},
-       exclude={"idx__in": [0, 1]})
+Delete(model_label="app.Child", lookup={"parent_id": 7},
+       spare=Exclude({"idx__in": [0, 1]}))

-Effect(op="delete", model_label="app.Alert", lookup={"stream_key": "s"},
-       spare_keys=[{"alert_type": "ff4"}])
+Delete(model_label="app.Alert", lookup={"stream_key": "s"},
+       spare=SpareKeys([{"alert_type": "ff4"}]))

-Effect(op="retire", model_label="app.Alert", lookup={"stream_key": "s"},
-       patch={"resolved_at": ts}, spare_keys=keys,
-       transition_kind="alert_resolved",
-       transition_key_fields=("stream_key", "alert_type"))
+Retire(model_label="app.Alert", lookup={"stream_key": "s"},
+       patch={"resolved_at": ts}, spare=SpareKeys(keys),
+       transition=Transition(kind="alert_resolved",
+                             key_fields=("stream_key", "alert_type")))

-Effect(op="external", kind="email", payload={"to": "x@y.z"})
+ExternalEffect(kind="email", payload={"to": "x@y.z"})
```

**If you use only `update_or_create`, `update` and `delete`** — which is the
shape of the one adopter we know of — the migration is purely mechanical: drop
the `op=`, rename the constructor, and wrap a delete's `exclude=` in
`spare=Exclude(...)`. Nothing else changes: the field names, the values, and the
resulting rows are identical. `Exclude` and `SpareKeys` are the two shapes a
delete's single `spare` field can take; they were always alternatives, and a rule
forbidding both at once is now simply unwritable.

`Transition` is the only place a runtime check survives: it rejects empty
`key_fields`. Everything the other four checks used to catch is now a type error,
so run `pyright` (or your checker of choice) over your handlers once after
migrating and it will find every site.

If you construct effects through `reconcile_children`, `reconcile_by_key`,
`reconcile_tree`, `reconcile_aggregate`, `project_latest` or `history_effects`,
those helpers are unchanged — they now return the new types, and you only need to
adjust code that *inspects* what they returned.

### `external` effects are no longer effects at all

An `ExternalEffect` shares none of the row fields, no executor ever applied one,
and replay filtered them out before the executor anyway. It has left the family:

- `ReplayResult.external_effects_skipped` (a count) is replaced by
  **`ReplayResult.external: list[ExternalEffect]`** — the effects themselves, in
  order, including the ones a notifying `Retire` produced.
- **`include_external=` is gone** from `replay()`, `merge_replay()` and
  `django_rakaia.replay.replay_stream`, and `--include-external` is gone from
  `manage.py replay`. It no longer means anything: no executor receives an
  external effect under any setting.

```diff
 result = replay(store, "orders", executor)
-if result.external_effects_skipped:
-    ...
+for effect in result.external:
+    send(effect.kind, effect.payload)
```

Replay still never delivers anything by itself, so a rebuild cannot re-send last
year's receipts — but the caller now gets enough to deliver them deliberately,
which a bare count never was. **If your executor has an `op == "external"`
branch, delete it**; it is unreachable.

### `diff_effects_against_rows(ops=...)` is now `kinds=`

The parameter selected which ops to verify by string. It now takes effect
*classes* and defaults to `(Upsert, Update)` — the two that carry `defaults`:

```diff
-diff_effects_against_rows(effects, ops=("update_or_create",))
+diff_effects_against_rows(effects, kinds=(Upsert,))
```

Callers using the default — which is all known callers — need no change.

---

## `rakaia.types.Stream` no longer carries `messages`

`Stream` is the metadata a store's `get()` returns. It had a `messages` list,
which the durable store documented as permanently empty — so the field was
already a lie on one of the two backends. Where the messages actually live is now
the store's own business.

```diff
-messages = store.get(path).messages
+messages, _ = store.read(path)
```

Nothing outside the in-memory store's own internals read it, so most consumers
have nothing to do.

---

## Behaviour worth re-checking after upgrading

These are not API breaks — nothing to edit — but each changes what your code
*does*, and each is easy to have been relying on:

- **`RAKAIA_STORE` no longer falls back to memory.** An unrecognised backend
  raises `ImproperlyConfigured` instead of silently selecting the in-memory
  store. If a typo has been hiding in your settings, this is where you find out.
  `manage.py check` reports it as `rakaia.E001`.
- **`diff_effects_against_rows(...).raise_if_diff()` now refuses an empty
  population**, raising `VacuousVerification`. A verification sweep that compared
  nothing used to report itself clean. If a proof of yours is expected to run
  against zero effects, say so with `raise_if_diff(allow_empty=True)`.
- **`@stream_model` now records ambient provenance and `event_ts`.** Events it
  writes carry `metadata` and a logical timestamp where they previously carried
  `{}` and `NULL`. If you were compensating for the empty actor field — for
  instance by reading the owner FK yourself — that workaround is now redundant
  and may disagree with the recorded actor.
- **`append()` honours producer options on the durable store.** It previously
  ignored `producer_id`/`producer_epoch`/`producer_seq` entirely. Fenced writes
  through `append` are now refused with a producer result where they used to be
  accepted unconditionally.
- **Bulk appends now reach SSE subscribers.** `append_many` was invisible to the
  channel layer. If you worked around that by also sending your own frame, you
  will now get two.
- **A refused append to a closed stream now always carries a producer result.**
  `AppendResult.producer_result` was `None` for anything but a retry of the
  closing tuple; it is now `ProducerStreamClosed`. The HTTP response is
  unchanged — the server already synthesised that result — so this only affects
  code calling `store.append()` directly and testing the field for `None`.
- **The dashboard views refuse a stream position they did not issue.** The JSON
  events endpoint and the SSE `Last-Event-ID` header now answer `400` for an
  offset in the other store's format, where they used to resolve it to an
  unrelated position and answer `200`. An absent `Last-Event-ID` still means a
  fresh connection. If a client of yours was passing a compound
  `{seq}_{byte}` offset to the durable dashboard, it was already getting the
  wrong window and will now be told so.
- **Timestamps now compare equal to the column they were encoded from.**
  `DEFAULT_NORMALIZERS` gained `normalize_temporal`, so a `DateTimeField`,
  `DateField` or `TimeField` no longer reports a difference on every replay.
  Two consequences worth checking: a replay with
  `DjangoExecutor(skip_unchanged=True)` stops re-`UPDATE`ing rows it used to
  rewrite every time — so `auto_now` columns, `post_save` receivers and
  replication go quiet for those rows — and a difference smaller than a
  millisecond now reads as unchanged, because that is all the event log can
  carry. If you pass your own `normalizers=` set, add `normalize_temporal` to
  it; the default set is only used when you pass nothing.
