---
type: Concept
title: Django integration
description: Emit stream events from Django models and fan out changes over Server-Sent Events.
tags: [concept, django, sse]
status: stable
generated: { by: claude-code/opus-4-8, at: 2026-07-28T00:00:00Z }
---

# Definition

`django_rakaia` mounts rakaia in Django: model saves emit stream events (one save
can fan out to several stream paths), events are stored durably in normalized
`Stream` / `StreamEvent` / `StreamEntry` tables, and changes broadcast to browsers
over Server-Sent Events via Django Channels. It provides the ORM-backed executor
and reader that the [event-sourcing layer](../concepts/versioned-handlers-and-replay.md)
runs against.

# Public API

From `django_rakaia`:

* `@stream_model(stream_paths=…, to_dataclass=…)` — decorate a model so saves/
  deletes emit events. The event is appended through the store `RAKAIA_STORE` names, so a
  closed stream refuses it with `StreamClosed` (a fan-out with any closed stream writes to none, on every store); with the durable store it is written in the
  save's transaction, with the memory or file store it is written at once and is not
  rolled back with the row. `manage.py check` warns (`rakaia.W003`) when a streamed model
  exists and `RAKAIA_STORE` is `"memory"`.
* `create_stream_event(...)` — emit an event manually (e.g. for built-in models); returns
  `None` when the store is not the durable one.
* `DjangoStreamStore` — the durable, DB-backed store (`RAKAIA_STORE="durable"`).
* `DjangoExecutor`, `DjangoProjectionReader`, `replay_stream` — apply/replay
  against the ORM.
* `migrate_stream(source, target, path)` — copy one stream between backends. When
  every offset and the head survive, the copy adopts the source's stream stamp
  (`adopt_generation`), so a consumer that has already run resumes; when it
  renumbers, the copy keeps its own stamp and the consumer stops as `replaced`.
* `diff_effects_against_rows` — migration/verification helper.
* `rebuild_and_verify` — compares the rebuilt table with the live table over `live_models`
  in both directions; a `RowDiff` says which side holds a row the other lacks, and rows sharing a key are counted.
* `stream_coverage` and `manage.py check_stream_coverage` — check that a stream
  still has an event for every row of the table it is written from.
* `AddEventDataIndex("key", concurrently=False)` — a migration step for the project's own
  migration: an index on `data -> 'key'` in rakaia's event table, named
  `rakaia_event_data_<key>`, so an ORM filter such as `event__data__source__in=[...]` reads a
  few index pages instead of every event. Reversing the migration drops it. Postgres only (a
  no-op on SQLite, where Django's JSON lookup is not an expression an index can match).
  Values under the key must be small (an index entry is capped at about 2.7 kB).
  `concurrently=True` builds without blocking writes and needs `atomic = False` on the
  migration. Not part of Django's model state.
* SSE views + Channels signals for live broadcast; the view needs a signed-in user.

Settings and operator commands:

* `RAKAIA_READ_PAGE_SIZE` — the page a catch-up read answers with, applied when
  `get_asgi_app()` is called without `options`; on the durable store the page is a
  SQL `LIMIT`, so a first sync no longer loads the whole log.
* `RAKAIA_NOTIFY_READERS` — off by default. On Postgres, every write to a stream sends
  `NOTIFY rakaia_streams` with the path on commit, and each process serving long-poll or
  SSE holds one `LISTEN` connection per alias and wakes the readers waiting on that path,
  instead of polling every 50 ms (#290). Set it in every process that writes as well as
  the one that serves. No effect on other databases; psycopg 3 needs 3.2 or later.
* `RAKAIA_WAKE_CONSUMERS` — off by default. Maps an exact stream path to a list of dotted
  paths of no-argument functions, each running one consumer. Every append to that path
  through the durable store queues one Django task per function on commit (one per append, a batch
  being one), carrying the dotted path and never the event. Uses `django.tasks` (6.0+), or
  the `django-tasks` backport from the `tasks` extra. Django's default backend runs the task
  in the appending process; a real deployment needs a backend with a worker. A failure to
  queue is logged, not raised, a consumer that stops on a transient error is not retried, and
  a worker killed mid-task may leave its task unfinished (`django-tasks-db` 0.13.0 does), so
  keep a scheduled run as well. Checks: `rakaia.E004` (bad
  entry), `rakaia.E005` (tasks framework missing or unusable), `rakaia.W004` (the memory or
  file store, which wakes nothing).
* `RAKAIA_AUTHORIZE` — a function (or dotted path) `(scope, action)` the protocol app
  asks before every create, append, read or delete; `None` allows, a status refuses.
  Default: none, so everything is allowed. The mount bypasses Django's auth middleware.
* `RAKAIA_ALLOWED_ORIGINS` — the CORS origin list for the protocol app; default `["*"]`.
* `RAKAIA_MAX_BODY_BYTES` — largest create or append body, default 8 MiB, over it `413`.
* `RAKAIA_SSE_MAX_SECONDS` — closes each live SSE connection on a timer, default 60.
* `RAKAIA_LONG_POLL_TIMEOUT` — how long a caught-up long-poll waits before `204`, in
  seconds. Unset, the `RAKAIA_LONG_POLL_TIMEOUT` environment variable, then the older
  `LONG_POLL_TIMEOUT`, then 3.
  All five apply when `get_asgi_app()` is called without `options`.
* `RAKAIA_STRICT_HANDLER_FINGERPRINTS` — off by default. A handler's drift fingerprint
  (`v2:` + SHA-256) covers its own source, the plain functions it calls and the constants
  it reads; one that reaches something unfingerprintable (a mutable global, a non-library
  module, a class that is not a dataclass/enum/named tuple, `import` or `eval` in the body)
  logs an `ImpureHandlerWarning` at registration, or raises `ImpureHandlerError` with this
  on. Also read from the environment variable of the same name; under Django the setting
  wins when the project defines it, and otherwise the environment variable applies. Library
  code is told apart from yours by where its file lives, not by module name; the warning
  points at the handler's own definition and appears once per handler per process.
  A pre-0.10 fingerprint (bare 64-hex) is re-recorded, not drift.
* `RAKAIA_STORE` — which store `get_store()` builds: `"memory"` (default), `"durable"`,
  `"jsonl"`, or the dotted import path of a class or function that takes no arguments and
  returns a `StreamServerStore`. Anything else raises `ImproperlyConfigured` rather than
  falling back to memory, and `manage.py check` reports it (`rakaia.E001` for a misspelt
  name, `rakaia.E003` for a path that does not import; the check imports and does not build
  the store). A custom store reads `RAKAIA_PERMANENT_STREAMS` itself; the built-in ones take
  it for you. Changing it moves no data.
* `RAKAIA_JSONL_ROOT` — the directory the file-backed store keeps its logs in, needed when
  `RAKAIA_STORE="jsonl"`. No default: `get_store()` raises `ImproperlyConfigured` and
  `manage.py check` fails when it is missing, because a guessed location would hold a log
  nothing else can find.
* `RAKAIA_JSONL_SEGMENT_SIZE` (default 10,000) and `RAKAIA_JSONL_FSYNC` (default `True`) —
  the file store's segment size and whether each append is synced to disk.
* `RAKAIA_ENABLE_SSE` — `False` never loads the live-update views (and `channels` need not
  be installed), `True` loads them and lets an `ImportError` propagate when `channels` is
  missing, unset loads them only if `channels` imports.
* `RAKAIA_PERMANENT_STREAMS` — off by default. With it on the store `get_store()`
  returns, whichever backend (the durable one only, before 0.9), refuses a create that asks for a TTL or an expiry (`ExpiryNotAllowed`) and a
  client's `DELETE` (`DeleteNotAllowed`), and serves an already-expired stream
  instead of removing it. Every store's `delete()` from Python is refused the
  same way unless called as `delete(path, force=True)` — a management command run
  by hand is a Python call, and is the likeliest way to lose a stream. `force` is
  accepted and inert while the switch is off, so a caller need not branch on it.
* `manage.py prune_orphan_events` — delete events no stream refers to, with
  `--dry-run`, `--batch-size` and `--database`. For payloads left behind by
  deletes made before a stream's deletion took its events with it.
* Tags and a correlation id on events (see
  [Event envelope & provenance](event-envelope-and-provenance.md)): stored as
  `StreamEventTag` rows and an indexed `StreamEvent.correlation_id` column
  (migration `0013`), looked up with `StreamEvent.objects.tagged(*tags)` (every
  tag) and `.correlated(id)`. `api/events/` lists events across streams with
  `label`, `tag` (repeatable), `correlation_id`, `stream_prefix`, `since`,
  `until`, `after_id` and `limit`; `api/streams/<id>/` takes `tag` and `label`.
  The event admin filters by tag and stream prefix and searches the
  correlation id. `append_event(..., metadata=, tags=, correlation_id=)` returns
  the `AppendResult`, whose `event_id` is the new row.
* A model save locks its streams in path order, and before reserving their
  offsets — the same order a protocol append takes them in, so the two cannot
  deadlock each other on Postgres.

# Demonstrated by

* [chat](../examples/chat.md) — `@stream_model`, multi-stream events, live SSE.
* [polyglot](../examples/polyglot.md) — `create_stream_event`, language-scoped streams, SSE.
* [formkit_submissions (stream)](../examples/formkit-submission-stream.md) — durable `DjangoStreamStore`.
* [partisipa_intake](../examples/partisipa-intake.md) — `django_consumer`, durable reading position, outcome records.
* [consumer_rebuild](../examples/consumer-rebuild.md) — a replaced stream, a transient error and a crashed pass under `django_consumer`.
* [polyglot](../examples/polyglot.md) — `migrate_stream` keeping a consumer's offsets and stamp, and renumbering so it stops.
* [orders (hermeticity)](../examples/orders.md) — the impure-handler warning, the strict setting, and partial vs closure drift.
* [stream_coverage](../examples/stream-coverage.md) — `check_stream_coverage` finding missing and stale rows, and passing after repair.

# Deeper reference

* Human docs: `docs/django-integration.md`, `docs/streams-backend-storage.md`, `docs/deployment.md`.
* Source: `src/django_rakaia/`.
