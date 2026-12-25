# Django Integration

`django_rakaia` is a Django app that:

1. Stores stream events in your database via three normalized models
   (`Stream`, `StreamEvent`, `StreamEntry`).
2. Lets your own Django models emit stream events automatically with the
   `@stream_model` decorator.
3. Broadcasts changes to connected SSE clients through Django Channels.
4. Provides a Django admin interface for browsing streams and events.

New to these terms? The [glossary](glossary.md) defines stream, projection,
handler and effect.

!!! tip "Which parts actually need Django (or Channels)?"
    Everything in the `rakaia` package is stdlib-only, and within `django_rakaia`
    only the SSE broadcast needs `channels`. See
    [Framework vs. protocol server](framework-vs-protocol-server.md) for the full
    "what needs Django / what is pure" matrix and the `RAKAIA_ENABLE_SSE` gate.

## Setup

```python
# settings.py
INSTALLED_APPS = [
    "daphne",  # ASGI server (must come before django.contrib.staticfiles)
    "channels",
    "django_rakaia",
    # ...
]

ASGI_APPLICATION = "myproject.asgi.application"

CHANNEL_LAYERS = {
    "default": {
        "BACKEND": "channels.layers.InMemoryChannelLayer",
    },
}
```

```python
# urls.py
from django.urls import include, path

urlpatterns = [
    path("streams/", include("django_rakaia.urls", namespace="django_rakaia")),
]
```

Run migrations:

```bash
python manage.py migrate django_rakaia
```

## Data model

Three normalized tables work together:

| Model         | Purpose                                                  | Table                |
|---------------|----------------------------------------------------------|----------------------|
| `Stream`      | A logical stream identified by `stream_id` (string).     | `rakaia_stream`      |
| `StreamEvent` | One piece of event data (JSON), reusable across streams. | `rakaia_streamevent` |
| `StreamEntry` | Junction row giving an event a monotonic offset within a single stream. | `rakaia_streamentry` |

A single `StreamEvent` can appear in many streams via multiple `StreamEntry`
rows — useful when one logical change is interesting to several subscribers
(e.g. a project event belongs to both `user:42:projects` and
`area:7:projects`).

## Adopting the durable store

Rakaia's default store is the in-memory `StreamStore` — fast and dependency-free,
but **process-local**: the event log lives in memory and vanishes on restart.
That's fine for the protocol server and for demos, but event sourcing needs the
log to survive. If you emit an event from a web request and want to *replay* that
stream later — in a worker, a management command, another process — the events
have to be persisted.

`DjangoStreamStore` is that durable backend. It implements the same read/emit
surface on top of the `Stream` / `StreamEvent` / `StreamEntry` models above, so
everything downstream (replay, handlers, `manage.py replay`) works identically —
only now the stream is in your database.

### Selecting the store

The store is chosen by the `RAKAIA_STORE` Django setting via
`django_rakaia.store.get_store()`:

```python
# settings.py
RAKAIA_STORE = "durable"  # DjangoStreamStore (persisted in the DB)
# RAKAIA_STORE = "memory"  # StreamStore (default — in-memory, process-local)
# RAKAIA_STORE = "jsonl"   # JsonlStreamStore (files; needs RAKAIA_JSONL_ROOT)
# RAKAIA_STORE = "myapp.stores.build_store"  # a store of your own
```

Both `manage.py replay` and the mounted protocol app resolve their store through
`get_store()`, so flipping this one setting switches the whole integration over.
The chosen store is cached one-per-backend for the process.

A value with a dot in it names a store of your own: the import path of a class
or a function that takes no arguments and returns a store. Rakaia calls it once
per process and keeps the result. It must be a complete store, which is what the
protocol server needs (`rakaia.StreamServerStore`); if what comes back is not,
`get_store()` raises `ImproperlyConfigured` and says which methods are missing.
Changing `RAKAIA_STORE` moves no data, so a new store starts with whatever it
already holds. Your store reads its own settings, including
`RAKAIA_PERMANENT_STREAMS` if it wants it, because it is called with no
arguments; the three built-in stores take that setting for you.

Anything else — a typo like `"durrable"`, a
stray space, a plausible guess like `"postgres"` — raises `ImproperlyConfigured`
rather than falling back. It used to fall back to the in-memory store, which made
a one-character mistake indistinguishable from a working durable deployment:
appends succeeded, nothing complained, and the whole log vanished on the next
restart. `manage.py check` reports the same problem at startup as `rakaia.E001`,
and a dotted path that does not import as `rakaia.E003`, so a misconfigured
deployment fails before it serves a request. Running
`"memory"` with `DEBUG = False` is allowed but warns (`rakaia.W001`) — silence it
via `SILENCED_SYSTEM_CHECKS` if that is deliberate.

| | `"memory"` (default) | `"durable"` |
|---|---|---|
| Backend | `rakaia.StreamStore` | `DjangoStreamStore` |
| Persistence | In memory, lost on restart | In your database |
| Survives across processes | No | Yes |
| `manage.py replay <stream>` | Only within the emitting process | Yes, any process |
| Live-protocol extras (long-poll, producer epochs, stream close) | Yes | Yes — the full `StreamServerStore` surface |

### Migration path (in-memory → durable)

1. **Set `RAKAIA_STORE = "durable"`** and run `python manage.py migrate
   django_rakaia` so the stream tables exist.
2. **Emit into the stream** from your model writes — e.g. from
   `Submission.save()` — so the event log accumulates durably rather than only
   in the process that produced it. The [`@stream_model` decorator](#the-stream_model-decorator)
   and [`create_stream_event`](#manual-event-creation) both write through the
   configured store.
3. **Verify before cutting over.** Replay the durable stream with a
   `CollectingExecutor` and diff the recorded effects against your existing rows
   to confirm they reproduce current state — see [Dry-run & executors](dry-run-and-executors.md).
4. **Replay for real** with `python manage.py replay <stream>`, now that the log
   persists across processes.

The [`formkit_submissions`](../examples/formkit_submissions/) example walks this
exact adoption story — driving a `formkit-ninja` pipeline from a durable stream
and proving the projected rows are identical to the current direct write.

## The `@stream_model` decorator

The decorator is the easiest way to make your models emit events. Wrap any
Django model and supply two callables:

- `stream_paths` — a string, list of strings, or callable returning either,
  identifying which streams the event belongs to.
- `to_dataclass` — a callable converting an instance into a dataclass; the
  dataclass is serialized into the event payload.

```python
from dataclasses import dataclass
from django.db import models
from django_rakaia import stream_model


@dataclass
class ProjectData:
    id: int
    name: str
    area_id: int
    created_by_id: int


@stream_model(
    stream_paths=lambda obj: [
        f"user:{obj.created_by_id}:projects",
        f"area:{obj.area_id}:projects",
    ],
    to_dataclass=lambda obj: ProjectData(
        id=obj.id,
        name=obj.name,
        area_id=obj.area_id,
        created_by_id=obj.created_by_id,
    ),
)
class Project(models.Model):
    name = models.CharField(max_length=100)
    area = models.ForeignKey("Area", on_delete=models.CASCADE)
    created_by = models.ForeignKey("auth.User", on_delete=models.CASCADE)
```

Every `Project.save()` emits a single `StreamEvent` plus one `StreamEntry`
per stream returned by `stream_paths`. Deletes emit an event with
`event_type="delete"`.

Saves made with `raw=True` — `manage.py loaddata`, test databases restored via
`serialized_rollback=True` — are **ignored**. Fixture rows are replayed history,
not new facts; appending them would inflate the stream on every restore, and a
raw instance can reference foreign-key rows that have not been loaded yet.

### Payload types

`StreamEvent.data` is encoded with `DjangoJSONEncoder`, so a payload may carry
`UUID`, `datetime`/`date`, and `Decimal` values straight off the model — they
land as strings. No pre-stringifying in the transformer; a `TypeError` at insert
time would otherwise be raised from inside `post_save` and take down the save
being audited.

Datetimes are the one lossy case, unless you give `append_event` a [frozen
dataclass](versioned-handlers.md#give-a-handler-a-class-instead-of-a-dict), which keeps
microseconds and writes `+00:00` rather than `Z`. `DjangoJSONEncoder` truncates — does not round
— to millisecond precision, and emits no fractional part at all when
`microsecond` is 0:

| model value | payload string |
| --- | --- |
| `…12:30:00.123456+00:00` | `"2026-08-09T12:30:00.123Z"` |
| `…12:30:00.123999+00:00` | `"2026-08-09T12:30:00.123Z"` |
| `…12:30:00.000000+00:00` | `"2026-08-09T12:30:00Z"` |

Django stores microseconds, so a payload timestamp will **not** compare equal to
the column it came from. That matters in two places: comparing a payload field
against a source row, and `merge_replay(order_key=...)` pointed at a payload
datetime, where two events inside the same millisecond now tie and fall through
to the `(stream_path, offset)` tiebreak. Prefer the `ENVELOPE_TS` order key,
which reads the `event_ts` column instead. If you need full precision in the
payload, format the value explicitly in `to_dataclass`.

### Soft-delete models

`pgtrigger.SoftDelete` rewrites a `DELETE` into `UPDATE is_active=false`, so the
row survives — but Django still fires `post_delete`. The default behaviour would
record a hard delete that never happened, snapshotting the stale pre-delete
state. Emit the update that actually occurred, with a payload describing the
state the row ended up in rather than the one Django hands `post_delete`:

```python
@stream_model(
    stream_paths=...,
    to_dataclass=to_node_data,
    on_delete="update",
    delete_to_dataclass=lambda obj: NodeData(id=obj.id, is_active=False),
)
class Node(models.Model): ...
```

> **Do not reach for `on_delete=None` here.** The `is_active` flip is performed
> by a `BEFORE DELETE` trigger *inside the database* — the trigger returns
> `NULL`, cancelling the row delete. Django only ever issued a `DELETE`, so it
> fires `post_delete` and **never** `post_save`. Suppressing the delete receiver
> therefore drops the soft delete from the stream entirely, and a projection
> replayed from that stream shows the node active forever — strictly worse than
> the phantom hard delete.

`on_delete=None` is the right choice for a different shape: a model that
soft-deletes in *Python* (a `delete()` override that calls `save()`, so the flip
already arrives as an ordinary `post_save` update), or one whose deletes are
simply not worth streaming.

`on_delete` accepts `"delete"` (the default), `"update"`, or `None` (register no
`post_delete` receiver at all). `delete_to_dataclass` replaces `to_dataclass`
for the delete signal only, and requires `on_delete` to be set.

## Manual event creation

If you can't decorate the model (e.g. it's `auth.User`), call
`create_stream_event` from a signal handler:

```python
from dataclasses import dataclass
from django.contrib.auth import get_user_model
from django.db.models.signals import post_save
from django.dispatch import receiver
from django_rakaia import create_stream_event


@dataclass
class UserData:
    id: int
    username: str


User = get_user_model()


@receiver(post_save, sender=User)
def emit_user_event(sender, instance, created, **kwargs):
    if kwargs.get("raw"):  # fixture load — replayed history, not a new fact
        return
    create_stream_event(
        stream_paths=f"user:{instance.id}:activity",
        to_dataclass=lambda obj: UserData(id=obj.id, username=obj.username),
        instance=instance,
        action="create" if created else "update",
    )
```

The `raw` guard is **yours to write here.** `@stream_model` applies it for you;
a hand-wired receiver does not get it, and `create_stream_event` never sees the
signal kwargs. Without the guard this handler appends a phantom event per
fixture row on every `loaddata` — and `auth.User`, the model that drives you to
the manual path in the first place, is the one most likely to be in a dump.

## Appending to several streams at once

Sometimes one change has to put different events on different streams, and
they must all land or none of them. An edit goes on the submission's stream, and
the project it registers goes on another. You do not need a special call for
this. Wrap ordinary appends in your own transaction:

```python
from django.db import transaction
from django_rakaia import DjangoStreamStore

store = DjangoStreamStore()

with transaction.atomic():
    store.append("submission:42", edit_json)
    store.append("projects", registration_json)
```

If anything inside the block raises, both appends roll back. That includes a
refusal from the store on the second append, or your own code failing after
both. Live subscribers hear about neither, and the stream's offsets carry on
as if the appends had never happened.

Two conditions. The store must be the Django one, because the in-memory and
file stores have no transaction to join. And the transaction must be on the
same database as the store. A store built with `using="other"` needs
`transaction.atomic(using="other")`, because a bare `atomic()` holds the
default database, and each append then commits on its own.

## Writing many events at once

A seed, an import or a backfill that writes hundreds or thousands of events
should hand them to `append_many`, one call per stream, rather than calling
`append` in a loop:

```python
import json

from django.db import transaction
from django_rakaia import DjangoStreamStore
from rakaia import AppendOptions

store = DjangoStreamStore()

with transaction.atomic():
    store.append_many(
        "translations",
        [
            (json.dumps(change).encode(), AppendOptions(label="translation:set"))
            for change in changes
        ],
    )
```

It records what the loop would: the same events, in the same order, at the same
offsets, with each item's own label, metadata and any time you give it. One
difference: items without a time of their own all get the same stamp, taken
once for the batch, where the loop stamps each as it lands. The other
difference is the cost. The loop takes the stream's lock and moves its offset counter once
per event; `append_many` does each once for the whole batch and inserts the
events together, so a batch of any size is a handful of statements.

On Postgres the loop also gets slower as it goes, when it runs inside one
transaction: 3,000 appends took 32 seconds, and the same 3,000 through
`append_many` took under half a second. Events for two streams are two calls,
inside one `transaction.atomic()` if they must land together. The lock is held
until the batch commits, so a very large batch on a stream that live requests
also write to makes them wait; split it into chunks of a few thousand if that
matters.

## Look up events by a key in their data

A query that filters on a key inside an event's data, such as
`StreamEntry.objects.filter(event__data__source__in=[...])`, has nothing to search
by, so the database reads every event in the stream to find the few it wants. To
give it an index, add `AddEventDataIndex` to a migration in your own app:

```python
from django.db import migrations
from django_rakaia import AddEventDataIndex


class Migration(migrations.Migration):
    dependencies = [("django_rakaia", "0014_generation")]
    operations = [AddEventDataIndex("source")]
```

The dependency on a `django_rakaia` migration is required: the step reads
rakaia's event table from the migration state. Reversing the migration drops the
index. Keep the values under the key small, such as ids: Postgres refuses an index
entry over about 2.7 kB, and then refuses any append that would write one, on
every stream. An event already written with a larger value makes the build fail,
so check the existing data before adding the index. It works on Postgres only; on
SQLite the step does nothing, either way. On a large event table, build it without blocking
writes: `AddEventDataIndex("source", concurrently=True)` in a migration that sets
`atomic = False`.

The other way to find events quickly is a tag, given when the event is written
(`AppendOptions(tags=[...])`) and already indexed. It suits a new stream whose
lookup key is known up front. Events already written cannot be given a tag, so
for history the data index is the one to use.

## Real-time SSE

When a `StreamEntry` is saved, `django_rakaia.channels_signals` broadcasts
the event to a Django Channels group named after the stream. Two SSE views
subscribe to those groups:

| URL                                            | Purpose                              |
|------------------------------------------------|--------------------------------------|
| `/streams/api/streams/<stream_id>/sse/`        | Live events for one stream. Needs a signed-in user, like every dashboard page. |

Consume them from JavaScript:

```js
const es = new EventSource("/streams/api/streams/room:42:messages/sse/");
es.onmessage = (msg) => {
    const event = JSON.parse(msg.data);
    console.log("got event", event);
};
```

The SSE handler first sends the existing entries (catch-up), then streams
new events as they arrive via the channel layer.

## Protocol HTTP API

Serve the Durable Streams protocol off the database by mounting rakaia's ASGI
application over the durable store. It is an ASGI app, not a Django view, so it
is mounted in `asgi.py` rather than in `urls.py`:

```python
# asgi.py
from django.core.asgi import get_asgi_application
from django_rakaia import get_asgi_app

django_app = get_asgi_application()
protocol_app = get_asgi_app()  # create_app() over the configured store


async def application(scope, receive, send):
    if scope["type"] == "http" and scope["path"].startswith("/protocol/"):
        scope = {**scope, "path": scope["path"][len("/protocol") :]}
        return await protocol_app(scope, receive, send)
    return await django_app(scope, receive, send)
```

Set `RAKAIA_STORE = "durable"` so `get_asgi_app()` picks up `DjangoStreamStore`.

Routing is by **HTTP method on the stream path**, as the protocol specifies:

| Method | URL                              | Meaning                     |
|--------|----------------------------------|-----------------------------|
| PUT    | `/protocol/<stream_path>`        | create                      |
| POST   | `/protocol/<stream_path>`        | append (or close)           |
| GET    | `/protocol/<stream_path>?offset=`| read, long-poll, or SSE     |
| HEAD   | `/protocol/<stream_path>`        | metadata                    |
| DELETE | `/protocol/<stream_path>`        | delete ([refusable](#permanent-streams)) |

This is the same implementation the standalone server runs, so producer
epoch/seq fencing, close, TTL, long-poll, ETag/304 and CORS all behave
identically on either store.

A catch-up read returns at most a page of messages — a thousand unless
`RAKAIA_READ_PAGE_SIZE` says otherwise, and `None` turns paging off. A page that
stops short leaves out `Stream-Up-To-Date` and sets `Stream-Next-Offset` to its
last message, so a client that follows the protocol reads on from there without
knowing a page size exists. The setting is read when `get_asgi_app()` is called
without `options`; pass `ServerOptions(read_page_size=...)` to set it yourself.

### Wake waiting readers on Postgres

A long-poll or SSE reader waiting at the end of a stream re-reads it every 50 ms,
because another process may append at any moment. On Postgres, set

```python
RAKAIA_NOTIFY_READERS = True
```

in every process that writes to streams and in the one that serves them. Each write
then sends a notification when its transaction commits, and the serving process keeps
one extra connection open that hears them and wakes only the readers waiting on that
stream. A waiting reader makes no queries until something changes or its wait ends
(`RAKAIA_LONG_POLL_TIMEOUT`, as a setting or, when the setting is unset, an
environment variable; 3 seconds by default), when it reads once more. A notification
that goes astray — a writing process without the setting, or a listening connection
that dies — makes a message late by up to that wait, never lost. On other databases
the setting does nothing. With psycopg 3 it needs version 3.2 or later; psycopg2
works too.

When a change wakes many readers at once, those waiting at the same position share
one read. Over SSE an append then costs one read whether one device is listening or a
thousand; a long-poll still looks the stream up once per device as it answers.

### Send clients back to the start after a rebuild or a restore

A device keeps its offset and resumes from it. If the stream is deleted and created
again, or the database restored from a backup, the same offset can name a different
event. Wrap the store so its offsets say which copy they came from:

```python
from django_rakaia import get_asgi_app, get_store
from rakaia import StampedOffsetStore


def restore_stamp(path: str) -> str:
    return "r1"  # the app's own token, changed whenever it is restored


app = get_asgi_app(store=StampedOffsetStore(get_store(), stamp=restore_stamp))
```

Build it with `get_asgi_app`, not `create_app`: only `get_asgi_app` applies
`RAKAIA_AUTHORIZE` and the other settings below. In a project that sets
`RAKAIA_AUTHORIZE`, a bare `create_app` (or `get_asgi_app` given its own `options`
with no access check) refuses to start rather than serve every stream to anyone.

Every offset then reads `<generation>.<stamp>_<position>`. An offset under another
generation or stamp, or past the end of the stream, is answered `410 Gone`, and the
client reads again from `-1`. The stamp must be a non-empty string of at most about
150 characters, with no `_`, no whitespace and none of `/ , & = ?`; anything else
raises when the first offset is built. `stamp` runs several times per request, and
the wrapper adds several queries to each read (on the Django store, about twelve
statements instead of seven), so keep the stamp cheap: cache it if it comes from the
database.

### Send a stream's events in another shape

A stream can store what happened and still send readers the messages they expect.
Name a function per stream path; it takes one stored event and returns what to send,
or `None` to send nothing for it (the reader still moves past it):

```python
from django_rakaia import get_asgi_app


def change_message(event: dict) -> dict | None:
    if event["type"] != "translation:set":
        return None
    return {
        "type": "translation",
        "key": event["msgid"],
        "value": event,
        "headers": {"operation": "insert"},
    }


app = get_asgi_app(reshape_events={"/translations": change_message})
```

The key is the stream path as the app sees it, after the mount's prefix is stripped.
Pass it as `reshape_events=` rather than inside `options`: options passed in replace
every `RAKAIA_*` setting, the access check included. It applies to JSON streams only,
reshaped catch-up reads are sent `no-store`, and a function that raises fails every
read that reaches that event until it is fixed.

### Protect the protocol app

> **Warning.** The mount above bypasses Django's middleware, so sessions,
> `request.user` and `login_required` do not apply to it. Out of the box anyone who
> can reach the URL can create, append to, read and delete any stream, from any
> website. Before you expose it, set `RAKAIA_AUTHORIZE` and `RAKAIA_ALLOWED_ORIGINS`.

`RAKAIA_AUTHORIZE` is a function (or its dotted path) called with the ASGI scope
and the action — `"create"`, `"append"`, `"read"` or `"delete"` — before the
request does anything. Return `None` to allow it, or a status from 400 to 599, such as `401` or
`403`, to refuse it (anything else is treated as a mistake and gives `403`); `(status, b"message")` sets the body too. It may be `async`.
A browser's CORS preflight is never passed to it.

```python
# settings.py
RAKAIA_AUTHORIZE = "myproject.access.authorize"
RAKAIA_ALLOWED_ORIGINS = ["https://app.example.org"]  # default is ["*"]

# myproject/access.py
from django.conf import settings


def authorize(scope, action):
    # A token: scope["headers"] is a list of (bytes, bytes) pairs.
    token = dict(scope["headers"]).get(b"authorization")
    if token == f"Bearer {settings.PROTOCOL_TOKEN}".encode():
        return None
    # Or, for a browser session, wrap the app in Channels' AuthMiddlewareStack
    # in asgi.py (below) and read the user it puts in the scope.
    user = scope.get("user")
    if user is not None and user.is_authenticated:
        return None if action == "read" or user.is_staff else 403
    return 401
```

```python
# asgi.py — only needed for the session version
from channels.auth import AuthMiddlewareStack

protocol_app = AuthMiddlewareStack(get_asgi_app())
```

Other limits, all with defaults: a body over `RAKAIA_MAX_BODY_BYTES` (8 MiB;
`None` for no limit) is refused with `413`, and a live SSE connection is closed
after `RAKAIA_SSE_MAX_SECONDS` (60; `None` for never) so the client reconnects from
the last offset it saw. A closed connection also stops the server polling the
store for it. A long-poll that finds nothing new answers `204` after
`RAKAIA_LONG_POLL_TIMEOUT` seconds (3 by default; unset, the environment variable of
the same name decides, or the older `LONG_POLL_TIMEOUT`). As with the page size, these settings are read when
`get_asgi_app()` is called without `options`; `ServerOptions(authorize=...,
allowed_origins=..., max_body_bytes=..., sse_max_seconds=..., long_poll_timeout=...)`
sets them directly.

> **Changed.** This used to be `django_rakaia.protocol_views`, a separate
> implementation with verb-in-path URLs (`/streams/x/append`), newline-delimited
> read responses, and no fencing, close, TTL or long-poll. It has been removed;
> see the changelog for the migration.

The semantics follow the [protocol specification](protocol.md).

## Permanent streams

By default a stream can be given an expiry, is removed once it runs out, and can
be deleted by any client with a protocol `DELETE`. If your streams are the
record of what happened, that is history disappearing without anyone deciding it
should. Turn it off with one setting:

```python
# settings.py
RAKAIA_PERMANENT_STREAMS = True  # off unless you set it
```

With it on, every stream is permanent, whichever store `RAKAIA_STORE` picks:

- **A create that asks for an expiry is refused.** Passing `ttl_seconds` or
  `expires_at` to `create()` raises `ExpiryNotAllowed`, and a protocol `PUT`
  carrying `Stream-TTL` or `Stream-Expires-At` gets `400 Bad Request`.
- **A protocol `DELETE` is refused** with `405 Method Not Allowed`. The stream
  and its events are untouched.
- **Nothing is removed for having expired.** A stream that was given an expiry
  before you turned the switch on is read, written and listed as if it had none.

**Deleting a stream from Python has to say so.** `store.delete(path)` is refused
with `DeleteNotAllowed` too, because a management command run by hand is a Python
call and the likeliest way to lose a stream. `store.delete(path, force=True)` is
carried out; `force` does nothing while the switch is off, so a command that
rebuilds a stream by deleting and re-appending can pass it unconditionally.

Every store honours the switch the same way since `0.9.0`; before that only the
durable store did. Outside Django, pass it to the store yourself:
`StreamStore(permanent=True)` or `JsonlStreamStore(root, permanent=True)`. The
durable store reads the setting on every call, so `override_settings` in a test
takes effect immediately; the in-memory and file stores take it when
`get_store()` first builds them.

### Deleting a stream deletes its events

Whether the switch is on or off, `delete()` removes the stream, its entries, and
every event that no stream refers to any more. An event that also appears in
another stream is kept, because that stream still needs it. Nothing keeps a copy
of what goes: if the payloads matter, export the stream first, and treat your
database backups as the way back.

Events left behind by deletes from before this behaviour, or by anything else
that removed entries, can be cleared with a command:

```bash
python manage.py prune_orphan_events --dry-run   # count only
python manage.py prune_orphan_events             # delete them
```

It takes `--database` for a named alias and `--batch-size` (default 1000), as
`prune_outcomes` does. See [Deployment](deployment.md#retention-pruning-orphaned-events).

## Admin

`django_rakaia.admin` registers `Stream`, `StreamEvent`, and `StreamEntry` with
the Django admin so you can browse stored streams and inspect event payloads. To register your own concrete `StreamEvent` subclass
in the admin, call:

```python
from django_rakaia import register_stream_event_admin
from myapp.models import MyStreamEvent

register_stream_event_admin(MyStreamEvent)
```

## Appendix

**Appending to several streams at once, precisely.** Every append
`DjangoStreamStore` makes runs in its own `transaction.atomic(using=…)`
on the store's alias. Inside a caller's outer `atomic()` on that alias, that
block becomes a savepoint, so it can only commit when the outer one does.
Everything an append writes or advances rolls back with the outer block: the
`StreamEvent`, `StreamEventTag` and `StreamEntry` rows, the offset watermark's
`high` and `last_event_ts` (including the watermark row a path's first append
creates), `Stream.last_seq`, and `StreamProducer` state. Frames for live
subscribers are sent through `transaction.on_commit`, so a rolled-back append
publishes nothing. `append_many` (several events, one stream) and
`append_to_many` (one event, several streams) are single calls that do the same
thing on their own; an outer transaction is how to get several events on
several streams. Measured on SQLite and Postgres 16 on 18 November 2026.

**Writing many events, precisely.** Measured on Postgres 16 on 14 December 2026,
one stream, every write inside one outer `atomic()`, the live broadcast off: a
loop of `append` took 8.7 s for 1,000 events and 31.7 s for 3,000, at seven
statements each (a savepoint, the stream read, the watermark read and update,
two inserts, the release); `append_many` took 0.16 s, 0.39 s and 1.11 s for
1,000, 3,000 and 8,850, at those same seven statements for the whole batch. The
loop slows because each append locks the one `StreamOffsetWatermark` row inside
its own savepoint: per 100 appends, the locked read went from 0.022 s at the
start to 0.294 s by the 3,000th, and the update did the same. On a bare table,
3,000 rounds of a locked read and an update in one transaction stay flat, with
or without a savepoint per round; only both together slow down (0.063 s for the
first 100 rounds, 0.412 s for the last). Why Postgres pays for that pairing is
not measured here. `append_many` takes the lock once. Its statements are pinned
by `test_append_query_cost.py::test_append_many_is_flat_in_the_batch_size`.

**Indexes on event data, precisely.** `AddEventDataIndex(key)` runs
`CREATE INDEX [CONCURRENTLY] IF NOT EXISTS rakaia_event_data_<key>` on
`rakaia_streamevent`, over Django's own rendering of the key lookup
(`KeyTransform(key, "data")`, which on Postgres is `data -> 'key'`), so the
expression is the one the ORM writes and the planner can use it for `=` and `IN`
on that key. It then runs `ANALYZE rakaia_streamevent`: Postgres keeps no
statistics on an expression until its table is next analysed, and without them
the planner may pass the index by. On the restore below, a save's newest-link read
walked every entry (29–45 ms) with the index built but not analysed, and used it
(1.6 ms through the ORM, round trip included) once the table was analysed, which
took 263 ms. `ANALYZE` reads a bounded sample and on its own does not block reads
or writes; without `concurrently=True` the build already blocks writes until the
migration commits, and the analysis adds its time to that. A `->>` text lookup
(`__icontains` and the like) is a different
expression and does not use it. It adds nothing to Django's model state, as
`RunSQL` would not, so `makemigrations` for rakaia never sees it. A concurrent
build that failed leaves an invalid index behind; running the step again drops
and rebuilds it. Two apps naming the same key share one index, and reversing
either one's migration drops it; the name keeps the key's case, so `"Source"` and
`"source"` are two indexes. The key must be a plain name (letters, digits,
underscore). A squashed migration names the step by its module,
`django_rakaia.operations.AddEventDataIndex`, so that path is kept. The planner
matches the index because psycopg fills the key into the SQL on the client; a
project that turns on psycopg's server-side binding gets a generic plan that may
not use it. On SQLite, Django wraps the lookup in a `JSON_TYPE` test and binds the
path in the database, so no expression index can match, and the step does nothing
there. It still refuses `concurrently=True` inside a transaction on every
database, so a migration missing `atomic = False` fails in SQLite tests too.
Measured on 14 December 2026 on a Partisipa restore, one read of the
newest link edge for three sources over 27,138 events: 41.9 ms with no index,
0.13 ms with it; it built in 78 ms and takes 2.0 MB over 32,635 events. Tagging
the same events and reading by tag took 0.12 ms, at one more statement and about
0.6 ms per append. Covered by `tests/test_django_rakaia/test_event_data_index.py`.

**A store named by dotted path, precisely.** `get_store()` runs
`import_string` on the value, calls the result with no arguments, and checks the
returned object with `isinstance(store, rakaia.StreamServerStore)`. That protocol
is `runtime_checkable`, so the check sees that the methods exist and not their
signatures or behaviour. Run your store against the shared conformance suites to
see those. A path that does not import, something that is not callable, and a
result that is not a store each raise `ImproperlyConfigured`, and none of them is
cached, so correcting the setting works without a restart. The cache is keyed by
the setting's value, and `reset_store_cache()` drops it. `manage.py check` only
imports the path (`rakaia.E003` if that fails or the target cannot be called): it
does not build your store, since building may open connections or touch files, so
a result that is not a store shows up on the first `get_store()`.

**Permanent streams, precisely.** The rules live in `rakaia.stream_rules`, which
every store asks. The switch makes a store's expiry check report every stream as
live, which is the one question each read and write path
asks before reaping, so none of them reaps. A create is refused before anything
is written, including an idempotent re-create of a stream that already has the
same expiry. The protocol server refuses `DELETE` by calling the store's
`check_protocol_delete(path)` before `delete`. A `DELETE` of a stream that does not exist is still `404`, and the
`405` carries an `Allow` header without `DELETE` in it, whether the refusal came
from that check or from `delete()` itself. A stream that was given an expiry
earlier reports none (`get()` returns no TTL or expiry), so `HEAD` does not send
`Stream-TTL` or `Stream-Expires-At` for it. The two refusals are
`rakaia.ExpiryNotAllowed` (a `ValueError`, mapped to `400`) and
`rakaia.DeleteNotAllowed` (mapped to `405`), both in `STORE_FAILURE_STATUS`.
Copying a log onto a permanent store with `migrate_stream` fails on a source
stream that has an expiry, since the copy recreates it with that expiry.

**The orphan delete** runs in one transaction on the store's alias. It walks
the stream's entries 500 at a time, reading only ids: it deletes each batch of
entries, then the events from that batch that no entry points at any more, and
deletes the stream row (and its producer rows) last. An event fanned into
another stream still has an entry there and is kept. If any step fails, the
whole delete is rolled back. The offset watermark survives as before. If your
app subclasses `StreamEvent` (the `register_stream_event_admin(MyStreamEvent)`
pattern), deleting a stream costs one query per event instead: Django reads
each subclass row, payload included, before deleting it.

**A stream given an expiry before the switch** is treated as having none by
`create()` too, so re-creating it without an expiry returns it (a protocol `PUT`
answers `200`) instead of a `409` configuration conflict.
