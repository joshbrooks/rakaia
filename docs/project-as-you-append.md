---
icon: lucide/zap
---

# Show a change on the next page

A web page that records a decision as an event usually wants the very next page to
show it. When the tables are filled later, by a replay or a consumer, the next page
can show the old state for a moment. `append_and_project` closes that gap: it
appends the event and runs the stream's handlers on it in the same database
transaction.

```python
import json

from django_rakaia import append_and_project
from rakaia import AppendOptions

appended, projected = append_and_project(
    f"requests:{request_id}",
    json.dumps({"kind": "APPROVED", "by": user.username}).encode(),
    AppendOptions(label="approved"),
)
```

When it returns, the event is in the stream and the rows its handlers write are in
the tables. If any handler raises, neither the event nor the rows are kept, and the
exception reaches you. So the stream never holds an event whose rows are missing.

Some refusals come back as a result rather than an exception, exactly as from a plain
append: a closed stream, or a producer retry the stream has already seen. Nothing is
written or projected then, and `appended.message` is `None`, so check it before
telling the user the change was saved.

## What stays the same

- **The handlers are the ones a rebuild runs.** The version of each handler is
  chosen by the event's position in the stream, exactly as a full replay would
  choose it, so rebuilding the tables later gives the same rows.
- **Consumers still see the event.** A consumer that follows the same stream will
  apply the same effects again. Handlers already have to tolerate that, because a
  consumer can see any event twice.
- **Emails and other outside effects are not sent.** They come back on
  `projected.external`, as they do from a replay, for you to send after the
  transaction has committed.

## Limits

- **Later stages see only what is already in the tables.** A stage 1 handler or a
  reducer reads the rows as they stand, plus what the earlier stages wrote for this
  event. That is what a replay starting partway through a stream sees, and it is
  enough when the earlier events have already been projected.
- **It needs the database store.** With `RAKAIA_STORE = "memory"` or `"jsonl"` the
  event could not be rolled back with the rows, so the call raises `TypeError`
  rather than appending.
- **The stream must exist.** Create it first, as with any append.
- **Every event must be one the handlers can read.** Closing a stream with an empty
  body stores an empty event, which a replay cannot decode, so here the call raises
  and the stream is not closed. Close it with `store.close_stream(path)` instead.
- **One writer at a time on SQLite.** The transaction stays open while handlers run.
  On Postgres that holds up only appends to the same stream; on SQLite it holds up
  every write to the database.

## Appendix

**Signature.** `append_and_project(stream_path, data, options=None, *, store=None,
handler_registry=None, upcaster_registry=None, event_match=None, on_drift="warn")`
returns `(AppendResult, ReplayResult)`. `data` and `options` are what
`DjangoStreamStore.append` takes. `store` defaults to `get_store()` and must be a
`DjangoStreamStore`; the other keywords mean what they mean to `replay_stream`.

**The database alias.** The transaction, the `DjangoExecutor` and the
`DjangoProjectionReader` all use the store's alias, so
`append_and_project(..., store=DjangoStreamStore(using="other"))` writes the event and
the rows to `other` and touches nothing on `default`. Each of the three has a test in
`tests/test_django_rakaia/test_append_and_project.py` that fails when its `using=` is
removed.

**Which events are projected.** The append holds the stream's row lock until the
transaction ends, so the newest messages in the stream are the ones this call stored.
There is one per element when a JSON stream splits an array, and each is projected at
its own position. Positions are counted as `replay()` counts them: the 0-based index
in `store.read(path)`.

**A repeated producer append.** When fencing answers a retry as a duplicate, nothing is
written, so nothing is projected: the result is `(AppendResult(message=None, ...),
ReplayResult())`.

**How it differs from `fold_events`.** `fold_events` runs the same handlers on events
you pass it, but you append them yourself, supply their position as `start_seq`, and
provide the transaction; its executor defaults to the `default` alias. This does all
three from the store.

**Why it is not in the core.** The core package cannot see a transaction
(`tests/test_rakaia/test_tier_boundary.py`), and without one a failing handler would
leave the event behind. See [ADR 0009](adr/0009-projecting-as-you-append.md).
