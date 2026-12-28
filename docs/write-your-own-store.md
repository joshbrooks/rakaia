# Write your own store

A store is where streams are kept. rakaia ships three: one in memory, one in
files, one in a Django database. If your events have to live somewhere else, you
write the fourth, and it only has to do the storing. The rules that say whether an
append is allowed, what it becomes, and how a read is cut into pages are plain
functions exported from `rakaia`, the same ones the built-in stores call, so your
store cannot disagree with them about what an append means.

When it is written, you hold it to the same checks as the built-in ones. The check
is a ready-made set of tests that ships inside the package: you point it at your
store and run pytest.

## A small store

This one keeps everything in Python lists. Swap the lists for your database and
the shape stays the same: ask the rules, then save what they say. It is a store
for `replay()` and producers only: it never closes a stream (an append with
`close=True` is stored and the close ignored) and keeps no producer state, so
producer fencing is not supported. The appendix shows what to add.

```python
import time

from rakaia import (
    AppendResult,
    Offset,
    StreamFacts,
    StreamMessage,
    StreamNotFound,
    page_of,
    plan_appends,
)


class ListStore:
    def __init__(self):
        self._messages = {}  # path -> list of StreamMessage
        self._generation = {}  # path -> text that changes when it is recreated
        self._last_stamp = {}  # path -> the last event time this store gave out
        self._offset = 0  # never goes back, even when a stream is recreated
        self._created = 0

    def has(self, path):
        return path in self._messages

    def create(self, path):
        if path not in self._messages:  # creating twice changes nothing
            self._created += 1
            self._messages[path] = []
            self._generation[path] = str(self._created)

    def delete(self, path):
        self._generation.pop(path, None)
        return self._messages.pop(path, None) is not None

    def get_generation(self, path):
        return self._generation.get(path)

    def append(self, path, data, options=None):
        return self.append_many(path, [(data, options)])[0]

    def append_many(self, path, events):
        events = list(events)
        if path not in self._messages:
            raise StreamNotFound(path)

        # Ask the rules. A refusal raises here, before anything is stored.
        plan = plan_appends(
            # No closed streams or sequences here, but a count is cheap, so give it
            # always rather than only when `asks_for_count` says a batch needs it.
            StreamFacts(message_count=len(self._messages[path])),
            [options for _data, options in events],
            payloads=[data for data, _options in events],
            now=time.time(),
        )

        # Give each write its event time, then save what the plan says.
        writes, stamp = plan.stamped(self._last_stamp.get(path), time.time())
        if stamp is not None:
            self._last_stamp[path] = stamp
        results = []
        for verdict, write in zip(plan.verdicts, writes, strict=True):
            stored = []
            for payload in write.payloads if write else ():
                self._offset += 1
                message = StreamMessage(
                    data=payload,
                    offset=Offset(f"{self._offset:016d}"),
                    timestamp=time.time(),
                    event_ts=write.event_ts,
                    label=write.label,
                    metadata=write.metadata,
                    tags=write.tags,
                    correlation_id=write.correlation_id,
                )
                self._messages[path].append(message)
                stored.append(message)
            results.append(
                AppendResult(
                    message=stored[-1] if stored else None,
                    messages=tuple(stored),
                    producer_result=verdict.producer_result,
                )
            )
        return results

    def read(self, path, offset=None, *, limit=None):
        if path not in self._messages:
            raise StreamNotFound(path)
        after = [
            m
            for m in self._messages[path]
            if not offset or offset == "-1" or m.offset > offset
        ]
        return page_of(after, limit)

    def get_current_offset(self, path):
        if path not in self._messages:
            return None
        messages = self._messages[path]
        return messages[-1].offset if messages else Offset(f"{self._offset:016d}")
```

Three things are worth knowing before you change it:

- **`plan_appends` does the thinking.** It checks the body, the tags, the
  content type and the `Stream-Seq`, and answers for the whole batch at once: if
  any of those is wrong it raises and nothing is stored. An item the producer fence
  refuses, or one sent to a closed stream, does not raise; its verdict says not to
  write it and the rest of the batch is still written. Your code never inspects an
  `AppendOptions` itself.
- **An offset is a token you invent.** Readers hand it back to you and compare it
  with `>` as text, so it must sort the way the messages were written. Zero-padded
  numbers do; plain numbers do not (`"9" > "10"`). `Offset(...)` changes nothing when
  it runs; it tells a type checker that this text is a position.
- **`read` takes a page size.** `page_of` refuses a size below one, cuts the
  page and says whether any messages were left over.

## Hold it to the same checks

Write one test file. It names your store and nothing else:

```python
import pytest
from my_store import ListStore

from rakaia.testing.store_contract import StoreContract


class TestListStore(StoreContract):
    @pytest.fixture
    def store(self):
        return ListStore()
```

Install pytest (`pip install pytest`; rakaia does not install it for you) and run
`pytest`. Every check the in-memory and database stores pass now runs against
yours, and a failure names the rule you broke. If the store is more than a
framework store, there is a suite for each of the other jobs:

| Your class does this | Run this suite | It holds you to |
|---|---|---|
| Keeps streams for `replay()` and producers | `rakaia.testing.store_contract.StoreContract` | `WritableStore` and `CursorStore` |
| Backs the protocol server | `rakaia.testing.server_store_contract.ServerStoreContract` | `StreamServerStore` |
| Applies effects to tables | `rakaia.testing.executor_contract.ExecutorContract` | `Executor` |
| Records what a consumer did with each event | `rakaia.testing.outcome_store_contract.OutcomeStoreContract` | `OutcomeStore` |
| Answers a handler's lookups | `rakaia.testing.projection_reader_contract.ProjectionReaderContract` | `ProjectionReader` |
| Can return the events carrying given tags | `rakaia.testing.tagged_reads_contract.TaggedReadsContract` | `TaggedReads` |

`TaggedReads` is optional: a protocol server store does not need it, and
`ServerStoreContract` does not ask for it. Give your store `read_tagged(path, *tags,
newest_first=False, limit=None)` to let a caller fetch the events carrying every one
of the tags. It must not extend the stream's TTL
window, and `check_tagged_read` and `pick_tagged` (both exported from `rakaia`) hold the
argument checks and the matching the built-in stores share.

Five more abilities are optional, and each has a contract a caller checks with
`isinstance`, so a store qualifies by having the method, without inheriting
anything:

| Give your store | And it is | Which lets |
|---|---|---|
| `get_or_create(path, ...)` | `ReportsCreated` | the protocol server tell the slower of two clients creating one stream that it already existed |
| `get_generation(path)` | `ReportsGeneration` | a consumer notice its stream was deleted and created again, and `StampedOffsetStore` wrap it |
| `adopt_generation(path, generation)` | `AdoptsGeneration` | `migrate_stream` keep a copied stream's stamp, so consumers resume |
| `list_paths()` | `ListsStreams` | `migrate_all` find every stream to copy |
| `seq_of(path, offset)` | `ReportsSeq` | a caller learn an event's position without reading the stream |

A store without one still works; the caller takes its "cannot" branch.
[ADR 0010](adr/0010-what-crosses-between-the-log-and-the-framework.md) says why the
check is by contract rather than by method name. A cursor store
for consumers has the same kind of extra: `load_generation` and
`commit_generation` make it `KeepsGeneration`.

One check sets the clock by replacing `time.time`, so a store that reads the
time any other way (`from time import time`, `datetime.now()`) fails the
event-time checks for no visible reason: call `time.time()`.

The module paths under `rakaia.testing` are part of the supported surface, like the
names in `rakaia.__all__`. See [the public API](public-api.md).

## Appendix

### Which names to build from

All of these import from `rakaia`; the signatures are in the
[API reference](api-reference.md#writing-your-own-store-or-executor).

| Name | What a store or executor does with it |
|---|---|
| `plan_appends`, `StreamFacts` | Decide a batch of appends. `StreamFacts` is what you know about the stream: whether it is closed and by which producer, its content type, its last `Stream-Seq`, and how many messages it holds. |
| `asks_for_count` | Whether any append in a batch states an `expected_count`. Only then must you count the stream for `StreamFacts.message_count`, and count it while holding the lock your append takes, or a write can land between the count and the append. Leaving it out when asked raises `ValueError`. |
| `AppendPlan`, `AppendVerdict`, `PlannedWrite` | What `plan_appends` returns: one verdict and one write (or `None`) per item, plus what the stream becomes afterwards (`last_seq`, `close`, `closed_by`, `producer_commits`). A verdict's `producer_result` is a `ProducerAccepted` when a producer-fenced append is written, and its `proposed_state` is what to save. |
| `plan_initial_write` | The same, for the body of a create. |
| `page_of`, `check_page_size` | Cut a page for `read(limit=...)`. `page_of` checks the size itself; call `check_page_size` alone to refuse a bad size before any side effect, such as extending a TTL. |
| `check_tagged_read`, `pick_tagged` | For `read_tagged`: `check_tagged_read(tags, limit)` refuses no tags, a bad tag or a limit below 1 and returns the cleaned tags; `pick_tagged(messages, tags, newest_first=..., limit=...)` keeps the messages carrying every tag, in the order asked, cut to the limit. |
| `apply_effects` | An executor supplies four writes (an upsert, a run of updates, a delete, a retire) and this runs them in the right order with `Ref` values filled in. |
| `UpsertOutcome`, `RowAccessor`, `ApplyReport` | The types `apply_effects` takes and returns. |
| `OnDriftPolicy` | The type of `replay(on_drift=...)`, for a wrapper that forwards it. |
| `decide_create`, `StreamConfig` | Decide a create: a new stream, the same stream asked for again (answer with it unchanged), or `StreamConfigConflict` for a different one at the same path. Pass `None` as the existing stream when there is none or it has expired. |
| `decide_close`, `CloseVerdict` | Decide a close, plain or producer-fenced, and whether it counts as activity for the TTL window. |
| `is_expired`, `check_expiry_allowed`, `reported_expiry` | Whether a stream has aged out by TTL or absolute expiry; whether a permanent store may accept one; and the TTL and expiry `get` reports. |
| `check_delete`, `check_protocol_delete` | Whether a `delete()` from Python, or a client's `DELETE`, may remove a stream. |
| `is_producer_state_expired` | Whether saved producer state is old enough to treat as absent. |
| `own_stamp`, `clean_tags` | The event time a store stamps, and tags cleaned and sorted. `AppendPlan.stamped` stamps and `AppendOptions` cleans tags, so only a store that writes one event to several streams calls these itself. |
| `MAX_TAG_LENGTH`, `MAX_CORRELATION_ID_LENGTH` | How wide a column must be to hold a tag or a correlation id. |
| `outcome_order` | The order `OutcomeStore.latest` returns outcomes in, for an outcome store of your own. |

`InMemoryProjections` is a complete executor and reader built on `apply_effects`,
and the closest thing to a worked example of one.

### A store with closed streams and producers

`plan_appends` already handles a closed stream, a producer's epoch and sequence, and
`Stream-Seq`. To use them, fill in `StreamFacts` from what you stored and pass the
saved state of each producer id in the batch as `producer_states`. Afterwards store
`plan.last_seq`; if `plan.close` is set, mark the stream closed with `plan.closed_by`;
and save the `proposed_state` of each `ProducerAccepted` in `plan.producer_commits`.
For each item, return an `AppendResult` whose `messages` are the ones the item became,
oldest first, with `message` the last of them; whose `producer_result` is the verdict's;
and whose `stream_closed` is `write.close` when the item was written and
`verdict.stream_closed` when it was not. The `ServerStoreContract` suite checks all
of it.

A store for the protocol server also has to decide expiry, re-creating with a
different configuration, closing and deleting. Those rules are exported too
(`decide_create`, `decide_close`, `is_expired`, `check_delete` and the rest in the
table above): the rules the built-in stores are built on. The next section has a
whole store built from them.

### A store the protocol server can run on

This one keeps everything in memory, like the small store above, and does the rest
of what a protocol server asks: content types, an initial body, closing (plain and
producer-fenced), producer fencing, a TTL that slides with activity and an absolute
expiry, deletes, and a switch that makes every stream permanent. Every rakaia name
it uses comes from `from rakaia import …`, and it passes `ServerStoreContract` and
`StoreContract` as printed.

```python
import time
from dataclasses import replace

from rakaia import (
    AppendResult,
    CloseResult,
    InvalidOffset,
    Offset,
    ProducerAccepted,
    Stream,
    StreamConfig,
    StreamFacts,
    StreamMessage,
    StreamNotFound,
    check_delete,
    check_page_size,
    check_protocol_delete,
    decide_close,
    decide_create,
    is_expired,
    is_producer_state_expired,
    page_of,
    plan_appends,
    plan_initial_write,
    reported_expiry,
)


def _offset(n):
    return Offset(f"{n:016d}")


class ServerListStore:
    def __init__(self, *, permanent=False):
        self.permanent = permanent
        self._streams = {}  # path -> Stream (metadata, kept up to date here)
        self._messages = {}  # path -> list of StreamMessage
        self._producers = {}  # path -> {producer id: saved producer state}
        self._last_stamp = {}  # path -> the last event time this store gave out
        self._offset = 0  # never goes back, even when a stream is recreated
        self._created = 0

    async def run_sync(self, fn, *args, **kwargs):
        return fn(*args, **kwargs)  # nothing here blocks

    # -- looking a stream up -------------------------------------------------

    def _live(self, path):
        """The stream at `path`, or None; an expired one is dropped first."""
        stream = self._streams.get(path)
        if stream is not None and is_expired(
            stream.ttl_seconds,
            stream.expires_at,
            stream.last_activity_at,
            now=time.time(),
            permanent=self.permanent,
        ):
            self._drop(path)
            return None
        return stream

    def _require(self, path):
        stream = self._live(path)
        if stream is None:
            raise StreamNotFound(f"Stream not found: {path}")
        return stream

    def _drop(self, path):
        self._streams.pop(path, None)
        self._messages.pop(path, None)
        self._producers.pop(path, None)

    def _touch(self, stream):
        if stream.ttl_seconds is not None:
            self._streams[stream.path] = replace(stream, last_activity_at=time.time())

    def has(self, path):
        return self._live(path) is not None

    def get(self, path):
        stream = self._live(path)
        return None if stream is None else self._reported(stream)

    def _reported(self, stream):
        ttl_seconds, expires_at = reported_expiry(
            stream.ttl_seconds, stream.expires_at, permanent=self.permanent
        )
        return replace(stream, ttl_seconds=ttl_seconds, expires_at=expires_at)

    def get_generation(self, path):
        stream = self._live(path)
        return None if stream is None else stream.generation

    def get_current_offset(self, path):
        stream = self._live(path)
        return None if stream is None else stream.current_offset

    def list_paths(self):
        return [path for path in list(self._streams) if self._live(path) is not None]

    # -- creating, closing, deleting -----------------------------------------

    def create(
        self,
        path,
        *,
        content_type=None,
        ttl_seconds=None,
        expires_at=None,
        initial_data=None,
        closed=False,
    ):
        existing = self._live(path)
        requested = StreamConfig(content_type, ttl_seconds, expires_at, closed)
        if not decide_create(
            path,
            None
            if existing is None
            else StreamConfig(
                existing.content_type,
                existing.ttl_seconds,
                existing.expires_at,
                existing.closed,
            ),
            requested,
            permanent=self.permanent,
        ):
            return self._reported(existing)

        now = time.time()
        self._created += 1
        self._streams[path] = Stream(
            path=path,
            content_type=content_type,
            current_offset=_offset(self._offset),
            ttl_seconds=ttl_seconds,
            expires_at=expires_at,
            created_at=now,
            last_activity_at=now,
            closed=closed,
            generation=str(self._created),
        )
        self._messages[path] = []
        self._producers[path] = {}
        if initial_data:
            try:
                self._save(path, plan_initial_write(content_type, initial_data))
            except Exception:
                self._drop(path)  # a bad body creates nothing
                raise
        # Not `get`: a stream created with ttl_seconds=0 has already expired,
        # and create still returns it.
        return self._reported(self._streams[path])

    def close_stream(
        self, path, *, producer_id=None, producer_epoch=None, producer_seq=None
    ):
        stream = self._live(path)
        if stream is None:
            return None
        fenced = None not in (producer_id, producer_epoch, producer_seq)
        verdict = decide_close(
            closed=stream.closed,
            closed_by=stream.closed_by,
            producer=(producer_id, producer_epoch, producer_seq) if fenced else None,
            producer_state=self._producer_state(path, producer_id) if fenced else None,
            now=time.time(),
        )
        if verdict.close:
            if isinstance(verdict.producer_result, ProducerAccepted):
                self._commit(path, verdict.producer_result)
            stream = replace(
                stream, closed=True, closed_by=verdict.closed_by or stream.closed_by
            )
            self._streams[path] = stream
        if verdict.touch:
            self._touch(stream)
        return CloseResult(
            final_offset=stream.current_offset,
            already_closed=verdict.already_closed,
            producer_result=verdict.producer_result,
        )

    def check_protocol_delete(self, path):
        check_protocol_delete(path, permanent=self.permanent)

    def delete(self, path, *, force=False):
        check_delete(path, permanent=self.permanent, force=force)
        existed = path in self._streams
        self._drop(path)
        return existed

    def touch(self, path):
        stream = self._live(path)
        if stream is not None:
            self._touch(stream)

    # -- appending -----------------------------------------------------------

    def append(self, path, data, options=None):
        return self.append_many(path, [(data, options)])[0]

    def append_many(self, path, events):
        events = list(events)
        if not events:
            return []
        stream = self._require(path)
        producer_ids = {
            o.producer_id for _d, o in events if getattr(o, "producer_id", None)
        }
        plan = plan_appends(
            StreamFacts(
                closed=stream.closed,
                closed_by=stream.closed_by,
                content_type=stream.content_type,
                last_seq=stream.last_seq,
                message_count=len(self._messages[path]),
            ),
            [options for _data, options in events],
            payloads=[data for data, _options in events],
            producer_states={p: self._producer_state(path, p) for p in producer_ids},
            now=time.time(),
        )
        messages = self._save(path, plan)
        for accepted in plan.producer_commits.values():
            self._commit(path, accepted)
        stream = replace(self._streams[path], last_seq=plan.last_seq)
        if plan.close:
            stream = replace(stream, closed=True, closed_by=plan.closed_by)
        self._streams[path] = stream
        if plan.writes_anything:
            self._touch(stream)
        return [
            AppendResult(
                message=stored[-1] if stored else None,
                messages=stored,
                stream_closed=write.close if write else verdict.stream_closed,
                producer_result=verdict.producer_result,
            )
            for verdict, write, stored in zip(
                plan.verdicts, plan.writes, messages, strict=True
            )
        ]

    def _save(self, path, plan):
        """Store each write the plan made; per item, the messages it became."""
        writes, stamp = plan.stamped(self._last_stamp.get(path), time.time())
        if stamp is not None:
            self._last_stamp[path] = stamp
        results = []
        for write in writes:
            stored = []
            for payload in write.payloads if write else ():
                self._offset += 1
                message = StreamMessage(
                    data=payload,
                    offset=_offset(self._offset),
                    timestamp=time.time(),
                    event_ts=write.event_ts,
                    label=write.label,
                    metadata=write.metadata,
                    tags=write.tags,
                    correlation_id=write.correlation_id,
                )
                self._messages[path].append(message)
                stored.append(message)
            if stored:
                self._streams[path] = replace(
                    self._streams[path], current_offset=stored[-1].offset
                )
            results.append(tuple(stored))
        return results

    def _producer_state(self, path, producer_id):
        saved = self._producers.get(path, {})
        state = saved.get(producer_id)
        if state is not None and is_producer_state_expired(state, now=time.time()):
            del saved[producer_id]
            return None
        return state

    def _commit(self, path, accepted):
        if accepted.proposed_state is not None:
            self._producers[path][accepted.producer_id] = accepted.proposed_state

    # -- reading -------------------------------------------------------------

    def _after(self, path, offset):
        messages = self._messages[path]
        if not offset or offset == "-1":
            return list(messages)
        if len(offset) != 16 or not offset.isdigit():
            raise InvalidOffset(f"Not an offset from this store: {offset}")
        return [m for m in messages if m.offset > offset]

    def read(self, path, offset=None, *, limit=None):
        stream = self._require(path)
        check_page_size(limit)
        self._touch(stream)  # a read is activity for the TTL window
        return page_of(self._after(path, offset), limit)

    def peek(self, path, offset):
        self._require(path)
        return self._after(path, offset)  # no touch: a long-poll tick is not activity
```

What is worth knowing about it:

- **An expired stream counts as absent.** `_live` drops it before anything else
  looks, so `decide_create` is handed `None` and a create at that path makes a new
  stream rather than comparing against a dead one.
- **`create` returns the stream it made, not `get`.** A stream created with
  `ttl_seconds=0` has already expired by the time `get` would look, and a create
  must still return it.
- **Offsets come from one counter that never goes back,** so a stream deleted and
  created again keeps numbering above where it left off. Anything not shaped like
  this store's offsets is refused with `InvalidOffset`.
- **`read` counts as activity for the TTL window and `peek` does not.** `peek` is
  for a caller that only looks, and looking must not keep a stream alive.

To hold it to both suites:

```python
import pytest

from my_server_store import ServerListStore
from rakaia.testing.server_store_contract import ServerStoreContract
from rakaia.testing.store_contract import StoreContract


class TestServerListStore(ServerStoreContract):
    @pytest.fixture
    def store(self):
        return ServerListStore()


class TestServerListStoreAsAStore(StoreContract):
    @pytest.fixture
    def store(self):
        return ServerListStore()
```

### Running a suite without pytest installed

`import rakaia` and `import rakaia.testing` never need pytest. Importing a suite
does (all but `outcome_store_contract`), and if pytest is missing it fails with a
message saying to install it.
