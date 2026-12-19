# ADR 0010 — What crosses between the log and the framework

- **Status:** Accepted (Josh, 2026-12-15): item 2 option A, item 4 option A, item 7
  not now. Items 1, 2, 3 and 6 are built.
- **Date:** 2026-12-15
- **Deciders:** rakaia maintainers
- **Related:** [ADR 0002](./0002-framework-vs-protocol-server-boundary.md) (where the
  line is), [ADR 0007](./0007-an-outcome-is-recorded-where-the-cursor-is-committed.md),
  [ADR 0009](./0009-projecting-as-you-append.md); issues #287, #297, #408; a research
  note on waking consumers with Django Tasks, not yet published.

## Context

ADR 0002 says where the line between the **log** (durable streams: append, read, keep
order) and the **framework** (handlers, replay, consumers: what an event *means*) runs,
and a test now holds both sides to it. It does not say *what crosses the line*. Every
event crosses it twice: once on the way in, when a producer appends it with its
envelope, and once on the way out, when a handler or a consumer reads it back.

Reviewing the work that landed in December (writing and projecting in one step, sending
a batch to subscribers at once, indexing a key in event data, and the proposal to wake
consumers through Django Tasks) found that the crossing is mostly untyped, or rebuilt
each time someone needs it:

1. **The way in was typed "anything".** The store protocol and three of the four stores
   accepted any object as an append's options and read each field by name with a
   fallback. A misspelt option was silently ignored.
2. **The envelope has five spellings.** The same five facts about an event (its label,
   who and where it came from, its time, its tags, its correlation id) are carried by
   five different shapes on the way through, and one of them calls the label by another
   name. Each new path into the log copies them once more.
3. **Reading an event back is done by hand.** Four framework modules turn the stored
   bytes back into an event themselves, and only one of them says which event could not
   be read.
4. **An event's number in the stream is recomputed.** Handlers are chosen by an event's
   *seq* (its number counting from 0), but the log only hands out *offsets*, which are
   opaque and cannot be turned into a seq. Replay counts as it reads; writing and
   projecting in one step counts the whole stream again after every append to find the
   seq of its own event.
5. **The framework takes a store when it wants events.** Replay can only be started from
   a store, so writing and projecting in one step builds a pretend store around the one
   event it just wrote, and reaches into two private parts of the Django store.
6. **Optional abilities of a store are found two ways.** Some (reading by tag, waking a
   waiting reader) are named contracts a type checker understands. Others (a stream's
   creation stamp, a consumer cursor's stamp, listing streams) are found by asking for a
   method by name at run time, which a type checker cannot see and a typo defeats.
7. **"An append committed" has no single place to listen.** The live broadcast and the
   long-poll wake-up are each wired into the Django store's one write path by hand. The
   Tasks proposal would be a third.

None of these is a bug today. Each makes the next piece of work at the boundary more
expensive than it needs to be, and items 1, 3 and 6 are the kind that let a mistake
through quietly.

## Decision

**The seam between the log and the framework is a small set of named, typed values and
contracts, kept in the shared vocabulary that both sides may import.** Concretely:

1. **An append's options are `AppendOptions`, everywhere.** *Built:* every store, the
   protocol, and the helpers that pass options through now say so, and a test fails if
   one goes back to "anything".
2. **The envelope becomes one value** that every path in and out carries. *Decided*
   (Josh, 2026-12-15): option A in the appendix, a frozen `Envelope` with read-only
   views on messages and options. *Built*, ahead of item 5.
3. **Reading an event back is one function**, with one error that names the stream and
   seq. The replay pipeline's own event becomes a named value rather than a bare
   tuple.
4. **An event's seq is the log's to report.** *Decided* (Josh, 2026-12-15): option A
   in the appendix, computed on demand through an optional `seq_of(path, offset)`
   ability, with no schema change. Storing a count (option B) waits for a measured slow
   case. *Built:* `ReportsSeq`, on all three stores; `append_and_project` numbers the
   events it appended with it.
5. **The framework can be handed events, not only a store.** Replay over a list of
   messages becomes a public entry point; reading a stream and replaying it is that,
   plus a read. Writing and projecting in one step then needs no pretend store and no
   private parts of the Django store. *Built:* `replay_messages`, fed by
   `AppendResult.messages` (every message an append stored) and the store's public
   `using`.
6. **Optional store abilities are named contracts, never method names.** Each ability
   found today by name gets a contract beside the ones that already exist, and the code
   that asks for it checks the contract. A store written before the contract existed
   still qualifies, because the check is by shape, not by inheritance. A wrapper that
   forwards through `__getattr__` does not, because `isinstance` looks methods up
   without calling it. *Built* for the four methods, with an `UPGRADING.md` note.
   The `using` attribute in the Django consumer stays looked up by name: it is a
   setting (which database a store writes to), not an ability, and having none
   means "not database-backed".
7. **After an append commits, the Django half sends one announcement**, and the live
   broadcast and the proposed Tasks wake-up both listen to it, rather than each being
   wired into the write path by hand. The Postgres wake-up for long-polls stays where it
   is, because it must be sent *inside* the transaction. *Decided: not now* (Josh,
   2026-12-15). It is settled together with the Tasks proposal, and nothing is built for
   it until then. *Since* (2026-12-19): the Tasks wake-up is built as a third call beside
   the other two, so this item is still open.

Items 1, 3, 5 and 6 change no behaviour and add nothing a consumer must learn. Items 2
and 4 add names; item 7 is deferred.

## Consequences

- A store author reads one page of contracts to learn what crosses, instead of reading
  every caller.
- The next path into the log (a bulk import, a Tasks wake-up) reuses the envelope and
  the announcement instead of copying them.
- More of the shared vocabulary is public, which is a compatibility promise. Items 2
  and 5 add names; each goes through the usual export checklist.
- The import-direction test from ADR 0002 is unchanged. This ADR is about what the
  shared modules *say*, not which modules may import them.

## Appendix

### Measurements (2026-12-15, rakaia `main` before this ADR)

**Item 1, options typed `Any`.** `WritableStore.append` / `append_many`,
`JsonlStreamStore`, `DjangoStreamStore`, `StampedOffsetStore`, `append_if_changed`,
`append_and_project`, `decide_append(opts)` and `context.tags_and_correlation`. The
in-memory `StreamStore` and `plan_appends(items=...)` already said
`AppendOptions | None`. `decide_append` and `plan_appends` read nine option fields, 13 times,
with `getattr(opts, name, default)`. partisipa-import builds every options value with
`AppendOptions(...)` (measured: `git grep` on `origin/develop`).

**Item 2, the five spellings of the envelope.**

| Shape | Where | Label field |
|---|---|---|
| `AppendOptions` | `rakaia.types`, producer side | `label` |
| `PlannedWrite` | `rakaia.append_decision`, after the rules | `label` |
| `NewEvent` | `django_rakaia.django_store`, the row to write | `event_type` |
| `write_enveloped_event(**kw)` | `django_rakaia.django_store`, a `@stream_model` save with no streams to write to | `label` |
| `StreamMessage` | `rakaia.types`, read side | `label` |

Each carries `metadata`, `event_ts`, `tags`, `correlation_id` beside the label.
`StreamMessage` also carries transport fields (`data`, `offset`, `timestamp`), and
`AppendOptions` carries protocol fields (`seq`, `content_type`, `producer_*`, `close`),
so neither is the envelope alone.

**Item 3, decoding by hand.** `json.loads(msg.data)` in `replaying._decode_event`,
`projections.project_latest`, `history.history_effects` and `registration_log`.
Only `replaying` raised `UndecodableEventError` with the stream and seq; the two
projection builders raised a bare `json.JSONDecodeError`. (`append.append_if_changed`
also calls `json.loads`, but on the bytes it is about to write, not a stored event; and
the protocol server's `read_body` decodes stored messages to reshape a JSON read, which
is the server's side of the line, not the framework's.) `PipelineEvent = tuple[int,
str, dict]`. `merge_replay` also called each event's count in its stream `offset`, in a
local name and two error messages; it is a seq.

Built as `rakaia.decoding.decode_event`, which takes whatever the caller knows (stream,
seq, offset) and puts it in the error, and `PipelineEvent` as a `NamedTuple` of `seq`,
`event_match` and `event`. `event_match` rather than "subject", because it is the value
`replay(event_match=...)` takes and the glossary's subject is the aggregate id.

**Items 4 and 5, `append_and_project`** (`django_rakaia/replay.py`, #425). It calls
`chosen._using` and `chosen._just_appended(...)`; the latter runs
`stream.entries.count()` while holding the stream's row lock, to learn the first
seq of the events just written. On Postgres that count reads every entry of the
stream (inferred, not measured: there is no stored count, and `COUNT(*)` on an indexed
foreign key is an index scan of the stream's entries). It wraps the result in
`_JustAppended`, a `ReadableStore` holding one append's messages, to call
`replay_numbered_from`. `AppendResult.message` holds one message even when a JSON
stream split an array into several.

**Item 6, abilities found by name.** `get_generation` (`subscription.generation_of`,
`StampedOffsetStore.__init__`, `migrate`), `load_generation` / `commit_generation`
(`Consumer.run`), `adopt_generation` and `list_paths` (`migrate`), and the `using`
attribute (`django_rakaia.consumer`). Already contracts: `TaggedReads`,
`SignalsNewMessages`, `CursorStore` (`get_current_offset`, which `migrate` nonetheless
looks up by name), `OutcomeStore`.

**Item 7, after-commit listeners.** `django_store.write_events` calls `_publish`
(channels broadcast, which defers to `transaction.on_commit`) and `notify_readers`
(Postgres `NOTIFY`, delivered at commit by Postgres itself). The Tasks proposal adds an
enqueue "next to the live broadcast the append already sends on commit".

### Options for item 2 (the envelope)

- **A. A frozen `Envelope` value in `rakaia.types`** (`label`, `metadata`, `event_ts`,
  `tags`, `correlation_id`). `StreamMessage.envelope` and `AppendOptions.envelope` are
  read-only properties built from the existing fields, so nothing that reads or writes
  those fields changes; `PlannedWrite` and `NewEvent` hold one. *Recommended*: it adds
  one name, breaks nothing that reads these fields, and gives #287 (event id,
  causation, schema version) one place to land. *Chosen.* Building a `PlannedWrite`
  from the five separate fields stops working; accepted without a deprecation step (Josh, 2026-12-15), because rakaia's only
  known consumer does not build one.
- **B. Move the fields** off `StreamMessage` and `AppendOptions` into the value. Cleaner,
  but every consumer that reads `msg.label` breaks, for a tidiness gain.
- **C. Leave it**, and document the five shapes. Cheapest; #287 then adds three more
  fields to five places.

### Options for item 4 (seq)

- **A. Compute on demand**: an optional `seq_of(path, offset)` ability. The Django
  store answers with a count of entries at or below the offset, the in-memory store with
  an index. No schema change; costs a count where it is asked for.
- **B. Store it**: a per-stream entry count on the stream row, updated under the lock
  the append already holds, and reported on `AppendResult`. Constant-time, but it is a
  migration and a Tier 2 change for anyone reading the stream model.
- *Recommendation:* A, until a measured slow case asks for B. *Chosen.*

Measured for item 4 (2026-12-17, Postgres 16 in podman on this workstation, one stream
of 100,003 entries, 30 runs each after `ANALYZE`): `seq_of` at the stream's tail took
7.05 ms median (17.39 ms max); the count `append_and_project` used on `main` before
items 5 and 4, a full count plus fetching the newest entry, took 12.09 ms median (23.08 ms max); `seq_of` on a
10-entry stream took 1.82 ms. Not the slow case that would justify option B.

### Names that mean two things

Found while reviewing this seam; the glossary now records each. Renaming code is out of
scope here, so each line says what the docs do about it.

| Word | Meanings in the code | Resolution |
|---|---|---|
| offset / seq | The glossary said they were the same number (0, 1, 2…). An offset is the log's opaque token; a seq is the framework's count. | Glossary split into two entries (2026-12-15). |
| seq | An event's seq; the protocol's `Stream-Seq` (`AppendOptions.seq`, an opaque string); `producer_seq` (an int). | Glossary *Seq* names the other two. |
| position | ADR 0009 and parts of the code say "position" for seq; the glossary bans it. | This ADR says seq. ADR 0009 left as accepted. |
| cursor | A consumer's saved offset and stamp; `CursorStore`, a store that reports its *head*; the protocol's cache-key cursor. | Glossary *Cursor* names all three. `CursorStore` would read better as a store that "reports its head"; a rename is a public-name change and is not proposed. |
| watermark | Glossary: the Django offset counter. 25 docstrings and docs used it for a consumer's cursor. | Consumer docs, library docstrings and examples now say cursor (2026-12-15); some test docstrings still say watermark. `docs/whats-new.md` keeps the word in its earlier sections, which are not rewritten, and so do accepted ADRs and dated research notes. |
| generation | A stream's stamp (a uuid, `get_generation`); the comments in the in-memory store also called the first field of its offset, `read_seq` (a count of recreations), an "offset generation". | Glossary *Offset* and the store's comments now say `read_seq`. |
| stamp | A stream's generation; `StampedOffsetStore`'s whole-app restore stamp; the event time a store fills in (`own_stamp`). | Glossary says "stream stamp" when the first is meant. |
| label | `label` on every envelope shape but the Django row and `NewEvent`, which say `event_type`. | Glossary *Envelope* notes it. `Envelope` (item 2) says `label`; the Django row keeps its column name. |
| subject | What a row is about (glossary); the string a registration is matched against; what an outcome is about (`Consumer.subject_of`). | Glossary *Subject* names the two narrower uses. |
| opts / options | `decide_append(opts)`, everywhere else `options`. | Renamed to `options` (2026-12-15); `decide_append` is not exported. |

### Order of work

Each step is one pull request under about 400 lines, stacked in this order:

1. Item 1, with this ADR. Built.
2. Abilities as contracts (item 6). Built.
3. One decode function and a named pipeline event (item 3). Built.
4. Replay over messages; `append_and_project` stops reaching into the store (item 5).
   Built.
5. The envelope value (item 2), built ahead of step 4; then `seq_of` (item 4). Built.
   Item 7 waits for the Tasks proposal.
