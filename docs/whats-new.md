---
icon: lucide/sparkles
---

# What's new — a guided tour

New here and evaluating rakaia? This page is the fast path. It walks the
capabilities added most recently, each with the problem it solves, a small
snippet, and a **one-command demo you can run to prove it** — no setup beyond
`just install`.

Rakaia is a [Durable Streams protocol](protocol.md) server plus a Django
integration. On top of the raw stream it adds an **event-sourcing layer**: your
[projections](glossary.md#projection) (database rows) are *derived* from an
append-only [event log](glossary.md#stream) by pure,
[versioned handlers](glossary.md#versioned-handler), so you can
[replay](glossary.md#replay) history and get time-correct results instead of
whatever today's code would compute. The features below are what make that
practical to adopt. Linked terms above (and any that trip you up) are defined in
the [glossary](glossary.md).

The whole system is this one loop — every feature below is a refinement of a
piece of it (unfamiliar words are in the [glossary](glossary.md)):

```mermaid
flowchart LR
  W["Your model<br/>.save()"] -->|emit| S[("Stream<br/>append-only log")]
  S -->|replay| U["Upcasters<br/>normalise old events"]
  U --> H["Versioned handlers<br/>pure: event → Effect"]
  H --> X{Executor}
  X -->|"update_or_create / delete"| P[("Projection<br/>your tables")]
  X -.->|dry-run| C["CollectingExecutor<br/>records, zero writes"]
```

## Run the whole tour at once

```bash
just install     # sync all dependency groups
just demo        # runs the scripted demos end-to-end, with narration
```

`just demo` runs the two headless demos below and then points you at the two live
SSE demos. To jump straight to one, use its command from the table.

| Example | Proves | Command |
|---|---|---|
| [`orders`](../examples/orders/) | Versioned handlers, upcasters, replay, dry-run | `just orders-demo` |
| [`formkit_submissions`](../examples/formkit_submissions/) | Projections/fan-out, `reconcile_children`, migration parity | `just formkit-demo` |
| [`formkit_submissions` (stream)](../examples/formkit_submissions/) | Arrow-flip: append log = source of truth → projection | `just formkit-stream-demo` |
| [`chat`](../examples/chat/) | `@stream_model`, multi-stream events, live SSE | `just dev` → http://localhost:8000 |
| [`polyglot`](../examples/polyglot/) | Language-scoped streams, live-editable translations | `just polyglot-dev` → http://localhost:8001 |

Going deeper? Several **design spikes** exercise the advanced replay features on
a real (Partisipa) form pipeline — staged replay (`just partisipa-demo`),
multi-stream merge (`just partisipa-merge-demo`), and nested-repeater
tree-reconcile (`just partisipa-tree-demo`). They're linked from the sections
below.

Two **zero-dependency demos** cover the layers underneath Django, with no
database at all: [`protocol_streams`](../examples/protocol_streams/) drives the
raw protocol — append/read, producer fencing, close, subscriber cursors
(`just protocol-demo`) — and [`multi_owner`](../examples/multi_owner/) drives the
effect primitives for a row with several writers — symbolic `Ref`s,
`reconcile_aggregate(owns=)`, `reconcile_by_key` (`just multi-owner-demo`).

---

## 1. Versioned handlers & replay

**The problem.** Business rules change. A tax rate, a completion threshold, a
mapping — the rule that was correct last quarter isn't the rule today. If your
projections are computed by *current* code, re-running it over old events
silently rewrites history.

**What rakaia does.** Handlers are registered against a **sequence range**, so an
old event runs through the handler version that was correct *when it happened*.
Fixing a rule forward never rewrites the past.

```python
from rakaia import Upsert, register_handler


@register_handler(
    name="order_totals", event_match="orders", effective_from=0, effective_to=3
)  # tax-free era
def order_totals_v1(event):
    return Upsert(
        model_label="orders.OrderSummary",
        lookup={"order_id": event["order_id"]},
        defaults={"tax": 0},
    )


@register_handler(
    name="order_totals", event_match="orders", effective_from=3
)  # 10% from seq 3 on
def order_totals_v2(event): ...
```

Each event flows to the handler version whose range covers its sequence number,
so the past keeps its old answer while new events get the new rule:

```mermaid
flowchart LR
  e0["seq 0"] --> v1["order_totals **v1**<br/>0% tax<br/>effective [0, 3)"]
  e1["seq 1"] --> v1
  e2["seq 2"] --> v1
  e3["seq 3"] --> v2["order_totals **v2**<br/>10% tax<br/>effective [3, ∞)"]
  e4["seq 4"] --> v2
```

Replay is idempotent (`update_or_create`), so you can re-run it safely, and it
detects **drift** — a "frozen" historical handler whose source was edited after
old events already ran through it (`--strict-drift`).

→ Deep dive: [Versioned handlers](versioned-handlers.md) · Demo: `just orders-demo`

## 2. Upcasters — evolve event schemas

**The problem.** Producers rename fields (`qty` → `quantity`). You don't want
every handler to special-case old payloads forever.

**What rakaia does.** An [**upcaster**](glossary.md#upcaster) is a pure function
that migrates an event from one schema version to the next, applied on read
*before* handlers see it. Handlers only ever deal with the latest shape.

```python
from rakaia import register_upcaster


@register_upcaster(event_match="orders", from_version=1)
def rename_qty(event):
    return {**event, "quantity": event.pop("qty")}
```

→ Deep dive: [Versioned handlers — Concepts](versioned-handlers.md#concepts) · Demo: `just orders-demo`

## 3. Projections & fan-out without orphans

**The problem.** One event often projects into *many* rows (a form's repeater, an
order's line items). When a later event has fewer children, a naive
`update_or_create` fan-out leaves the dropped rows orphaned.

**What rakaia does.** [`reconcile_children`](glossary.md#reconcile) emits the
per-child upserts **and** a reconcile delete in one transaction, so the
projection always converges to exactly the children the event describes.

```python
from rakaia import reconcile_children


def activity_rows(event):
    return reconcile_children(
        model_label="app.ActivityProgress",
        parent_lookup={"submission_id": event["id"]},
        child_key="activity_index",  # each child keyed by its position
        items=event["activities"],
        defaults_fn=lambda a: {"progress": a["pct"]},
    )
```

One event, three writes — two upserts and a delete that sweeps whatever is no
longer in the list, so a resubmission with fewer children can't leave orphans:

```mermaid
flowchart LR
  E["Event<br/>activities: A, B"] --> RC["reconcile_children"]
  RC --> U1["upsert A"]
  RC --> U2["upsert B"]
  RC --> D["delete children<br/>NOT in {A, B}"]
  U1 --> P[("Projection")]
  U2 --> P
  D --> P
```

For **unbounded nesting** (repeaters inside repeaters), `reconcile_tree` prunes
orphans anywhere in a submission's subtree; for **rollups**, `reconcile_aggregate`
materialises grouped summaries. Both are orphan-safe siblings of
`reconcile_children`.

→ Deep dive: [Projections & fan-out](projections-and-fan-out.md) ·
[Tree-reconcile](tree-reconcile.md) · Demos: `just formkit-demo`, `just partisipa-tree-demo`

## 4. Dry-run — and skip no-op writes

**The problem.** Two problems, really: (a) before a backfill you want to know
what a replay *will* write, and (b) re-materialising a large collection where one
row changed shouldn't rewrite *every* row — churning `auto_now` columns,
`post_save` signals, and replication.

**What rakaia does.** Handlers return effect *descriptions*, so a
`CollectingExecutor` records what a replay *would* do with zero side effects (the
dry-run count matches the real write count exactly). And `DjangoExecutor(skip_unchanged=True)`
compares each effect's `defaults` to the stored row and writes only what actually
changed.

```bash
python manage.py replay orders --dry-run     # preview, zero writes
```

→ Deep dive: [Dry-run & executors](dry-run-and-executors.md) · Shown in both demos

## 5. Staged replay — cross-form references

**The problem.** One form's projection often needs a *reference* another form
produced (a submission that links to a project created by a different form,
possibly arriving out of order). A single pass can't resolve a link whose target
hasn't been projected yet.

**What rakaia does.** Handlers declare a [`stage=`](glossary.md#stage-staged-replay);
replay runs stages in ascending order, and a later stage is handed a read-only
[projection reader](glossary.md#projection-reader) to resolve references built by
earlier stages — deterministic and self-healing, no backfills.

```python
@register_handler(name="sf12", event_match="SF_1_2", match_field="form_type", stage=1)
def sf12(event, refs):  # stage 1 gets a projection reader
    project = refs.get("ida.Project", suku=event["suku"], output=event["output"])
    return Upsert(
        model_label="ida_forms.Sf_1_2",
        lookup={"submission_id": event["key"]},
        defaults={"project_id": project.pk if project else None},
    )
```

Replay makes two passes; the second reads what the first built:

```mermaid
sequenceDiagram
  autonumber
  participant R as replay
  participant H0 as Stage 0 handlers
  participant P as Projection
  participant H1 as Stage 1 handlers
  R->>H0: pass 1 — over every event
  H0->>P: write the referenced rows (e.g. Projects)
  R->>H1: pass 2 — over every event, with a reader
  H1->>P: look up refs via the read-only reader
  H1->>P: write the linked rows
```

→ Deep dive: [Staged replay](staged-replay.md) ·
[Multi-stream merge](multi-stream-merge.md) · Demos: `just partisipa-demo`, `just partisipa-merge-demo`

## 6. A durable, database-backed store

**The problem.** The default in-memory store is process-local — great for a
demo, but the event log vanishes on restart, so you can't emit from a request
and replay later in another process.

**What rakaia does.** Set `RAKAIA_STORE = "durable"` and events persist in your
database via the normalized `Stream` / `StreamEvent` / `StreamEntry` models. Now
`manage.py replay <stream>` works across processes, unchanged.

→ Deep dive: [Adopting the durable store](django-integration.md#adopting-the-durable-store) · Used by `just formkit-demo`

## 7. Event envelope — who/when/how, not just what

**The problem.** A plain `append(new_state)` records *what* a row became but
throws away the three things an audit log needs: **who** changed it, **when**,
and **what kind** of change it was. A stream can't replace `django-pghistory`
until it carries that.

**What rakaia does.** Every event can carry an **envelope** alongside its
payload — a change **label** (create/update/delete → `+`/`~`/`-`) and an open
**metadata** dict (actor, url, causation). `provenance()` attaches the actor
*ambiently* for a whole request, so you don't thread it through every call; the
shipped middleware opens the block for you.

```python
from rakaia import provenance

with provenance(user=request.user.pk, url=request.path):
    obj.save()  # every append inside is attributed to this user
```

```mermaid
flowchart LR
  P["payload<br/>{fields}"] --> MSG["stream message"]
  L["label<br/>create/update/delete"] --> MSG
  M["metadata<br/>{user, url, …}"] --> MSG
  MSG --> ES["event-sourcing layer<br/>/history, audit"]
```

Related: `append_if_changed` records an event **only when something changed**
(comparing to the subject's current snapshot) — the write-side match for
pghistory's "record on change".

→ Deep dive: [The event envelope & provenance](event-envelope.md)

## 8. History read-model — two tables from one log

**The problem.** You want both "what is this row *now*" *and* "what *changed*,
when, and by whom" — a queryable audit trail — without a second write path.

**What rakaia does.** From one enveloped stream, derive two projections. A
**latest-state** projection *folds* the log (one row per subject); a **history**
read-model *multiplies* it (one immutable row per event, keyed by
`(subject, version)`) — the streams-native `/history` and the replacement for
`pgh_event`.

```mermaid
flowchart LR
  S[("enveloped stream")] --> F["project_latest<br/>fold → 1 row/subject"]
  S --> H["materialize_history<br/>multiply → 1 row/event"]
  F --> FR[("Submission — now")]
  H --> HR[("SubmissionHistory — audit")]
```

Because every snapshot stays in the audit log, recovering a subject's
most-complete historical snapshot — `repair_blank_save_dataloss`, stream edition
— is a scan over those rows.

→ Deep dive: [History read-model](history-read-model.md) · Demo: `just formkit-demo`

## 9. Alerts — human judgment and machine rules, without clobber

**The problem.** An alert can be raised by a *person* or by a failing *rule*, and
each is resolved differently. Re-running the rules (a replay) must never wipe out
a human's decision, and a human's dismissal must not be silently re-raised while
the rule still fails.

**What rakaia does.** Each layer gets a different owner and a scope that keeps
them disjoint: authored alerts are plain `update_or_create`; machine alerts use
`reconcile_by_key(..., retire=…)` scoped by a `retire_filter` so a re-derivation
**cannot** touch authored rows; dismissable warnings compose the two via
[staged replay](staged-replay.md) (stage 1 reads stage 0's dismissals).

```mermaid
flowchart LR
  A["actor<br/>raises / dismisses"] --> AR[("authored alerts")]
  R["rule<br/>violations"] -->|reconcile_by_key + retire| MR[("machine alerts")]
  AR -. "disjoint scope → zero clobber" .- MR
```

→ Deep dive: [Alerts as a rakaia projection](alerts-projection.md)

## 10. Live SSE with `@stream_model`

**The problem.** You want real-time fan-out to browsers without hand-rolling a
pub/sub layer.

**What rakaia does.** Decorate a Django model; every save/delete emits a stream
event, broadcast to connected clients over Server-Sent Events via Channels.

```python
@stream_model(
    stream_paths=lambda o: f"room:{o.id}:messages",
    to_dataclass=lambda o: RoomData(id=o.id, name=o.name),
)
class ChatRoom(models.Model):
    name = models.CharField(max_length=100)
```

→ Deep dive: [Django integration](django-integration.md) · Demos: `just dev`, `just polyglot-dev`

## 11. Proof that a proof means something

A migration is signed off on a verification sweep: replay the log, collect what
it *would* write, diff that against the rows you already have. Two ways that
answer can be worthless, both now guarded — see them in
`just cookbook-demo`, checks **[3]** and **[4]**.

**A sweep that compared nothing must not report success.** `report.ok` asks "did
anything disagree?", which is vacuously true on an empty population — and the
ways a sweep silently examines zero rows are all mundane: a store on the wrong
backend, a replay over a renamed stream path, a filter that stopped matching, a
registry that failed to autodiscover. Read `verdict` instead, which separates
`GREEN` from `VACUOUS`, or `certified`, which is the assertion a proof wants:

```python
report = diff_effects_against_rows(ex.effects)
assert report.certified, report  # not `report.ok` — see above
report.raise_if_diff()  # raises VacuousVerification on an empty run
```

Failures are checked *before* vacuity, so a real failure is never hidden behind
"empty".

**A dry run must actually be dry.** `assert_no_live_writes` compares the live
row counts across a block and raises if anything moved — so "this replay wrote
nothing" becomes something you assert rather than something you trust:

```python
with assert_no_live_writes(Project, Task):
    replay(store, STREAM, CollectingExecutor(), reader=DjangoProjectionReader())
```

It is the write-side half of the rebuild gate; `deny_database_access` is the
read-side half, and the two compose in either nesting order.

---

## 12. One envelope, written once

Recording an event with its label, actor and timestamp is four lines — encode
the payload with Django's encoder, create the stream if it is missing, wrap the
rest in an `AppendOptions`. Written at every call site, and every copy that
drifted produced events that replay differently from their neighbours, with
nothing looking at the difference. `append_event` is those four lines:

```python
from django_rakaia import append_event

append_event(store, "submissions", payload, label="create", actor=user_id)
```

`examples/formkit_submissions` uses it for every append it makes, and its
`/history` check still recovers the right actor for each — which is the point:
adopting it is a deletion, not a rewrite.

Its sibling `fold_events` runs a batch of events through your handlers *now*,
via a throwaway in-memory stream, so write-time projection and rebuild-time
projection run the same code rather than two implementations that can disagree.
Pass `start_seq=` (required) the number of events the stream already holds,
so the fold picks the handler version a rebuild would; the tests in
`tests/test_django_rakaia/test_envelope.py` prove the two agree.

Underneath both is `rakaia.seed_stream`, which is the same idea one tier down:
getting a handful of events into a stream, without Django in the picture.

```python
from rakaia import AppendOptions, seed_stream

store = seed_stream(
    "submissions",
    [
        ({"key": "s1", "a": 1}, AppendOptions(label="insert")),
        ({"key": "s1", "a": 2}, AppendOptions(label="update")),
    ],
)
```

Omit `store=` and you get a fresh in-memory one back; pass any `WritableStore`
— the durable Django store, the `get_store()` singleton — and it is used and
returned. Payloads may be dicts or already-encoded bytes, the envelope is per
event rather than per batch, and the stream is created idempotently, so seeding
the same path twice appends rather than truncating.

The `encoder=` parameter is why `append_event` can be built on it without the
core package growing a Django dependency, and it is what keeps a single
`json.dumps` rule in the codebase instead of the drifting second copy the
envelope docstring warns about.

---

## 13. Protocol conformance

Rakaia is checked against the upstream, language-agnostic
[`@durable-streams/server-conformance-tests`](https://github.com/durable-streams/durable-streams)
suite in CI. It passes the full protocol surface today except the stream
**forking** family (not yet implemented). Run it yourself with `just conformance`
(needs node/npm); details in
[`conformance/README.md`](https://github.com/joshbrooks/rakaia/blob/main/conformance/README.md).

---

## 14. A rebuild that checks its own work

**The problem.** "Can this log rebuild my tables, and do the rows match?" is the
question that decides whether event sourcing is actually working for you. Asking
it by hand meant composing six interfaces in the right order — move the log off
the database being guarded, arm the write guard outside and the read guard
inside, record effects while still applying them, replay, build a reader, diff —
and then remembering the part written down nowhere: *a pass means nothing unless
the guards were actually armed*. A green result with the guard unwired looks
exactly like a green result.

**What rakaia does.** `rebuild_and_verify()` does the composition and checks its
own work. It trips the read guard on purpose and raises `GuardNotArmed` if
nothing happens, so a clean verdict cannot be obtained with the guard off.

```python
from django_rakaia import rebuild_and_verify

from forms.models import Submission

report = rebuild_and_verify(
    "submissions",
    into="scratch",  # a disposable database alias
    live_models=[Submission],  # required, not defaulted
)
print(report.verdict)  # GREEN, or VACUOUS when nothing was actually compared
```

`live_models` is required rather than defaulted to empty, because defaulting it
would disarm the write guard without saying so. It also refuses a from-scratch
claim it cannot honour, raising `ScratchAliasNotEmpty` when the disposable alias
still holds rows from an earlier run.

Read `verdict`, not `ok`. `ok` answers "did anything disagree?", which is
vacuously true when nothing was compared — an empty effect list from a store on
the wrong backend or a stream path that was renamed prints a clean bill of health
with nothing behind it. `verdict` separates `GREEN` from `VACUOUS`, and
`raise_if_diff()` refuses to certify a zero population.

→ Deep dive: [Dry-run & executors](dry-run-and-executors.md) · Demo: `just cookbook-demo`

## 15. `DriftLedger` — one object that knows whether a rule changed

**The problem.** Warning that the code behind a stored handler, reducer or
upcaster has been edited since it was registered used to be three near-identical
checks. The entry point into the third took two options that had to agree: pass
the report callback without the hash memo and every event re-read the source;
pass the memo without the callback and the check was skipped in silence.

**What rakaia does.** One object owns all three questions — has this rule
drifted, have I already said so, what have I hashed — so there is one check
reached three ways and one option to pass.

`ReplayResult.warnings` and `.drift_detected` read the same as before, but they
are now views onto `ReplayResult.drift` rather than lists of their own, so the
result and the log cannot disagree. Constructing a `ReplayResult` with
`warnings=` or `drift_detected=` is no longer accepted — pass
`drift=DriftLedger(...)`. `upcast()`, which normalises one event on read outside
a replay, takes a `drift=` ledger too and is silent without one.

→ Deep dive: [Versioned handlers](versioned-handlers.md) · Demo: `just orders-demo`

## 16. A replay applies a whole pass at once

**The problem.** A replay applied effects one event at a time, so rebuilding a
projection over a large log issued one statement per event per table, most of
them identical in shape.

**What rakaia does.** A replay now hands the executor a whole stage's changes at
once, and `DjangoExecutor(batch_updates=True)` collapses a fanned-out `Update`
into a single statement where it is provably safe to do so.

**Off by default.** The rows come out the same either way, and that is checked by
running the same effects down both paths and comparing every column. But the rule
deciding what may collapse was wrong four times during development, and each time
it wrote wrong data rather than raising — so a consumer opts in knowingly, and a
suspected write anomaly stays bisectable against the flag. Anything the rule
cannot prove safe (an `F()` expression, a composite lookup, a `NULL` match, a
`Decimal`, a date) is applied one statement at a time exactly as before.
Declining costs a statement, never a wrong row.

→ Deep dive: [Dry-run & executors](dry-run-and-executors.md)

## 17. Streams in plain files — no database, no broker

**The problem.** The in-memory store loses the log on restart, and the durable
one needs a database. Between them there was nothing for a consumer who wants the
log to survive a restart without running Postgres for it.

**What rakaia does.** `JsonlStreamStore` keeps a stream as a directory of
JSON-lines segments — one line per event, nothing involved but the filesystem.

```python
# settings.py
RAKAIA_STORE = "jsonl"
RAKAIA_JSONL_ROOT = BASE_DIR / "streams"
RAKAIA_JSONL_FSYNC = True  # off trades durability for speed
```

It holds the same store contract the other two do, including concurrent appends
from several processes and long-poll, which the protocol server answers by
re-reading the directory. That last part is what makes **live updates work across processes
with no broker at all** — the `polyglot` example now runs four workers off one
log, serving SSE from rakaia's own protocol server, with no Redis between them.

**Changing `RAKAIA_STORE` does not move your log.** Restarting against a
different backend brings the app up on an empty one while every saved consumer
position is still syntactically valid, so consumers resume into silence rather
than failing loudly. Moving a log is a copy, and there is a call for it:

```python
from rakaia import migrate_stream

result = migrate_stream(source_store, target_store, "submissions")
print(result.offsets_preserved, result.head_preserved, result.notes)
```

`migrate_all` does the same for every stream the source can list.

→ Deep dive: [Store streams in files](store-streams-in-files.md) ·
[ADR 0006](adr/0006-changing-backends-is-a-copy.md) ·
Demo: `just polyglot-dev` → http://localhost:8001

## 18. Importing the framework no longer starts a server

**The problem.** `import rakaia` pulled in all ten protocol-server modules, and
`app = create_app()` at module scope built an in-memory store in every process
that imported the package — whether it ever served a request or not. Measured at
80 ms and one unwanted store, against 37 ms for the framework alone.

**What rakaia does.** Names resolve on first use. A framework consumer loads no
server module at all and pays 3 ms; a server consumer loads the seven it needs.
`uvicorn rakaia:app` still gets one object, built under a lock so concurrent
first access cannot produce several stores.

Nothing changes at your call sites — every public name still imports from
`rakaia` exactly as before. This is also what settled the long-open question of
whether to split the two halves into separate distributions: the last argument
for splitting was that importing one dragged in the other, and that is now fixed,
so the halves stay in one package.

→ Deep dive: [Framework vs. protocol server](framework-vs-protocol-server.md) ·
[ADR 0002](adr/0002-framework-vs-protocol-server-boundary.md)

---

## 19. A consumer that could not apply an event has somewhere to say so

**The problem.** A cursor records how far a consumer has read, and nothing else.
So an event that was skipped, refused or lost looked exactly like one that
worked: the cursor moved past both. The only way to find out that a form had
been declined was to notice the row missing later, and the only record of *why*
was whatever a log line happened to say before it rotated.

**What rakaia does.** `consume()` is the loop — poll, apply, commit — and where
it commits the cursor is where it records what happened. Recording is
exceptions-only: the cursor is the success record, so a clean pass writes
nothing, and below the cursor an outcome means it failed while no outcome means
it worked. There is no third state.

```python
from rakaia import consume
from django_rakaia import DjangoOutcomeStore

result = consume(
    store,
    "submission/tf611",
    apply,
    consumer="tf611",
    on_error="halt",  # no default; see below
    outcomes=DjangoOutcomeStore(),
)
```

`on_error` has no default on purpose. `"skip"` keeps a live stream running past
one poisoned event; `"halt"` is what a rebuild needs, because a rebuild's whole
claim is that it derived the projection from every event, and one silently
skipped event makes that claim false while the run still reports success. One
default would be quietly wrong for one of the two.

A record is kept in whichever store you pass — a list for tests, a JSONL file,
or a database table — and it holds reason *codes* and bounded parameters rather
than an interpolated message, so it stays aggregatable, translatable, and free of
the field values that a message would carry into a log.

**Demonstrated in** [`partisipa_intake`](../examples/partisipa_intake/) — see
section 22.

→ Deep dive: [ADR 0007](adr/0007-an-outcome-is-recorded-where-the-cursor-is-committed.md)
· [The public API](public-api.md)

---

## 20. A consumer you hold, which cannot forget to record

**The problem.** The loop in section 19 takes six arguments, and two of them are
optional in a way that makes the wrong wiring look right. Leave out the outcome
store and everything still works: the stream is polled, the events are applied,
the cursor advances — and nothing is ever recorded. Under the rule above, that
does not read as "nothing was recorded", it reads as "every event succeeded". The
consumer's name and the stream path also have to be repeated at each of the
cursor, the commit and the loop itself, and a name that is right in two of the
three places files the outcomes under one identity and the watermark under
another.

**What rakaia does.** A consumer is now an object you build once and run.

```python
from django_rakaia import django_consumer

consumer = django_consumer(store, "submissions", "reporting")
result = consumer.run(apply, on_error="skip")
```

The name and the path are said once and reach both the cursor and the outcomes.
The outcome store is a constructor argument with no default, so a consumer that
records nothing cannot be built — and the Django one above fills in a database
table for the outcomes and a database row for the watermark, so both survive a
restart. `on_error` still has no default, for the reason section 19 gives.

It also refuses to start inside a transaction you opened. That was the one hole
the loop could not close on its own: wrap the run in `atomic()`, roll back, and
the record of the failure rolls back with it — measured at none of one outcome
surviving. The core loop is dependency-free and cannot see a database
transaction; this entry point can, and raises `CallerTransactionOpen` instead of
running.

**Demonstrated in** [`partisipa_intake`](../examples/partisipa_intake/) — see
section 22.

→ Deep dive: [ADR 0007](adr/0007-an-outcome-is-recorded-where-the-cursor-is-committed.md)
· [Subscriber cursors](subscriber-cursors.md)

## 21. Old failure records can be cleared out, on your terms

**The problem.** Failure records are written only when something goes wrong, so
the table stays small on a healthy system and nobody thinks about it. An
installation with an intermittent problem is the other case: the records
accumulate for years and nothing removes them. Clearing the old ones meant
writing SQL against a table you were told not to read directly.

**What rakaia does.** A management command deletes records older than an age you
name. Ask it what would go first:

```bash
python manage.py prune_outcomes --older-than-days 365 --dry-run
```

That prints the cutoff date and the count and changes nothing. Drop `--dry-run`
to delete. The age has **no default and the command refuses to run without one** —
how long these are worth keeping is a question about your obligations rather
than about this library, and what a wrong guess destroys is the evidence of a
problem someone may still be working through. A record stamped exactly on the
cutoff is kept, deletion runs in batches so a first prune over a long backlog is
not one long lock, and `--database` points it at a named alias.

The timestamp gained an index in the same change. The table deliberately carries
only the indexes its real queries need, and this sweep is the first query to ask
about age.

→ Deep dive: [Deployment — retention](deployment.md#retention-pruning-old-outcome-records)

---

## 22. A worked example of the whole consuming loop

**The problem.** Sections 19, 20 and 21 describe a loop, a record and a way to
clear the records out, and nothing in the repository used any of it. The first
person to wire a consumer was also the first to find out whether the
documentation was right, and the three failure paths — a fact refused before it
reaches the log, one that reaches the log and fails to apply, one declined on
purpose — read as three lines of a table rather than three things you could run.

**What rakaia does.** `examples/partisipa_intake` is a small Django project that
submits progress forms with repeating rows and consumes them:

```bash
just intake-demo
```

One row reports 140 %, is declined by the submitting side's own rules, and never
reaches the log: the record says the fact is upstream, in the form, and carries
no position because there is no event to point at. Its siblings are appended and
get real positions. One event names a village the reference data does not have
yet; applying it fails, so the record says it is safe in the log and unapplied,
and under `on_error="halt"` the reading position stops **below** it — the event
is still pending, and when the village is loaded the next run applies it with no
backfill task. One event lands in a closed reporting month and is skipped
deliberately: recorded so that "we decided not to" can be told from "we never saw
it", with the position moving on.

The last check is the one a standalone script could not make: a fresh consumer,
built from nothing the earlier passes left in memory, and the reading position
and all four records are still there — read back out of the database, which is
what a genuinely restarted process would find. Both are kept in the database, so what the demo prints at the end is what
an operator would see the next morning.

→ Deep dive: [Examples](examples.md) ·
[ADR 0007](adr/0007-an-outcome-is-recorded-where-the-cursor-is-committed.md)

## 23. A failure record says *why* in a word you can count

**The problem.** A record of a failure is only worth keeping if you can ask
questions of it, and the first question is always "how many, and why". That needs
the reason to be a short code rather than a sentence — a sentence has to be
grepped, and it leaks whatever it interpolated, which on a submission means
somebody's name or their bank details. Rakaia kept codes from the start for the
reasons a *consumer* records. For its own failures it wrote down the name of
whatever Python class had been raised, which is not a vocabulary: rename the
class and every count an operator had built quietly changes meaning.

**What rakaia does.** Everything the library raises while applying an event now
carries a stable code, and they are a published, closed set. The loop
records the code; renaming anything inside rakaia cannot change it. Your own
exceptions are not in that set and are not pretended into it — they are recorded
under one code, `unhandled`, with the exception's type beside it and its message
left out.

```python
from rakaia import RakaiaError, REASON_CODES

try:
    replay("submissions", store=store, executor=executor)
except RakaiaError as exc:
    print(exc.code)  # e.g. "handler_gap" — one clause for anything rakaia raises
```

The full table, with a line each for what failed, is in
[Read a stream incrementally](subscriber-cursors.md#the-reason-codes-rakaia-records-for-itself).

**See it.** The worked example records a real failure of each kind and prints the
codes:

```bash
just intake-demo
```

Its `[2] HALT` step shows the boundary directly — `unhandled, UnknownSuku` — a
consumer's own exception recorded under rakaia's code with the consumer's class
name kept beside it, where a rename cannot rewrite what anyone has been counting.

→ Deep dive: [Read a stream incrementally](subscriber-cursors.md) ·
[ADR 0007](adr/0007-an-outcome-is-recorded-where-the-cursor-is-committed.md)

## 24. A stream that fell behind its table is found before the rebuild

**The problem.** A stream written from a table can stop keeping up with it and
nothing fails. Rows that reach the table by a path that writes no event — a bulk
import, a backfill nobody ran, an `update()` in a one-off script — are in the
table and not in the stream, and nobody finds out until they rebuild from the
stream and the result comes up short. In one consumer's production database the
stream held 2,251 events where re-seeding from the rows produced 15,474, and the
only thing that found it was a full rebuild on a restored copy.

**What rakaia does.** `manage.py check_stream_coverage` compares each table you
list with the stream written from it, and reports rows no event names
(**missing**) and rows changed since their newest event (**stale**). Either one
makes the command exit non-zero, so a nightly timer can alert on it. You tell it
which table feeds which stream, and where in each event the row's id is:

```python
RAKAIA_COVERAGE_CHECKS = [
    {
        "model": "survey.Submission",
        "stream_path": "submissions",
        "subject_key": "submission",  # each event carries {"submission": <row id>}
        "changed_field": "updated_at",
    },
]
```

```console
$ python manage.py check_stream_coverage
GAP submissions: rows=25 covered=20 missing=5 stale=2 extra=0 skipped=0
    missing_sample: 21, 22, 23, 24, 25
    stale_sample: 1, 2
CommandError: 1 of 1 streams do not cover their table: submissions
```

**See it.** The example saves 20 rows the normal way and the check passes; loads
5 more with `bulk_create` and changes 2 with `update()`, neither of which writes
an event, and the check fails naming all seven; then saves those seven again and
the check passes:

```bash
just coverage-demo
```

→ Deep dive: [Check a stream still matches its table](check-stream-coverage.md) ·
[Examples](examples.md)

---

## 25. A first sync no longer arrives as one huge response

**The problem.** A catch-up read returned the whole stream in one response. A
consumer coming to a year-old log for the first time asked for everything after
offset zero and got everything — built in memory on the server, held in memory by
the client, and retried from the start whenever it timed out. The stream was
append-only, so this got worse every day it was used, and the first consumer to
notice was whichever one had been offline longest.

**What rakaia does.** A read answers with at most a page — a thousand messages
unless you say otherwise. A page that stops short leaves out `Stream-Up-To-Date`
and points `Stream-Next-Offset` at its last message, which the protocol allows in
those words, so a client that reads on until it is told it is caught up needs no
change and cannot tell a page size exists. On the durable store the page is a SQL
`LIMIT`, so the rows for the rest of the log are never fetched:

```python
RAKAIA_READ_PAGE_SIZE = 1000  # the default; None turns paging off
```

```console
$ curl -sD - 'http://localhost:8000/streams/submissions?offset=0' -o /dev/null
HTTP/1.1 200 OK
Stream-Next-Offset: 1000        # no Stream-Up-To-Date: read on from here
```

Reading a store directly from Python still gives you the whole stream by default;
`read()` takes a `limit` when you want the same page behaviour yourself.

**See it.** No example holds a stream long enough for a read to stop short, so
this one is proved by the suite rather than a demo — `tests/test_rakaia/test_protocol_server.py`,
and the upstream conformance tests, which pass unchanged with paging on.

→ Deep dive: [Django integration](django-integration.md#protocol-http-api) ·
[Protocol](protocol.md)

---

## 26. An event's time agrees with its position

**The problem.** Rakaia stamped an event with the time before its position in the
stream was settled. Two appends racing could therefore be stamped in one order
and positioned in the other, and a host whose clock stepped backwards — an NTP
correction, a suspended laptop — could date a later event earlier than one already
written. Anything that put several streams in order by event time then read them
out of the order they were written, which is exactly the case a merge replay
exists to handle.

**What rakaia does.** The stamp is taken after the position is locked in, and is
never earlier than the last stamp on that stream: a clock going backwards repeats
the previous time instead of contradicting it. A time your producer supplies is
still stored exactly as sent — this governs only the stamp rakaia applies itself.
On the durable store the stream's last stamp lives on the offset watermark, which
is one migration:

```console
$ python manage.py migrate django_rakaia   # migration 0012
```

**See it.** `tests/test_rakaia/test_event_ts_stamp.py` walks a clock backwards
and asserts the stream's times never do.

→ Deep dive: [Event envelope](event-envelope.md) · [Multi-stream merge](multi-stream-merge.md)

---

## 27. A stream's payloads go when the stream does — or the stream never goes at all

**The problem.** Deleting a durable stream left its events in the table. The
stream row and its entries went, nothing pointed at the payloads any more, and
they sat there — invisible to every query, counted by no report, still holding
whatever the events held. A backfill that deletes and rebuilds a stream did this
every run. The opposite worry is the same table from the other side: some
deployments must be able to say that a stream, once written, cannot be removed by
anyone holding an HTTP client.

**What rakaia does.** Two things. Deleting a stream now deletes the events only
that stream referred to, in the same transaction; an event that also appears in
another stream is kept. And `RAKAIA_PERMANENT_STREAMS`, off by default, makes the
durable store refuse anything that could remove a stream — a create asking for a
TTL or an expiry (`ExpiryNotAllowed`, a protocol `400`), a client's `DELETE`
(`DeleteNotAllowed`, a `405`) — and serve a stream whose expiry has already passed
instead of removing it. Deleting from Python still works, so an operator keeps the
ability an HTTP client has lost — though from the next release that operator has
to say so explicitly, which is [section 28](#28-the-guard-covers-the-hand-run-reset-too):

```python
RAKAIA_PERMANENT_STREAMS = True  # off unless you set it
```

Payloads orphaned by earlier deletes are still there, and go on request:

```console
$ python manage.py prune_orphan_events --dry-run
```

**See it.** No example turns the switch on, so this one is proved by the suite —
`tests/test_django_rakaia/test_permanent_streams.py` and
`tests/test_django_rakaia/test_prune_orphan_events_command.py`.

→ Deep dive: [Django integration](django-integration.md) ·
[Deployment](deployment.md) · [`UPGRADING.md`](https://github.com/joshbrooks/rakaia/blob/main/UPGRADING.md)

---

## 28. The guard covers the hand-run `--reset` too

**The problem.** `RAKAIA_PERMANENT_STREAMS` refused a client's `DELETE` and
stopped a clock from reaping a stream, but carried out a delete called from
Python. The reasoning was that a Python call is already an operator's decision.
It is — but so is a management command someone runs by hand on a pod against a
production restore, and a backfill's `--reset` flag is one word away from a
normal run. That is the likeliest way anyone actually loses a stream, and it was
the one path the switch left open, while reading like protection against exactly
it. A documented hazard is not a mitigated hazard.

**What rakaia does.** With the switch on, `delete()` now refuses too, unless the
decision is expressed:

```python
store.delete("submissions/tf611")  # DeleteNotAllowed
store.delete("submissions/tf611", force=True)  # carried out, as before
```

`force=True` is accepted and does nothing while the switch is off, so a backfill
that reseeds a stream can pass it unconditionally rather than branch on a
setting — the same line works whether or not a deployment has turned permanence
on. Nothing changes for anyone who has not set `RAKAIA_PERMANENT_STREAMS`, which
is off by default.

**See it.** `tests/test_django_rakaia/test_permanent_streams.py` — the refusal,
the forced delete, and the check that a refused delete leaves both the stream and
its events where they were.

→ Deep dive: [Django integration](django-integration.md) ·
[`UPGRADING.md`](https://github.com/joshbrooks/rakaia/blob/main/UPGRADING.md)

---

## 29. The seam with formkit-ninja has a test on this side of it

**The problem.** rakaia's `partisipa_*` examples all model a formkit submission:
they invent an event shape, append it, and project it. None of them touched
[formkit-ninja](https://github.com/catalpainternational/formkit-ninja)'s own
decomposition, so a change to the shape those two libraries share could not make
any example here fail. Nothing in this repository exercised that seam at all.

**What rakaia does.** `examples/formkit_emission` imports the real
`formkit_ninja.form_submission.emit` and `wire`, and appends what they produce.
The property it holds is the one a log cannot recover from getting wrong: an
absent key and a key set to `None` are different events. `parent_submission=None`
says a row has no parent; no key says only that nobody said. Nothing type-checks
that — a `TypedDict` cannot express "present iff supplied" — so it has to survive
the round trip, and the demo checks it does:

```
said none     -> key present: 1       .get() returns: None
said nothing  -> key present: 0       .get() returns: None
```

The store keeps them apart. `.get()` cannot, which is the trap: read with `in`,
or give `.get` a sentinel default that is not `None`. The demo runs against the
in-memory store, which holds payloads as bytes and never parses them; the
durable store, which decodes into a `JSONField`, is held to the same property by
`TestAnAbsentKeyIsNotANullOne` in `tests/test_django_rakaia/test_django_store.py`.

**See it.**

```console
$ just formkit-emission-demo
```

formkit-ninja comes in through `uv run --with`, not a project extra — it pins
`Django==4.*` where this project tests against Django 6, and uv resolves extras
together, so an extra takes the whole environment down with it.

→ Deep dive: [Examples](examples.md) ·
[`examples/formkit_emission/README.md`](https://github.com/joshbrooks/rakaia/tree/main/examples/formkit_emission)

---

## 30. Tag an event, file it under an incident, and find it again

**The problem.** A consumer recording a data loss, or a recovery from a backup, as
events in the ordinary log had nowhere to say "these belong to incident 42" except
inside the free-form metadata, where finding them again meant a JSON query that
SQLite and Postgres spell differently and neither can index. Linking its own table
to the event it had just written meant guessing: the store knew the event's id and
did not say.

**What rakaia does.** An append takes `tags` and a `correlation_id`, and every store
hands both back on read. The correlation can be set once for a block with
`provenance(correlation=...)`, like the actor. On Django they are a table and an
indexed column, with two lookups, a filtered `api/events/` endpoint and admin
filters, and the append now returns the event row's id.

```python
result = append_event(
    store,
    "ida/incidents",
    {"form": 311},
    label="incident",
    tags=("data-loss",),
    correlation_id="INC-42",
)
IncidentLink.objects.create(event_id=result.event_id)

StreamEvent.objects.tagged("data-loss").correlated("INC-42")
```

**See it.** No example covers this yet. The tests that prove it are
`rakaia/testing/store_contract.py` (the `tags and correlation id` block, run against all
three stores), `tests/test_django_rakaia/test_event_tags.py`, and
`TestBetweenTwoEntryCountingStores.test_tags_and_correlation_cross_too` in
`tests/test_rakaia/test_migrate.py`.

```console
$ uv run pytest tests/test_django_rakaia/test_event_tags.py -q
```

→ Deep dive: [The event envelope](event-envelope.md) ·
[ADR 0008](adr/0008-tags-and-a-correlation-id-on-the-envelope.md)

---

## 31. Permanent streams on every store

**The problem.** `RAKAIA_PERMANENT_STREAMS` kept history from expiring or being
deleted, but only on the database store. A project that ran on the file-backed
store, or tested against the in-memory one, turned the switch on and got none of
it: streams still lapsed and a client's `DELETE` still went through, with nothing
to say the setting had been ignored.

**What rakaia does.** Every store takes the switch and follows one set of rules
for it: no expiry on create, nothing removed for having expired, a client's
`DELETE` answered `405`, and a `delete()` from Python refused unless it passes
`force=True`. Under Django the setting reaches whichever store `get_store()` builds.

```python
store = JsonlStreamStore("var/streams", permanent=True)
store.create("ida/submissions")
store.delete("ida/submissions")  # DeleteNotAllowed
store.delete("ida/submissions", force=True)  # deliberate, so carried out
```

**See it.** No example covers this yet. The `Permanent streams` block in
`rakaia/testing/server_store_contract.py` runs against all three stores, and
`tests/test_rakaia/test_stream_rules.py` holds the rules themselves.

```console
$ uv run pytest tests/test_rakaia/test_stream_rules.py -q
```

→ Deep dive: [Permanent streams](django-integration.md#permanent-streams)

---

## 32. A dry run fails where the real write would

**The problem.** A dry run existed to say "this replay is safe to apply", but it
recorded the batch without checking it. Two effects writing the same column, or a
reference to a row nothing produced, passed the dry run and failed on the real
write, and `manage.py replay --dry-run` printed a smaller `external=` than the real
run.

**What rakaia does.** `CollectingExecutor` runs the same checks as the real write
and reports what a write onto empty tables would: every upsert created, and a
retire that asked for a transition flipping one row. The in-memory executor now
also raises when an upsert's lookup matches several rows, as Django does.

```python
ex = CollectingExecutor()
ex.apply(
    [
        Upsert(model_label="app.Alert", lookup={"key": "a"}, defaults={"n": 1}),
        Upsert(model_label="app.Alert", lookup={"key": "a"}, defaults={"n": 2}),
    ]
)
# EffectCollisionError: both write app.Alert n
```

**See it.** No example covers this yet. The checking half of
`rakaia/testing/executor_contract.py` runs against `CollectingExecutor`, `DjangoExecutor` and
`InMemoryProjections` alike.

```console
$ uv run pytest tests/test_rakaia/test_executor_contract.py -q
```

→ Deep dive: [What a dry run cannot see](dry-run-and-executors.md#what-a-dry-run-cannot-see)

## 33. Lock the protocol server down

**The problem.** The protocol server let anyone who could reach it create, read,
append to and delete any stream, from any website, with a request body of any size.
The Django mount in `asgi.py` skips Django's auth middleware, so the project's own
login rules never reached it. A browser tab that was closed also left the server
polling the store for it until the stream ended.

**What rakaia does.** You pass a function that decides each request, a list of
allowed websites, and a size limit; the server now closes live connections after a
minute and stops work for a client that leaves. All of it has a `RAKAIA_` setting
under Django, and the defaults leave access open.

```python
RAKAIA_AUTHORIZE = "myproject.access.authorize"  # def authorize(scope, action)
RAKAIA_ALLOWED_ORIGINS = ["https://app.example.org"]
RAKAIA_MAX_BODY_BYTES = 8 * 1024 * 1024  # the default; over it is a 413
RAKAIA_SSE_MAX_SECONDS = 60  # the default; None never ends a connection
```

**See it.** No example covers this yet; the tests that prove it are named below.

```console
$ uv run pytest tests/test_rakaia/test_protocol_server_access.py \
    tests/test_rakaia/test_protocol_server_sse_lifecycle.py \
    tests/test_rakaia/test_sigterm_with_open_sse.py \
    tests/test_django_rakaia/test_authorize_with_signed_in_user.py -q
```

→ Deep dive: [Protect the protocol app](django-integration.md#protect-the-protocol-app)

## 34. A handler's fingerprint covers its helpers

**The problem.** Drift detection hashed only the handler's own text. Change
`_helper()` or the `THRESHOLD` it reads and the handler computed something else,
while replay reported nothing.

**What rakaia does.** The fingerprint now includes the plain functions a handler
calls and the constants it reads. A handler that reaches something it cannot
fingerprint (a mutable global, a module of yours, an `import` in the body) warns
when it registers, naming the culprit. The setting turns that into an error.

```python
RAKAIA_STRICT_HANDLER_FINGERPRINTS = True  # default False; a later release flips it

THRESHOLD = 100  # a plain value: part of the fingerprint


def _helper(x):  # a plain function: part of the fingerprint
    return x * 2


@register_handler("big", "orders", effective_from=0)
def big(event):
    return _helper(event["n"]) if event["n"] > THRESHOLD else 0
```

**See it.** No example covers this yet; the tests that prove it are named below.

```console
$ uv run pytest tests/test_rakaia/test_issue_352_fingerprint_misses_helpers.py \
    tests/test_rakaia/test_properties_fingerprint.py \
    tests/test_rakaia/test_handler_fingerprint.py -q
```

→ Deep dive: [Versioned handlers](versioned-handlers.md)

## 35. A consumer stops, and says so, when its stream is not the one it was reading

**The problem.** Offsets keep rising when a stream is deleted and recreated, so a
consumer's saved position still looked valid and the new events were skipped
without a word. A log rebuilt shorter was re-applied on top of rows built from the
old one, and a dropped database connection was written down as a failed event and
skipped for good.

**What rakaia does.** Each stream carries a stamp that changes when it is recreated,
and the consumer saves it beside its position. On a mismatch, or a log that went
backwards, `consume` applies nothing, leaves the position alone, logs an error and
returns `needs_rebuild`. A dropped connection or deadlock stops the pass with
`transient` set and is retried on the next run; `django_consumer` knows which Django
errors those are, and bare `consume` takes `transient=`.

```python
consumer = django_consumer(store, "submissions", "reporting")
result = consumer.run(apply, on_error="skip")
if result.needs_rebuild:  # status "rewound" or "replaced"
    ...  # rebuild the derived data, then delete the ConsumerCursor row
elif result.transient:
    ...  # nothing was recorded; the next run retries the same event
```

**See it.** No example covers this yet; the tests that prove it are named below.

```console
$ uv run pytest tests/test_rakaia/test_consume_loop.py \
    tests/test_rakaia/test_consumer_stamps.py \
    tests/test_rakaia/test_properties_consumer.py \
    tests/test_django_rakaia/test_consumer_generation.py \
    tests/test_django_rakaia/test_issue_351_transient_error_skipped.py -q
```

→ Deep dive: [Subscriber cursors](subscriber-cursors.md)

## 36. Saving a model follows the store's rules

**The problem.** A `@stream_model` save wrote its event straight into the database
tables. It landed in a closed stream, and it ignored `RAKAIA_STORE`, so a project on
the memory or file store got events in a place nothing read.

**What rakaia does.** The event is appended through the store you configured, by the
same rules as any other append. A closed stream refuses it with `StreamClosed` and the
save fails with it; on the durable store the event still commits with the row, and a
fan-out to several streams takes its locks in a fixed order so two saves cannot
deadlock.

```python
try:
    area.save()  # an @stream_model whose stream has been closed
except StreamClosed:
    ...  # the event was refused; the row stays saved unless an enclosing atomic() rolls it back
```

**See it.** No example covers this yet; the tests that prove it are named below. The
locking test needs Postgres (`just test-pg`).

```console
$ uv run pytest tests/test_django_rakaia/test_issue_341_stream_model_ignores_store_rules.py \
    tests/test_django_rakaia/test_concurrent_appends.py -q
```

→ Deep dive: [Django integration](django-integration.md)

## 37. The rebuild check compares both ways

**The problem.** `rebuild_and_verify` only checked that each write the log produced
matched the live row. A live row the log never produced, or one the log had deleted,
passed.

**What rakaia does.** It now compares the rebuilt table with the live table over every
model in `live_models`, and the report names the model, the key and which side holds
the row. Primary keys and `auto_now` columns are not compared.

```python
report = rebuild_and_verify(
    "submissions", into="overlay", live_models=[MonitoringVisit]
)
if not report.certified:
    print(report)  # ... 'ghost' only in the live table
```

**See it.** No example covers this yet (`projection_cookbook` composes the pieces by
hand); the tests that prove it are named below.

```console
$ uv run pytest tests/test_django_rakaia/test_issue_340_rebuild_misses_extra_live_rows.py \
    tests/test_django_rakaia/test_properties_rebuild_check.py -q
```

→ Deep dive: [Dry run and executors](dry-run-and-executors.md)

## 38. Two workers on one consumer take turns

**The problem.** Start two workers under one consumer name and both read the same
saved position, so every event was applied twice, and the slower one could save an
older position over the faster one's.

**What rakaia does.** `django_consumer` locks the consumer's cursor row for the
whole pass, so the second worker waits and then finds nothing left to do, and
`commit_cursor` raises `CursorMovedBackwards` rather than move a position back.

```python
consumer = django_consumer(store, "submissions", "reporting")
# Run this from two processes at once: the second waits for the first.
consumer.run(apply, on_error="skip")
```

**See it.** No example runs two workers; the tests that prove it are named below
(the contention test needs Postgres: `just test-pg`).

```console
$ just test-pg tests/test_django_rakaia/test_locking.py -k TwoWorkers -q
$ uv run pytest tests/test_django_rakaia/test_subscription.py -q
```

→ Deep dive: [Subscriber cursors](subscriber-cursors.md)

## 39. Write a store of your own, and check it

**The problem.** The rules that decide whether an append is allowed, and the tests
that hold a store to them, lived inside this repository. A store written anywhere
else had to copy the rules and could not run the checks.

**What rakaia does.** The rules are exported from `rakaia` (`plan_appends`,
`page_of`, and for executors `apply_effects`), the same functions the built-in
stores call, and the contract suites ship in the package as `rakaia.testing`.
Point a suite at your store and run pytest.

```python
import pytest
from rakaia.testing.store_contract import StoreContract


class TestMyStore(StoreContract):
    @pytest.fixture
    def store(self):
        return MyStore()
```

**See it.** [Write your own store](write-your-own-store.md) builds a working store
step by step; the tests below run it, and the suites, from a plain pytest.

```console
$ uv run pytest tests/test_rakaia/test_write_your_own_store.py \
    tests/test_rakaia/test_suites_on_a_bare_pytest.py -q
```

→ Deep dive: [Write your own store](write-your-own-store.md)

## 40. Name your own store in settings

**The problem.** `RAKAIA_STORE` chose one of three built-in stores, so a project
with a store of its own could not plug it into the protocol server or `@stream_model`.

**What rakaia does.** A value with a dot in it is an import path, to a class or a
function that takes no arguments and returns the store. A path that does not import
is refused at startup, and `manage.py check` reports it as `rakaia.E003`.

```python
# settings.py
RAKAIA_STORE = "myproject.streams.MyStore"
```

**See it.** No example uses a custom store from settings; the tests that prove it
are named below.

```console
$ uv run pytest tests/test_django_rakaia/test_store_by_dotted_path.py -q
```

→ Deep dive: [Write your own store](write-your-own-store.md)

## 41. Ask a stream for the events carrying a tag

**The problem.** Tags rode on every event, but finding the ones with a given tag
meant reading the whole stream and filtering by hand.

**What rakaia does.** `read_tagged(path, *tags)` returns the events carrying every
tag named, oldest first unless you ask for `newest_first`, and `limit` caps how many.
All three built-in stores have it; the Django store matches in the database.

```python
store.append("orders", b'{"id": 1}', AppendOptions(tags=("refund",)))
store.append("orders", b'{"id": 2}', AppendOptions())
[m.data for m in store.read_tagged("orders", "refund")]  # [b'{"id":1}']
```

**See it.** No example covers it yet; the shared contract runs against all three
stores.

```console
$ uv run pytest tests/ -q -k tagged
```

→ Deep dive: [Write your own store](write-your-own-store.md)

## 42. Replay into a real database without Django

**The problem.** Replay never needed Django, but the only executor that wrote to an
actual database was the Django one.

**What rakaia does.** `SqliteExecutor` writes replayed rows to a SQLite file with
nothing but the standard library, and `SqliteProjectionReader` reads them back. Each
label is a table of JSON rows, so there is nothing to migrate, and values must be
plain numbers, text, lists or dicts. A batch lands whole or not at all.

```python
executor = SqliteExecutor("orders.db")
replay(store, "orders", executor, handler_registry=registry)
SqliteProjectionReader(executor.connection).query("shop.Order")
```

**See it.**

```console
$ just sqlite-replay-demo
```

→ Deep dive: [Dry run and executors](dry-run-and-executors.md)

## 43. A handler says which tables it touches

**The problem.** A handler that chooses its table at runtime, from a mapping or an
import inside its body, can't be drawn on a picture of the pipeline. Nothing can
check whether the order of a rebuild lets it read what it needs.

**What rakaia does.** A handler can name the tables, or single columns, it reads and
writes when it is registered, and replay warns once when it touches anything else.

```python
@register_handler(
    "status",
    "STATUS",
    0,
    reads={"app.Line"},
    writes={"app.Form.workflow_status_id", "app.Line.workflow_status_id"},
    stage=1,
)
def status(event, reader): ...
```

**See it.** No example declares tables yet; the tests that prove it are named below.

```console
$ uv run pytest tests/test_rakaia/test_declared_tables.py -q
```

→ Deep dive: [Versioned handlers](versioned-handlers.md)

## 44. Check the order a rebuild runs its steps in

**The problem.** A project that rebuilds its tables in several steps decides the
order in its own code. A step that runs too early reads tables a later step still
changes, and a step that runs too late can wipe what an earlier one made. Nothing
says so until a rebuild gives a wrong answer.

**What rakaia does.** Hand it your steps in the order you run them, each saying
what it reads, what it writes and which earlier steps it may overwrite, and it
reports what is out of place.

```python
from rakaia import PipelineStep, check_order

report = check_order(
    [
        PipelineStep(
            "rows", reads=set(), writes={"app.Form", "app.Line", "app.Form.status"}
        ),
        PipelineStep("totals", reads={"app.Line"}, writes={"app.Form.total"}),
        PipelineStep(
            "status",
            reads={"app.Line"},
            writes={"app.Form.status"},
            may_overwrite={"rows"},
        ),
    ]
)
print(report)  # order ok: nothing found
```

**See it.** No example checks an order yet; the tests that prove it are named below.

```console
$ uv run pytest tests/test_rakaia/test_order_check.py -q
```

→ Deep dive: [Versioned handlers](versioned-handlers.md)

---

## 45. Waiting readers on Postgres wake when something changes

**The problem.** A device holding a long-poll or SSE connection open re-read its
stream every 50 ms, in case another process had appended. A hundred idle devices
cost several thousand queries a second.

On Postgres, turn on notifications in every process that writes and in the one that
serves:

```python
# settings.py
RAKAIA_NOTIFY_READERS = True
```

Each append, close or delete then notifies on commit, the serving process listens on
one extra connection, and a waiting reader makes no queries until its stream changes
or its wait ends.
Readers woken by the same change at the same position share one read, so over SSE an
append costs one read with a thousand devices listening, as with one.

**See it.** No example runs against Postgres yet; the tests that prove it are named below.

```console
$ just test-pg tests/test_django_rakaia/test_wake_on_notify.py -q
```

→ Deep dive: [Django integration](django-integration.md#wake-waiting-readers-on-postgres)

---

## 46. Offsets that know which copy of a stream they came from

**The problem.** A device resumes from the offset it kept. After the stream is created
again, or the database is restored, that offset can name a different event, and the
device skips or repeats changes without knowing.

```python
from rakaia import StampedOffsetStore, StreamStore, create_app

app = create_app(store=StampedOffsetStore(StreamStore(), stamp=lambda path: "r1"))
```

Offsets now read `<generation>.r1_<position>`. One from another generation or stamp,
or past the end, is answered `410 Gone`, and the client starts again from `-1`.

**See it.** No example uses it yet; the tests that prove it are named below.

```console
$ uv run pytest tests/test_rakaia/test_stamped_offsets.py -q
```

→ Deep dive: [Django integration](django-integration.md#send-clients-back-to-the-start-after-a-rebuild-or-a-restore)

---

## 47. Send a stream's events in the shape readers want

**The problem.** A stream stores what happened (`translation:set`), but a device wants
change messages (`insert`, `update`, `delete`), and the server sent each event exactly
as stored.

```python
from rakaia import ServerOptions, StreamStore, create_app


def change_message(event):
    if event["type"] != "translation:set":
        return None  # send nothing; the reader still moves past it
    return {
        "type": "translation",
        "key": event["msgid"],
        "value": event,
        "headers": {"operation": "insert"},
    }


app = create_app(
    store=StreamStore(),
    options=ServerOptions(reshape_events={"/translations": change_message}),
)
```

From Django, `get_asgi_app(reshape_events={...})` does the same and keeps the
project's `RAKAIA_*` settings, the access check included.

**See it.** No example uses it yet. `test_a_translation_set_event_is_served_as_an_insert_or_update`
and `test_a_page_of_skipped_events_still_moves_the_reader_on` prove it:

```console
$ uv run pytest tests/test_rakaia/test_reshape_events.py -q
```

→ Deep dive: [Django integration](django-integration.md#send-a-streams-events-in-another-shape)

---

## 48. Write a store the protocol server can run on

**The problem.** A store written outside rakaia could back `replay()` from the
public rules, but not the protocol server: when a stream expires, when it may be
re-created, closed or deleted, and when a producer's saved state lapses were private,
so an outside store had to write them again and could quietly disagree with ours.

Those rules are exported now, the same ones the built-in stores use:

```python
from rakaia import StreamConfig, decide_close, decide_create, is_expired

if decide_create(path, existing_config_or_none, StreamConfig("application/json")):
    ...  # a new stream: create it
```

**See it.** The store guide's appendix has a whole store built only from
`from rakaia import …` that passes `ServerStoreContract` and `StoreContract` as
printed; `test_the_server_store_on_the_page_passes_both_suites` runs it:

```console
$ uv run pytest tests/test_rakaia/test_write_your_own_store.py -q
```

→ Deep dive: [Write your own store](write-your-own-store.md#a-store-the-protocol-server-can-run-on)

## 49. Show a change on the next page

**The problem.** A page that records "approved" as an event wants the next page to
show it approved, but the tables were only filled later, by a replay or a consumer.

`append_and_project` appends the event and runs its handlers in one transaction. The
rows are there when it returns, and if a handler raises, the event is not kept either:

```python
from django_rakaia import append_and_project

appended, projected = append_and_project("requests:7", b'{"kind": "APPROVED"}')
```

**See it.**

```console
$ uv run pytest tests/test_django_rakaia/test_append_and_project.py -q
```

→ Deep dive: [Show a change on the next page](project-as-you-append.md)

---

## 50. Find events by a key in their data, fast

**The problem.** A query such as "the newest link for each of these submissions"
filters on a key inside each event's data, and with nothing indexing it the
database reads every event in the stream to answer: 42 ms per lookup on a stream
of 27,138 events.

`AddEventDataIndex` adds an index on that key from a migration in your own app;
reversing the migration drops it:

```python
from django.db import migrations
from django_rakaia import AddEventDataIndex


class Migration(migrations.Migration):
    dependencies = [("django_rakaia", "0014_generation")]
    operations = [AddEventDataIndex("source")]
```

The same read then takes 0.13 ms. Postgres only; on SQLite the step does nothing.

**See it.** No example covers it yet; the tests prove it (the Postgres ones need
`just test-pg`):

```console
$ uv run pytest tests/test_django_rakaia/test_event_data_index.py -q
```

→ Deep dive: [Look up events by a key in their data](django-integration.md#look-up-events-by-a-key-in-their-data)

---

## 51. Set the long-poll wait from settings

**The problem.** A device that is caught up asks to be held until something new
arrives, and the server answers `204` after a fixed wait. That wait came only from
the `LONG_POLL_TIMEOUT` environment variable, read once when the protocol server
module loaded, so a deployment that set it a moment later kept 3 seconds and no
error said so.

Set it like the protocol app's other limits:

```python
# settings.py
RAKAIA_LONG_POLL_TIMEOUT = 10  # seconds; unset, the environment decides, or 3
```

Outside settings, export `RAKAIA_LONG_POLL_TIMEOUT`; the older `LONG_POLL_TIMEOUT`
still works when that is unset. Either is now read when the server starts.

**See it.** No example covers it yet; the tests prove it:

```console
$ uv run pytest tests/test_django_rakaia/test_integration_entry_point.py tests/test_rakaia/test_server_options.py -k "long_poll or variable or seconds" -q
```

→ Deep dive: [Protect the protocol app](django-integration.md#protect-the-protocol-app)

---

## 52. Pass an event's envelope on as one value

**The problem.** Code that reads an event and writes another carrying the same
label, metadata, time, tags and correlation id had to copy five fields one by one,
and a field added later was silently left behind.

Take the envelope as one value instead:

```python
from rakaia import Envelope

(message,), _ = store.read("submissions/tf")
envelope: Envelope = message.envelope
envelope.label, envelope.tags  # the same values as message.label, message.tags
```

`options.envelope` gives the same value from an append's `AppendOptions`. A store
that plans its own writes now builds a `PlannedWrite` with `envelope=Envelope(...)`;
see [Upgrading](https://github.com/joshbrooks/rakaia/blob/main/UPGRADING.md).

**See it.** No example covers it yet; the tests prove it:

```console
$ uv run pytest tests/test_django_rakaia/test_envelope_value.py -q
```

→ Deep dive: [The event envelope](event-envelope.md#payload-vs-envelope)

---

## 53. Replay events you already hold

**The problem.** Replay only started from a store, so code that already had the
events, such as the ones an append just wrote or a page it had read, had to wrap them
in a throwaway store first.

Hand them over directly, saying where the first one sits in its stream:

```python
from rakaia import CollectingExecutor, replay_messages

result = store.append("orders", body)
replay_messages(result.messages, "orders", CollectingExecutor(), first_seq=41)
```

`first_seq` picks each event's handler version, as a full replay would. An append's
`messages` lists every message it stored, which is more than one when a JSON stream
splits an array.

**See it.** No example calls it directly yet; the tests prove it:

```console
$ uv run pytest tests/test_rakaia/test_replay_messages.py -q
```

→ Deep dive: [Versioned handlers](versioned-handlers.md)

---

## 54. Ask the log where an event falls

**The problem.** Handlers are chosen by an event's position in its stream, but the
log hands out opaque offsets, so learning how many events a stream holds meant
reading all of them yourself.

Ask the store instead:

```python
length = store.seq_of(path, store.get_current_offset(path))  # events in the stream
position = store.seq_of(path, offset)  # the seq of the next event after offset
```

All three stores answer it (the `ReportsSeq` contract); the Django store with one
count, without loading any events.

**See it.** The tea shop counts its log this way:

```console
$ just shop-demo
```

→ Deep dive: [Write your own store](write-your-own-store.md)

---

## 55. Wake a consumer when an event arrives

**The problem.** A consumer moved only when something ran it, usually a scheduled job,
so a new event waited for the next run.

Name a function that runs the consumer, and the stream that should wake it:

```python
# settings.py
RAKAIA_WAKE_CONSUMERS = {
    "orders": ["billing.consumers.run_invoices"],
}
```

When an append to `orders` commits, rakaia queues a Django task that calls
`run_invoices`. One that rolls back queues nothing. The task never carries the event,
so the consumer still reads the stream in order from its saved cursor.

**See it.** No example runs a task worker yet; the tests prove it:

```console
$ uv run pytest tests/test_django_rakaia/test_wake_consumers.py -q
$ just test-pg tests/test_django_rakaia/test_wake_real_worker.py -q   # separate workers
```

→ Deep dive: [Subscriber cursors](subscriber-cursors.md#run-it-when-an-event-arrives)

---

## 56. Refuse an append decided from a stale read

**The problem.** A writer reads a stream, decides from it (is there budget left? has
this been approved already?) and appends. If someone else wrote in between, the
decision was made on old facts. `seq` could not catch that when the other writer sent
no `seq`, and a model save never does.

State how many events you read:

```python
from rakaia import AppendOptions, ExpectedCountMismatch

messages, _ = store.read(path)
decision = decide(messages)
try:
    store.append(path, decision, AppendOptions(expected_count=len(messages)))
except ExpectedCountMismatch:
    ...  # someone wrote first: read again and decide again
```

The count is taken under the lock the append takes anyway, so two writers deciding
from the same read cannot both land, and a refused append writes nothing. In a batch,
each item is checked against the stream the items before it leave behind.

**See it.** The store contract runs it on all three stores, and the race on Postgres:

```console
$ uv run pytest tests/test_rakaia/test_server_store_contract.py tests/test_rakaia/test_jsonl_store_contract.py tests/test_django_rakaia/test_server_store_contract.py -q -k "count and not still_counts and not limit_counts"
$ just test-pg tests/test_django_rakaia/test_locking.py -q -k stale_count
```

→ Deep dive: [Glossary — expected count](glossary.md#expected-count)

---

## 57. Give a handler a class instead of a dict

**The problem.** A handler reads an event by key: `event["total"]`. Misspell the key, or
receive a number as text, and you find out while replaying, or from a wrong row. Your
editor cannot help, because nothing says what the event holds.

**What rakaia does.** Describe the event as a frozen dataclass and name it when you
register the handler:

```python
from dataclasses import dataclass
from decimal import Decimal

from django_rakaia import append_event
from rakaia import Upsert, register_simple


@dataclass(frozen=True)
class OrderPlaced:
    order_id: str
    total: Decimal


@register_simple("orders", "orders", payload_type=OrderPlaced)
def orders(event: OrderPlaced) -> Upsert:
    return Upsert("shop.Order", {"order_id": event.order_id}, {"total": event.total})


append_event(store, "orders", OrderPlaced("A-1", Decimal("9.90")), label="placed")
```

An event that does not fit stops with an error naming the field and never the value. A
field the class does not mention is ignored, so a producer can add one. Editing the class
is reported as drift, like editing the handler. Handlers that take a dict work as before.

**See it.** Two linked tables, rebuilt through handlers written this way:

```console
$ just cookbook-demo
```

→ Deep dive: [Give a handler a class instead of a dict](versioned-handlers.md#give-a-handler-a-class-instead-of-a-dict)

---

## 58. Let a type checker find the mistake

**The problem.** A handler that returned a row instead of an effect, or a cursor saved
with its arguments swapped, looked fine to an editor and failed when it ran. Worse,
`on_error="hault"` did not fail at all: it acted as `"skip"` and passed over the event.

Say what each thing is, and a type checker reports the first two before you run anything:

```python
from typing import Any

from django_rakaia import commit_cursor
from rakaia import Upsert, register_simple


@register_simple("orders", "orders")
def orders(event: dict[str, Any]) -> Upsert:  # returning the event would be reported
    return Upsert("shop.Order", {"id": event["id"]})


messages, _ = store.read("orders")
commit_cursor("reporting", "orders", messages[-1].offset)  # an `Offset`, not any text
```

The third needs no type checker: a misspelt `on_error` or `on_drift` now raises
`ValueError` before any event is applied. The fixed choices are enums, such as
`OnErrorPolicy.HALT` and `OutcomeStatus.FAILED`, and the plain text still works when
your code runs. What a type checker may newly report in yours is listed in
[Upgrading](https://github.com/joshbrooks/rakaia/blob/main/UPGRADING.md).

**See it.** No example covers it; `tests/typing/` holds the mistakes, each marked as one
the checker must report:

```console
$ just typecheck
```

→ Deep dive: [Versioned handlers](versioned-handlers.md)

---

## Where to go next

- Want the reference for handlers, upcasters and drift? → [Versioned handlers](versioned-handlers.md)
- Adopting rakaia over an existing signal-based pipeline? → the
  [`formkit_submissions`](../examples/formkit_submissions/) spike proves a
  parity migration end-to-end.
- Deploying? → [Deployment](deployment.md).
