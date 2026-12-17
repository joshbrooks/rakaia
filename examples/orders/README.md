# Orders — versioned handlers, upcasters & replay

A tiny e-commerce projection that shows why versioned handlers exist: **the
sales-tax rule changed on a date, and old orders must keep the tax that was
correct when they were placed.** Replaying the order event stream re-derives an
`OrderSummary` row per order — time-correctly and idempotently.

This is the runnable companion to [`docs/versioned-handlers.md`](../../docs/versioned-handlers.md).

## Run

```sh
just orders-demo           # seed + replay, prints the projection table
just orders-dev            # http://localhost:8002 — same rows in the browser
just orders-live           # http://localhost:8002/live/ — a live-streaming demo
```

Every page carries a nav to a **How it works** explainer
(`http://localhost:8002/info/`) — Mermaid diagrams and code for the replay
pipeline, versioned handlers, multi-owner columns, and `Update`.

Or directly:

```sh
cd examples/orders
uv run python manage.py migrate
uv run python manage.py demo_orders --twice
```

Expected output (abridged):

```
Seeded 6 order events (tax rule changes at seq 3) + 2 loyalty-bonus events.
Dry run: replay would apply 12 effects (no writes yet).
[replay] events=8 effects_applied=12 external=4

order     status       subtotal   rate      tax     total  points  bonus
------------------------------------------------------------------------
ORD-1001  PAID            24.00 0.0000     0.00     24.00      24      0
ORD-1002  PENDING         15.00 0.0000     0.00     15.00       0      0
ORD-1003  PAID            40.00 0.0000     0.00     40.00      40     50
ORD-1004  PAID            30.00 0.1000     3.00     33.00      30      0
ORD-1005  PAID            58.00 0.1000     5.80     63.80      58      0
ORD-1006  CANCELLED       40.00 0.1000     4.00     44.00       0      0

Update: bonus landed on ORD-1003 (+50) and minted NO row for ORD-9999 (a
bonus for an order never placed) — an Upsert would have left a phantom
row. ✓

Replayed again: 6 -> 6 rows — idempotent ✓
```

## What each feature does

| Feature | Where | What to notice |
|---|---|---|
| **Time-correct versions** | `handlers.py` — `order_totals` v1/v2 | Orders at seq < 3 get 0% tax; seq ≥ 3 get 10%. The bugfix-forward never rewrites history. |
| **Upcaster** | `upcasters.py` — `qty` → `quantity` | Events `ORD-1001/1002/1005` use the legacy `qty` key; the upcaster normalises them so handlers only ever see `quantity`. |
| **Sibling handler** | `handlers.py` — `order_loyalty` | Writes a *disjoint* `defaults` key (`loyalty_points`) on the same row as `order_totals` — no `EffectCollisionError`. Only PAID orders earn points. |
| **Update-if-exists** | `handlers.py` — `order_bonus` | A loyalty-bonus event decorates an *existing* order's `bonus_points` via an `Update`. It's a **secondary owner**: the bonus for `ORD-1003` lands, but the bonus for the never-placed `ORD-9999` is a clean no-op — no phantom row. An `Upsert` couldn't express "update only if it exists". |
| **External effect** | `handlers.py` — `order_receipt` | A receipt email as an `ExternalEffect`. No executor applies it; replay hands them back in `ReplayResult.external` (`external=4`) for the caller to route, so re-deriving state never re-sends mail. |
| **Idempotency** | `--twice` | `Upsert` converges: replaying again produces identical rows. |
| **Dry-run preview** | `demo_orders.py` — `CollectingExecutor` | Records the effects replay *would* apply without writing them. The dry-run count matches `effects_applied` — the same primitive you'd use to verify a migration before committing it. |

## Live mode (`just orders-live`)

`just orders-live` serves a live-streaming version at
**http://localhost:8002/live/**. A background *producer* thread invents a random
order every ~0.5–1.5 s, appends it to the event stream, and **incrementally
replays** just the new events (`replay_messages`, fed what each append stored)
through the very same versioned handlers into `OrderSummary`. The page polls a JSON snapshot ~1×/sec
and shows two panels side by side: the raw **event stream** (newest first) and
the derived **projection** table — so you watch events flow in and the read model
update in real time.

About one in four events is a loyalty bonus applied with an `Update`. The feed
labels each: **applied** when it lands on a real order, or **no-op — no such
order** when it targets a fabricated `ORD-GHOST-*`. Watch the projection: a
`ORD-GHOST-*` row **never appears**, because update-if-exists refuses to insert.
That's the whole point of the effect, shown live.

There's also a small form to **submit your own order** (item, quantity, status);
it's enqueued to the producer and shows up on the next poll as an `ORD-YOU-*`
row.

Implementation notes:

* **One thread owns the stream.** rakaia's in-memory `StreamStore` is a
  process-wide singleton but isn't safe for a background writer racing request
  readers. So the producer thread is the only code that touches the store; web
  requests read the durable `OrderSummary` rows (sqlite) and a lock-guarded ring
  buffer of recent events. A form POST doesn't append — it enqueues the order for
  the producer. See `orders/live.py`.
* Because seqs keep climbing past the tax-rule change, live orders are all taxed
  at the v2 (10%) rate; the *time-correct* v1/v2 split is what the static
  `orders-demo` above exists to show.

## How it fits together

* **`seed.py`** — the sample order events. Position in the list = stream `seq`,
  which selects the handler *version*. Each event also carries a
  `schema_version` that drives the upcaster chain.
* **`upcasters.py` / `handlers.py`** — autodiscovered by `django_rakaia` on app
  `ready()` (it imports every installed app's `handlers.py` and `upcasters.py`),
  so the `@register_*` decorators populate the process-wide registries with no
  manual wiring.
* **`management/commands/demo_orders.py`** — seeds the in-memory stream and calls
  `rakaia.replay(...)` with the `DjangoExecutor`, which applies the
  produced effects (an `Upsert` for the order rows, an `Update` for the
  loyalty bonus).
* **`models.py` / `views.py`** — `OrderSummary` is the materialized projection;
  the view just displays it.

### Why seed + replay live in one command

`rakaia`'s `StreamStore` is **in-memory and process-local** — the event log is
not persisted to the database (only the derived `OrderSummary` rows are). So a
separate `manage.py replay orders` invocation would find an empty stream. The
`demo_orders` command therefore seeds and replays in a single process. In a real
deployment you'd back the stream with a durable store, at which point the
built-in `manage.py replay <stream>` command works exactly the same way.

## Drift detection

Not scripted here, because a single-process run computes the registration hash
and the live hash from the same source — they always match. See
[`docs/versioned-handlers.md#drift-detection`](../../docs/versioned-handlers.md)
for how `--strict-drift` catches a handler whose "frozen" source was edited after
old events were already processed under it. The `--strict-drift` flag is wired
through on `demo_orders` so you can see it pass on a clean run.

## Hermeticity — what the fingerprint can and cannot see

```sh
just hermeticity-demo
```

The orders demo above only shows drift passing on a clean run. This one shows the
two shapes registration refuses: a handler that reads the projection table
directly, and one that reads a clock object. Both warn at registration, and with
`RAKAIA_STRICT_HANDLER_FINGERPRINTS=1` both raise `ImpureHandlerError` instead.

It also registers the same wrapped function and the same rate table twice — once
with `functools.partial`, once inside a closure — then edits the policy constant
the wrapped function reads. The partial's fingerprint tracks the edit and the
closure's does not, because a partial is unwrapped while a closure only hashes
its own wrapper. Use `functools.partial` when a stage-0 handler needs a
dependency.

## The tea shop — save, import and rebuild

```sh
just shop        # the page: http://localhost:8004/shop/ (this machine only)
just shop-demo   # the same stations, every claim checked (CI runs this)
```

The shop shares the `orders` stream and the `OrderSummary` table with
`just orders-demo` and `just orders-live`, and "Open a fresh shop" empties both.
Run one at a time, and open a fresh shop after running another.

`demo_orders` seeds the stream and replays it afterwards. The tea shop shows
three calls a real save path makes instead, all against the database store
(`DjangoStreamStore`; this project's default store is in-memory, which cannot
share a transaction with the tables). The page and `manage.py demo_shop` call the
same functions in `orders/shop.py`.

- **The till — `append_and_project`.** Ringing up an order appends it and runs
  its handlers in one transaction, so the row is in the table when the call
  returns. Orders before the tax change still get 0% and later ones 10%, because
  the handler version follows the order's place in the log. A mangled order (a
  price of `"twelve"`) makes the totals handler raise and leaves neither event
  nor row. The same save sent twice by one till (same producer id and seq)
  lands once. "Burn the table" replays the log and gets the same rows.
- **A bunch of customers all at once — `fold_events`.** A group's orders run
  through the same handlers a rebuild uses, numbered from where they land in the
  log, so a group served in a fresh shop straddles the tax change exactly as a
  rebuild would. "Preview the rush" folds into a `CollectingExecutor` and writes
  nothing.
- **The vault — `deny_database_access`.** The log is read first, then rebuilt as
  a dry run with the `default` database locked. The shop's handlers only use the
  event, so they never notice. Hire the sneaky handler, which looks up
  `OrderSummary` directly, and the lock raises `AmbientDatabaseAccess` naming the
  SQL. The lock is tested before each run: a direct query inside it must raise.
- **The ledger — the `django_rakaia` admin.** Installing `django_rakaia` registers
  read-only admin pages for streams, events, entries and outcomes. Open the
  ledger and log in as `shopkeeper` / `tea` (a superuser the page creates in this
  local database) to browse the shop's events. "Try to tear out a page" has the
  shopkeeper try to add an event, edit the newest and delete it: each is refused
  with a 403, "delete selected" is not offered, and the event stays as it was.
