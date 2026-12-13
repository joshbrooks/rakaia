# ADR 0009 — Projecting as you append

- **Status:** Accepted (unreleased)
- **Date:** 2026-12-14
- **Deciders:** rakaia maintainers, with the sshcert approval site as the first consumer
- **Related:** [ADR 0007](./0007-an-outcome-is-recorded-where-the-cursor-is-committed.md)
  (where a consumer records a failed apply);
  [ADR 0002](./0002-framework-vs-protocol-server-boundary.md) (what the core may
  depend on); `src/django_rakaia/replay.py`, `src/django_rakaia/django_store.py`,
  issue #424.

## Context

A web app that records "approved" as an event and then redirects wants the next page
to show it approved. Usually the tables are filled after the fact, by `replay_stream`,
`manage.py replay` or a consumer, so the request still reads as pending for a while.

`fold_events` already projects at write time, through the handlers a replay would use,
but it leaves three things to the caller: appending (separately, with `append_event`),
the transaction around both, and the stream position (`start_seq`). Its executor
defaults to the `default` alias. Each app could close the gap itself, with
`fold_events` or with `replay_stream(start_seq=i, end_seq=i + 1)` inside one
transaction, but every step of that is easy to get subtly wrong. The position must
be counted the way `replay()` counts it or the wrong handler version runs; the transaction must be opened on the
store's alias, or on another database the append commits on its own and a failing
handler leaves it behind; and a JSON stream that splits an array stores several
events from one append.

## Decision

1. **`django_rakaia.append_and_project` appends one item and runs the handlers on
   exactly the events it stored, inside one `transaction.atomic(using=<store alias>)`.**
   The event and its rows commit together, or a refusal or a handler's exception
   rolls both back. The executor and reader are the Django ones on the same alias.
2. **Handler versions are chosen by the event's position in the whole stream**, so a
   later rebuild reproduces the same rows. The position is read while the append's
   row lock is still held, so no other writer can move it.
3. **It is in the Django half only.** The core cannot see a transaction, and without
   one there is nothing to make "event without rows" impossible. Any store other than
   `DjangoStreamStore` is refused with `TypeError` before anything is appended.
4. **Outside effects are returned, not sent**, as in every replay.

## Consequences

- **No conflict with ADR 0007.** That decision is about recording a failed apply where a
  consumer commits its cursor. Here there is no failed apply to record: a failure
  rolls the append back with it, and the caller gets the exception.
- **Effects can be applied twice.** A consumer that later follows the same stream
  applies the same effects again. Handlers already have to tolerate that, because
  consumers deliver at least once (#288).
- **Stage > 0 handlers and reducers see only the rows already in the tables**, as in a
  replay that starts partway through a stream. That is correct when earlier events have
  been projected, which is the case this is for.
- **The stream stays locked while handlers run.** On Postgres, other appends to the same
  stream wait for the projection to finish, and appends to other streams do not. SQLite
  has one writer per database, so there a slow handler holds up every write.
