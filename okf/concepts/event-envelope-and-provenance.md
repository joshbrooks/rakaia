---
type: Concept
title: Event envelope & provenance
description: The label/metadata/timestamp envelope on each event, and the history read-model derived from it.
tags: [concept, event-sourcing, history]
status: stable
generated: { by: claude-code/opus-4-8, at: 2026-07-28T00:00:00Z }
---

# Definition

Each appended event can carry an envelope: a change `label` (create/update/delete
→ +/~/-), an open `metadata` dict (actor, url, causation), and a logical
`event_ts`. `provenance()` attaches an ambient actor to appends within its scope.
Because the log retains every enveloped event, a stream reproduces a
django-pghistory-style audit trail and can recover a "peak" snapshot even after a
blank save — the history read-model.

# Public API

Imported from `rakaia`:

* Envelope fields on `AppendOptions(label, metadata, event_ts, tags,
  correlation_id)` and `StreamMessage(label, metadata, event_ts, tags,
  correlation_id)`. Tags read back sorted and de-duplicated; a tag is at most
  100 characters and a correlation id at most 128, neither containing NUL or
  invalid UTF-8,
  checked before anything is written (`ValueError`) — for an append that will be
  written; one refused as closed or fenced out is not checked.
* `Envelope(label, metadata, event_ts, tags, correlation_id)` — the five fields as one
  frozen value; `StreamMessage.envelope` and `AppendOptions.envelope` are read-only
  views of their own fields, and `PlannedWrite.envelope` is what a planned write stores
  (ADR 0010).
* An append that sets no `event_ts` gets the store's own stamp, on every store
  (`DjangoStreamStore` included since `0.9.0`). The items of one batch that set
  none share one stamp.
* `AppendResult.event_id` — the `StreamEvent` id from `DjangoStreamStore`;
  `None` from the in-memory and JSONL stores.
* `provenance(...)` context manager; `get_provenance()`.
  `provenance(correlation=...)` supplies the correlation id of an append that
  gives none; an explicit one wins. Unrelated to `Upsert(produces=...)`.
  A stream's initial `PUT` body is not an append and records neither, on every
  store (`DjangoStreamStore` recorded both before `0.9.0`).
* History helpers: `history_effects`, `recover_peak_snapshot`, `label_marker`,
  `envelope_actor`.

# Demonstrated by

* [formkit_submissions (stream)](../examples/formkit-submission-stream.md) — envelope, `history_effects`, actor recovery.
* [partisipa_history](../examples/partisipa-history.md) — pghistory-parity audit + `recover_peak_snapshot`.
* [formkit_submissions](../examples/formkit-submissions.md) — `AppendOptions(label=…)` + `provenance()`.

# Deeper reference

* Human docs: `docs/event-envelope.md`, `docs/history-read-model.md`, `docs/pghistory-retirement.md`.
* Source: `src/rakaia/history.py`, `src/rakaia/context.py`.
