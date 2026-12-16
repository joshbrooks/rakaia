# Examples

Runnable demos in `examples/`. Each is assertion-backed: it prints what it proves
and fails loudly on a regression. Standalone demos need no database; Django demos
migrate themselves.

## Standalone (no Django)

* [protocol_streams](protocol-streams.md) - `StreamStore`, producer fencing, close, `poll` cursors.
* [walkie_talkie](walkie-talkie.md) - `create_app` under uvicorn with no Django, over a `JsonlStreamStore`.
* [multi_owner](multi-owner.md) - `Ref`/`RefResolver`, `reconcile_aggregate(owns=)`, `reconcile_by_key`.
* [sqlite_replay](sqlite-replay.md) - `SqliteExecutor` and `SqliteProjectionReader`: a real database file, no Django.
* [formkit_emission](formkit-emission.md) - formkit-ninja's real `emit`/`wire` seam; absent key vs explicit null.

## Headless event-sourcing (Django)

* [orders](orders.md) - versioned handlers, `effective_from/to`, upcasters, dry-run.
* [formkit_submissions](formkit-submissions.md) - `reconcile_children`, migration parity.
* [formkit_submissions (stream)](formkit-submission-stream.md) - `project_latest`, append log as source of truth.
* [projection_cookbook](projection-cookbook.md) - staged replay, reader, verification.
* [partisipa_history](partisipa-history.md) - pghistory-parity audit + recovery.
* [partisipa_staged](partisipa-staged.md) - staged replay for late-arriving links.
* [partisipa_close](partisipa-close.md) - close-precondition state machine.
* [partisipa_merge](partisipa-merge.md) - `merge_replay` deterministic order.
* [partisipa_repeaters](partisipa-repeaters.md) - nested-repeater tree reconcile.
* [partisipa_intake](partisipa-intake.md) - the consuming loop, durable reading position, outcome records.
* [partisipa_pipeline](partisipa-pipeline.md) - one suku's forms through every step, then `rebuild_and_verify` against live.
* [two_workers](two-workers.md) - the cursor row lock, a forward-only commit, resuming the delta.
* [stream_coverage](stream-coverage.md) - `check_stream_coverage` finding a stream that fell behind its table.
* [consumer_rebuild](consumer-rebuild.md) - a replaced stream, a transient error, and a pass that dies halfway.

## Live SSE (Django, browser)

* [chat](chat.md) - `@stream_model`, multi-stream events, live SSE.
* [polyglot](polyglot.md) - language-scoped streams, live-editable translations.
