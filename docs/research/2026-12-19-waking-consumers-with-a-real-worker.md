# Waking consumers with a real worker

*Measured 19 December 2026. `RAKAIA_WAKE_CONSUMERS` at `601ba92`, with `django-tasks-db`
0.13.0 workers in their own processes, its queue table in the same Postgres 16 database
unless noted. Run on Django 6.1.4 and on 5.2.20 with the `django-tasks` backport; the
outcomes were the same on both. One workstation, so read the times as a guide.*

| Case | Result |
| --- | --- |
| Normal | Each of 20 appends woke the consumer, which saved its position at the end of the stream. |
| Rolled-back append | No task queued and nothing applied, also with the queue on a connection of its own, where the rollback could not have removed the task. The next committed append worked. |
| Burst: 4 writers, 500 events, 2 workers, 3 runs | 500 applied, in stream order, none twice, none left behind. The workers split them about evenly. |
| Worker killed part-way (`SIGKILL`) | The pass was undone: no rows, no saved position. The task stayed marked as running, and an idle worker had not picked it up after 10 seconds. The next append, a scheduled run, or a wake-up already queued each recovered every event. |
| Worker asked to stop (`SIGTERM`) | It finished the pass, then exited. |
| Queue unavailable | The append succeeded and the event waited for the next append. |

**Time from the append returning to the event being applied** depends on how often the
worker looks, over 20 appends each. The append itself took a median of 27 to 58 ms.

| Worker's `--interval` | Django 6.1.4, median (range) | Django 5.2.20, median (range) |
| --- | --- | --- |
| 1 second (its default) | 714 ms (26 to 1064) | 535 ms (39 to 1083) |
| 0.1 second | 114 ms (48 to 170) | 77 ms (30 to 166) |

Three things to know:

- **A killed worker's event waits** for the next append or scheduled run, because nothing
  in `django-tasks-db` 0.13.0 takes over its task. What `apply` did outside the database
  before the kill happened again on recovery.
- **A queue that does not answer holds up the append.** With the queue on a separate
  server that accepted connections and never replied, the append took 3.1 seconds with a
  connection timeout of 3. A server that refused connections cost under 0.1 second.
- **The logged error is easy to miss.** With `DEBUG` off and no `LOGGING` setting, a
  failed queue printed nothing.

After a burst of 500 the consumer was caught up as soon as the writers finished, but the
two workers needed about 11 more seconds to get through the leftover wake-ups, which found
nothing new.

The two cases that need separate processes are kept, smaller, as
`tests/test_django_rakaia/test_wake_real_worker.py`: a killed worker, and two workers
meeting over 20 events written before they start. Not measured: other worker packages,
and a worker whose machine disappears without closing its database connection.
