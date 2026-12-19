"""Wake a consumer when its stream is appended to, through Django Tasks.

`RAKAIA_WAKE_CONSUMERS` maps a stream path to the dotted paths of functions the
project writes, each of which runs one consumer until it is caught up. After an
append commits, one task per function is queued, carrying that dotted path and
never the event: order, the saved cursor and the one-worker lock stay with the
consumer, so a task that finds nothing new is harmless.

`django_store` imports this module only for a stream the setting names, so a
project without the setting never loads a tasks framework. It is not called
`tasks.py` because Celery imports every installed app's `tasks` module, which
would fail on Django 5.2 without the `django-tasks` backport.
"""

from __future__ import annotations

from collections.abc import Iterable

from django.core.exceptions import ImproperlyConfigured
from django.db import transaction
from django.utils.module_loading import import_string

try:
    from django.tasks import task  # pyright: ignore[reportMissingImports]
except ImportError:  # Django 5.2
    try:
        from django_tasks import task  # pyright: ignore[reportMissingImports]
    except ImportError as exc:
        raise ImproperlyConfigured(
            "RAKAIA_WAKE_CONSUMERS needs Django Tasks, which Django has from 6.0. "
            "On an older Django, install rakaia-streams[tasks]."
        ) from exc


@task
def run_consumer(runner: str) -> None:
    """Call the project's function `runner` names. Its return value is dropped:
    a backend stores results as JSON, and a consumer's result is not."""
    import_string(runner)()


def enqueue_on_commit(using: str | None, runners: Iterable[str]) -> None:
    """Queue one task per runner once the transaction on `using` commits.

    Waiting for the commit keeps a worker from reading before the event is there,
    and the immediate backend from running the consumer inside the append's
    transaction, which `DjangoConsumer.run` refuses.

    `robust`, because the event is already committed by then: a queue that is
    down is logged by Django rather than raised, since a caller told that its
    append failed would write the event again.
    """
    for runner in runners:
        # A function, not a `partial`: Django 5.2 logs a robust callback's failure
        # by its `__qualname__`, which a `partial` lacks, so the log line raises.
        def enqueue(runner: str = runner) -> None:
            run_consumer.enqueue(runner)  # pyright: ignore[reportFunctionMemberAccess]

        transaction.on_commit(enqueue, using=using, robust=True)
