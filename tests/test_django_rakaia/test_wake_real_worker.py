"""`RAKAIA_WAKE_CONSUMERS` with a queue and workers in processes of their own.

`test_wake_consumers.py` runs each task where it is queued, which cannot show two
workers meeting or one dying. Here the workers are `django-tasks-db`'s, so this needs
Postgres: the cursor row's lock is what makes two workers take turns.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from django.contrib.auth.models import User
from django.db import connection, transaction

from django_rakaia.consumer import django_consumer
from django_rakaia.django_store import DjangoStreamStore
from django_rakaia.models import ConsumerCursor
from django_rakaia.subscription import load_cursor
from rakaia import AppendOptions

pytestmark = [
    pytest.mark.skipif(
        connection.vendor != "postgresql", reason="needs Postgres row locks"
    ),
    pytest.mark.django_db(transaction=True),
]

JSON = AppendOptions(content_type="application/json")


def run_orders() -> None:
    """What a worker calls. It saves a row for each event, and notes it in a file,
    which unlike the row survives a pass that is lost."""
    workdir = Path(os.environ["RAKAIA_WORKER_DIR"])

    def apply(message) -> None:
        n = json.loads(message.data)["n"]
        with (workdir / "applied").open("a") as applied:
            applied.write(f"{n}\n")
        User.objects.create(username=f"event-{n}")  # unique: a second one raises
        while (workdir / f"hold-{n}").exists():
            time.sleep(0.01)

    django_consumer(DjangoStreamStore(), "orders", "invoices").run(
        apply, on_error="halt"
    )


def _applied(workdir: Path) -> list[int]:
    path = workdir / "applied"
    return [int(n) for n in path.read_text().split()] if path.exists() else []


def _wait_until(condition: Callable[[], bool], what: str) -> None:
    deadline = time.monotonic() + 30
    while not condition():
        assert time.monotonic() < deadline, f"gave up waiting for: {what}"
        time.sleep(0.02)


def _append(*numbers: int) -> None:
    for n in numbers:
        DjangoStreamStore().append("orders", json.dumps({"n": n}).encode(), JSON)


def _caught_up() -> bool:
    head = DjangoStreamStore().get_current_offset("orders")
    return load_cursor("invoices", "orders") == head


def _a_worker_waits_for_a_lock() -> bool:
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' "
            "AND datname = current_database()"
        )
        return cursor.fetchone()[0] > 0


@pytest.fixture
def start_worker(settings, tmp_path) -> Iterator[Callable[[], subprocess.Popen]]:
    settings.TASKS = {"default": {"BACKEND": "django_tasks_db.DatabaseBackend"}}
    settings.RAKAIA_WAKE_CONSUMERS = {"orders": [f"{__name__}.run_orders"]}
    DjangoStreamStore().create("orders", content_type="application/json")
    workers: list[subprocess.Popen] = []

    def start() -> subprocess.Popen:
        command = [sys.executable, "-m", "django", "db_worker"]
        options = ["--no-startup-delay", "--no-reload", "--interval", "0.05"]
        worker = subprocess.Popen(
            command + options,
            cwd=Path(__file__).parents[2],
            env={
                **os.environ,
                "DJANGO_SETTINGS_MODULE": "tests.test_django_rakaia.worker_settings",
                "RAKAIA_WORKER_DB": connection.settings_dict["NAME"],
                "RAKAIA_WORKER_DIR": str(tmp_path),
            },
        )
        workers.append(worker)
        return worker

    yield start
    # Before the test database is emptied: a worker left in a pass holds locks on it.
    for worker in workers:
        worker.kill()
        worker.wait()


def test_two_workers_apply_a_burst_once_and_in_order(start_worker, tmp_path):
    from django_tasks_db.models import DBTaskResult

    # Without this row the second worker waits to insert it, not for its lock.
    ConsumerCursor.objects.create(consumer_id="invoices", stream_path="orders")
    hold = tmp_path / "hold-1"
    hold.touch()
    with pytest.raises(ZeroDivisionError), transaction.atomic():
        _append(0)
        raise ZeroDivisionError
    _append(*range(1, 21))
    # The rollback itself is proved in `test_wake_consumers.py`: this queue shares the
    # events' database, so its task would be rolled back too.
    assert DBTaskResult.objects.count() == 20

    start_worker()
    start_worker()
    _wait_until(_a_worker_waits_for_a_lock, "the second worker to meet the first")
    hold.unlink()

    _wait_until(
        lambda: DBTaskResult.objects.successful().count() == 20, "every task to finish"
    )
    assert _applied(tmp_path) == list(range(1, 21))
    assert _caught_up()


def test_the_next_append_recovers_what_a_killed_worker_was_doing(
    start_worker, tmp_path
):
    hold = tmp_path / "hold-2"
    hold.touch()
    DjangoStreamStore().append("orders", b'[{"n": 1}, {"n": 2}, {"n": 3}]', JSON)
    worker = start_worker()
    _wait_until(lambda: _applied(tmp_path) == [1, 2], "the worker to be part-way")
    worker.kill()
    worker.wait()
    hold.unlink()
    assert not User.objects.exists()  # the whole pass was undone
    assert load_cursor("invoices", "orders") is None

    start_worker()
    _append(4)
    _wait_until(_caught_up, "the next wake-up to catch up")
    assert _applied(tmp_path) == [1, 2, 1, 2, 3, 4]
    assert User.objects.count() == 4
