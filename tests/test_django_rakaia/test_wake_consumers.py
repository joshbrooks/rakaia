"""An append wakes the consumers `RAKAIA_WAKE_CONSUMERS` lists for its stream.

The immediate backend, the default in Django and in the `django-tasks` backport,
runs a task where it is queued, so a wake-up shows here as a call to the
project's function. Everything is `transaction=True`: under a plain `django_db`
test nothing ever commits, so "not woken" would pass whatever the code did.
"""

from __future__ import annotations

import json
import logging
import sys
from importlib import import_module

import pytest
from django.core.exceptions import ImproperlyConfigured
from django.db import transaction

from django_rakaia.checks import check_wake_consumers
from django_rakaia.consumer import django_consumer
from django_rakaia.django_store import DjangoStreamStore
from rakaia import AppendOptions

pytestmark = pytest.mark.django_db(transaction=True, databases=["default", "overlay"])

JSON = AppendOptions(content_type="application/json")
MODULE = "django_rakaia.wake_consumers"

woken: list[str] = []
applied: list[int] = []


def run_invoices() -> None:
    woken.append("invoices")


def run_search() -> object:
    woken.append("search")
    return object()  # like a consumer's result, not something JSON can hold


def run_real_consumer() -> None:
    django_consumer(DjangoStreamStore(), "orders", "invoices").run(
        lambda message: applied.append(json.loads(message.data)["n"]),
        on_error="halt",
    )


async def run_async() -> None:
    woken.append("async")


NOT_A_FUNCTION = 1

INVOICES = f"{__name__}.run_invoices"
SEARCH = f"{__name__}.run_search"


@pytest.fixture(autouse=True)
def _wake_orders(settings):
    settings.RAKAIA_WAKE_CONSUMERS = {"orders": [INVOICES]}
    woken.clear()
    applied.clear()


def _store(*paths: str, using: str | None = None) -> DjangoStreamStore:
    store = DjangoStreamStore(using=using)
    for path in paths:
        store.create(path, content_type="application/json")
    return store


class TestAnAppendWakes:
    def test_each_function_listed_for_the_stream(self, settings):
        settings.RAKAIA_WAKE_CONSUMERS = {"orders": [INVOICES, SEARCH]}
        _store("orders").append("orders", b'{"n": 1}', JSON)
        assert woken == ["invoices", "search"]

    def test_a_real_consumer_runs_until_caught_up(self, settings):
        """The consumer refuses to run inside the append's transaction, so this
        also shows the task starts after it has closed."""
        settings.RAKAIA_WAKE_CONSUMERS = {"orders": [f"{__name__}.run_real_consumer"]}
        store = _store("orders")
        store.append("orders", b'{"n": 1}', JSON)
        assert applied == [1]
        store.append("orders", b'{"n": 2}', JSON)
        assert applied == [1, 2]

    def test_only_on_an_exact_path(self):
        store = _store("orders/1", "order")
        store.append("orders/1", b'{"n": 1}', JSON)
        store.append("order", b'{"n": 1}', JSON)
        assert woken == []

    def test_once_for_a_batch(self):
        _store("orders").append_many("orders", [(b'{"n": 1}', JSON)] * 3)
        assert woken == ["invoices"]

    def test_once_per_append_in_one_transaction(self):
        store = _store("orders")
        with transaction.atomic():
            store.append("orders", b'{"n": 1}', JSON)
            store.append("orders", b'{"n": 2}', JSON)
        assert woken == ["invoices", "invoices"]

    def test_each_stream_an_event_is_fanned_out_to(self, settings):
        settings.RAKAIA_WAKE_CONSUMERS = {"orders": [INVOICES], "stock": [SEARCH]}
        _store().append_to_many(["orders", "stock", "orders"], {"n": 1})
        assert sorted(woken) == ["invoices", "search"]

    def test_create_and_close_do_not(self):
        _store("orders").close_stream("orders")
        assert woken == []


class TestNothingWakesWithoutACommit:
    """Each rolls back, then commits the same append, so a wake-up that never
    fires at all cannot pass."""

    def test_when_the_transaction_rolls_back(self):
        store = _store("orders")
        with transaction.atomic():
            store.append("orders", b'{"n": 1}', JSON)
            assert woken == []
            transaction.set_rollback(True)
        assert woken == []
        assert store.read("orders")[0] == []

        with transaction.atomic():
            store.append("orders", b'{"n": 1}', JSON)
            assert woken == []
        assert woken == ["invoices"]

    def test_when_only_a_savepoint_rolls_back(self):
        store = _store("orders")
        with transaction.atomic():
            with transaction.atomic():
                store.append("orders", b'{"n": 1}', JSON)
                transaction.set_rollback(True)
            store.append("orders", b'{"n": 2}', JSON)
        assert woken == ["invoices"]

    def test_on_the_database_the_stream_is_on(self):
        store = _store("orders", using="overlay")
        with transaction.atomic(using="overlay"):
            store.append("orders", b'{"n": 1}', JSON)
            assert woken == []
            transaction.set_rollback(True, using="overlay")
        assert woken == []

        with transaction.atomic(using="overlay"):
            store.append("orders", b'{"n": 1}', JSON)
            assert woken == []
        assert woken == ["invoices"]


def test_a_queue_that_is_down_does_not_fail_the_append(monkeypatch, caplog):
    """The event is committed by then, so raising would have the caller write it
    again."""
    backend = type(import_module(MODULE).run_consumer.get_backend())

    def refuse(*_args, **_kwargs):
        raise ConnectionError("queue is down")

    monkeypatch.setattr(backend, "enqueue", refuse)
    store = _store("orders")
    with caplog.at_level(logging.ERROR):
        store.append("orders", b'{"n": 1}', JSON)
    assert len(store.read("orders")[0]) == 1
    assert "queue is down" in caplog.text


def test_what_the_function_returns_is_not_the_tasks_result():
    assert import_module(MODULE).run_consumer.enqueue(SEARCH).return_value is None


class TestTheTasksFramework:
    @pytest.fixture(autouse=True)
    def _not_installed(self, monkeypatch):
        monkeypatch.setitem(sys.modules, "django.tasks", None)
        monkeypatch.setitem(sys.modules, "django_tasks", None)
        monkeypatch.delitem(sys.modules, MODULE, raising=False)

    def test_is_not_needed_for_a_stream_the_setting_does_not_name(self, settings):
        store = _store("stock")
        store.append("stock", b'{"n": 1}', JSON)
        del settings.RAKAIA_WAKE_CONSUMERS
        store.append("stock", b'{"n": 2}', JSON)
        assert len(store.read("stock")[0]) == 2

    def test_an_append_that_needs_it_writes_nothing_when_missing(self):
        store = _store("orders")
        with pytest.raises(ImproperlyConfigured, match="RAKAIA_WAKE_CONSUMERS"):
            store.append("orders", b'{"n": 1}', JSON)
        assert store.read("orders")[0] == []

    def test_is_reported_by_the_check_when_missing(self):
        (error,) = check_wake_consumers(None)
        assert error.id == "rakaia.E005"
        assert "rakaia-streams[tasks]" in error.msg


class TestTheCheck:
    def test_a_good_setting_passes(self):
        assert check_wake_consumers(None) == []

    def test_no_setting_passes(self, settings):
        del settings.RAKAIA_WAKE_CONSUMERS
        assert check_wake_consumers(None) == []

    @pytest.mark.parametrize(
        ("value", "says"),
        [
            ([INVOICES], "not a dictionary"),
            # A bare string would otherwise be read one letter at a time.
            ({"orders": INVOICES}, "is not a list"),
            ({3: [INVOICES]}, "not a stream path"),
            ({"orders": [run_invoices]}, "is not a dotted path"),
            # An empty part is a `ValueError` from the import, not an `ImportError`.
            ({"orders": [".consumers.run"]}, "could not be imported"),
            ({"orders": ["no.such.function"]}, "could not be imported"),
            ({"orders": [f"{__name__}.NOT_A_FUNCTION"]}, "is not callable"),
            ({"orders": [f"{__name__}.run_async"]}, "never awaited"),
        ],
    )
    def test_a_bad_setting_is_an_error(self, settings, value, says):
        settings.RAKAIA_WAKE_CONSUMERS = value
        (error,) = check_wake_consumers(None)
        assert error.id == "rakaia.E004"
        assert says in error.msg

    def test_a_task_the_backend_refuses_is_an_error(self, monkeypatch):
        """Such as a `TASKS` whose `QUEUES` leaves out the default queue. The error is
        the framework's own, not an `ImproperlyConfigured`."""
        backend = type(import_module(MODULE).run_consumer.get_backend())

        def refuse(*_args):
            raise LookupError("no such queue")

        monkeypatch.setattr(backend, "validate_task", refuse)
        monkeypatch.delitem(sys.modules, MODULE)
        (error,) = check_wake_consumers(None)
        assert error.id == "rakaia.E005"
        assert "no such queue" in error.msg

    def test_a_store_of_your_own_is_not_warned_about(self, settings):
        settings.RAKAIA_STORE = "tests.test_django_rakaia.custom_store.Store"
        assert check_wake_consumers(None) == []

    def test_an_unset_store_is_the_memory_one(self, settings):
        del settings.RAKAIA_STORE
        (warning,) = check_wake_consumers(None)
        assert warning.id == "rakaia.W004"

    @pytest.mark.parametrize("backend", ["memory", "jsonl"])
    def test_a_store_that_wakes_nothing_is_a_warning(self, settings, backend):
        settings.RAKAIA_STORE = backend
        (warning,) = check_wake_consumers(None)
        assert warning.id == "rakaia.W004"
