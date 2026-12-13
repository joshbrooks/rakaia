"""`append_and_project`: an event and the rows its handlers write commit together.

Every test is `transaction=True` with both aliases declared. Under a plain
`django_db` marker pytest-django holds a transaction open on every alias, which
would supply a missing `transaction.atomic(using=...)` and make the rollback
tests pass with the transaction pointed at the wrong database (see CLAUDE.md).
"""

from __future__ import annotations

import json

import pytest

from django_rakaia import DjangoStreamStore, append_and_project, replay_stream
from django_rakaia.models import StreamEvent
from rakaia import StreamStore
from rakaia.effects import Upsert
from rakaia.executors import CollectingExecutor
from rakaia.registry import HandlerRegistry
from rakaia.types import AppendOptions

from .models import Balance, FinanceLine

pytestmark = pytest.mark.django_db(transaction=True, databases=["default", "overlay"])

PATH = "approvals:1"


def _line(delta: int):
    def handler(event):
        return Upsert(
            model_label="test_django_rakaia.FinanceLine",
            lookup={"submission_id": event["id"]},
            defaults={"suku": event["suku"], "delta": delta},
        )

    return handler


def _balance(event, reader):
    """Stage 1: sums the lines stage 0 wrote, so it only works if the reader
    sees this transaction's rows on the store's alias."""
    lines = reader.filter("test_django_rakaia.FinanceLine", suku=event["suku"])
    return Upsert(
        model_label="test_django_rakaia.Balance",
        lookup={"suku": event["suku"]},
        defaults={"total": sum(line.delta for line in lines)},
    )


def _boom(event, _reader):
    if event.get("fail"):
        raise RuntimeError("handler refused")
    return []


def _registry(*, staged: bool = False, failing: bool = False) -> HandlerRegistry:
    registry = HandlerRegistry()
    registry.register("line", PATH, _line(1), 0, None)
    if staged:
        registry.register("balance", PATH, _balance, 0, None, stage=1)
    if failing:
        registry.register("boom", PATH, _boom, 0, None, stage=1)
    return registry


def _body(**fields) -> bytes:
    return json.dumps(fields).encode()


@pytest.fixture
def store():
    store = DjangoStreamStore()
    store.create(PATH)
    return store


@pytest.fixture
def overlay():
    store = DjangoStreamStore(using="overlay")
    store.create(PATH)
    return store


def test_the_rows_exist_as_soon_as_it_returns(store):
    appended, projected = append_and_project(
        PATH,
        _body(id="a", suku="x"),
        store=store,
        handler_registry=_registry(staged=True),
    )

    assert appended.message is not None
    assert projected.events_processed == 1
    assert FinanceLine.objects.get(submission_id="a").delta == 1
    assert Balance.objects.get(suku="x").total == 1


def test_a_failing_handler_leaves_neither_event_nor_rows(store):
    with pytest.raises(RuntimeError, match="handler refused"):
        append_and_project(
            PATH,
            _body(id="a", suku="x", fail=True),
            store=store,
            handler_registry=_registry(failing=True),
        )

    # Stage 0 wrote its line before stage 1 raised; the rollback takes it too.
    assert not FinanceLine.objects.exists()
    assert store.read(PATH)[0] == []
    assert not StreamEvent.objects.exists()


def test_handler_versions_are_picked_as_a_full_replay_picks_them(store):
    registry = HandlerRegistry()
    registry.register("line", PATH, _line(1), 0, 2)
    registry.register("line", PATH, _line(2), 2, None)
    # Position 0 is appended without projecting, so the count cannot be one
    # this function kept for itself.
    store.append(PATH, _body(id="a", suku="x"))
    for name in ("b", "c"):
        append_and_project(
            PATH, _body(id=name, suku="x"), store=store, handler_registry=registry
        )

    deltas = dict(FinanceLine.objects.values_list("submission_id", "delta"))
    assert deltas == {"b": 1, "c": 2}

    dry_run = CollectingExecutor()
    replay_stream(PATH, executor=dry_run, handler_registry=registry, store=store)
    replayed = {
        effect.lookup["submission_id"]: effect.defaults["delta"]
        for effect in dry_run.effects
    }
    assert replayed == {"a": 1, **deltas}


def test_a_json_array_projects_every_element_at_its_own_position():
    store = DjangoStreamStore()
    store.create(PATH, content_type="application/json")
    registry = HandlerRegistry()
    registry.register("line", PATH, _line(1), 0, 2)
    registry.register("line", PATH, _line(2), 2, None)
    store.append(PATH, _body(id="a", suku="x"))

    _, projected = append_and_project(
        PATH,
        json.dumps([{"id": "b", "suku": "x"}, {"id": "c", "suku": "x"}]).encode(),
        store=store,
        handler_registry=registry,
    )

    assert projected.events_processed == 2
    deltas = dict(FinanceLine.objects.values_list("submission_id", "delta"))
    assert deltas == {"b": 1, "c": 2}


def test_a_duplicate_producer_append_projects_nothing(store):
    options = AppendOptions(producer_id="p", producer_epoch=0, producer_seq=0)
    registry = _registry()
    append_and_project(
        PATH, _body(id="a", suku="x"), options, store=store, handler_registry=registry
    )
    appended, projected = append_and_project(
        PATH, _body(id="a", suku="x"), options, store=store, handler_registry=registry
    )

    assert appended.message is None
    assert projected.events_processed == 0
    assert FinanceLine.objects.count() == 1


class TestAnotherAlias:
    """Each of the three places the alias is passed has a test that fails
    without it: the transaction, the executor and the reader."""

    def test_rows_land_on_the_store_alias(self, overlay):
        append_and_project(
            PATH, _body(id="a", suku="x"), store=overlay, handler_registry=_registry()
        )

        assert FinanceLine.objects.using("overlay").filter(submission_id="a").exists()
        assert not FinanceLine.objects.using("default").exists()

    def test_a_later_stage_reads_rows_on_the_store_alias(self, overlay):
        append_and_project(
            PATH,
            _body(id="a", suku="x"),
            store=overlay,
            handler_registry=_registry(staged=True),
        )

        assert Balance.objects.using("overlay").get(suku="x").total == 1

    def test_a_failing_handler_rolls_back_the_append_on_the_store_alias(self, overlay):
        with pytest.raises(RuntimeError, match="handler refused"):
            append_and_project(
                PATH,
                _body(id="a", suku="x", fail=True),
                store=overlay,
                handler_registry=_registry(failing=True),
            )

        assert overlay.read(PATH)[0] == []
        assert not StreamEvent.objects.using("overlay").exists()
        assert not FinanceLine.objects.using("overlay").exists()


def test_a_store_outside_the_database_is_refused():
    store = StreamStore()
    store.create(PATH)
    with pytest.raises(TypeError, match="DjangoStreamStore"):
        append_and_project(PATH, _body(id="a", suku="x"), store=store)  # type: ignore[arg-type]
    assert store.read(PATH)[0] == []
