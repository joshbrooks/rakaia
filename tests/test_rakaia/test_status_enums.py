"""The fixed choices are enums that still behave as their plain text."""

from __future__ import annotations

import json

import pytest

from rakaia import (
    CollectingExecutor,
    DriftLedger,
    FindingKind,
    HandlerDriftError,
    HandlerRegistry,
    OnDriftPolicy,
    OnErrorPolicy,
    OrderFinding,
    OrderReport,
    PollStatus,
    StreamStore,
    Upsert,
    UpsertOutcome,
    apply_effects,
    consume,
    poll,
    replay,
)


@pytest.fixture
def store() -> StreamStore:
    store = StreamStore()
    store.create("s")
    store.append("s", b'{"a": 1}')
    return store


def fail(_message: object) -> None:
    raise RuntimeError


def test_a_misspelt_on_error_is_refused_before_anything_is_applied(store):
    """It used to act as "skip": the failed event was passed over for good."""
    applied, committed = [], []
    with pytest.raises(ValueError, match="'hault' is not a valid OnErrorPolicy"):
        consume(
            store,
            "s",
            applied.append,
            consumer="c",
            on_error="hault",  # type: ignore[arg-type]
            commit=committed.append,
        )
    assert (applied, committed) == ([], [])


@pytest.mark.parametrize("halt", ["halt", OnErrorPolicy.HALT])
def test_halt_stops_below_the_failed_event_as_text_or_enum(store, halt):
    result = consume(store, "s", fail, consumer="c", on_error=halt)
    assert (result.halted, result.cursor) == (True, None)


def test_a_misspelt_on_drift_is_refused(store):
    """It used to act as "warn", so a strict replay was not strict."""
    with pytest.raises(ValueError, match="'rasie' is not a valid OnDriftPolicy"):
        replay(
            store,
            "s",
            CollectingExecutor(),
            handler_registry=HandlerRegistry(),
            on_drift="rasie",  # type: ignore[arg-type]
        )


def test_a_ledger_made_strict_after_it_was_built_is_strict():
    ledger = DriftLedger()
    ledger.on_drift = "raise"
    with pytest.raises(HandlerDriftError):
        ledger.check(kind="handler", name="h", stored_hash="v2:old", fn=fail)


def test_a_misspelling_assigned_to_a_ledger_later_is_refused():
    ledger = DriftLedger()
    ledger.on_drift = "rasie"  # type: ignore[assignment]
    with pytest.raises(ValueError, match="not a valid OnDriftPolicy"):
        ledger.check(kind="handler", name="h", stored_hash="v2:old", fn=fail)


def _apply_with(outcome: object):
    return apply_effects(
        [Upsert("shop.Order", {"id": 1})],
        upsert=lambda _eff: (outcome, lambda _field: None),  # type: ignore[arg-type,return-value]
        update_run=lambda _run: None,
        delete=lambda _eff: None,
        retire=lambda _eff: [],
    )


@pytest.mark.parametrize(
    ("text", "created", "written", "skipped"),
    [("created", 1, 1, 0), ("written", 0, 1, 0), ("skipped", 0, 0, 1)],
)
def test_an_executor_may_still_report_an_upsert_in_plain_text(
    text, created, written, skipped
):
    report = _apply_with(text)
    assert report.upserts_created == created
    assert report.upserts_written == written
    assert report.upserts_skipped == skipped


def test_an_unknown_upsert_outcome_is_refused():
    """It used to be counted as a written row."""
    with pytest.raises(ValueError, match="not a valid UpsertOutcome"):
        _apply_with("skiped")


@pytest.mark.parametrize(
    "member",
    [*PollStatus, *OnErrorPolicy, *OnDriftPolicy, *UpsertOutcome, *FindingKind],
)
def test_every_member_reads_as_its_plain_text(member):
    text = member.value
    assert member == text
    assert (str(member), f"{member}", json.dumps(member)) == (
        text,
        text,
        json.dumps(text),
    )
    assert {text: 1}[member] == 1


def test_a_poll_status_compares_equal_to_text(store):
    assert poll(store, "s", None).status == "fresh"


def test_an_order_finding_filters_and_prints_by_plain_text():
    finding = OrderFinding(FindingKind.STALE_READ, "totals", "shop.Order", ("lines",))
    assert [f for f in [finding] if f.kind == "stale_read"] == [finding]
    by_text = OrderFinding("stale_read", "totals", "shop.Order")  # type: ignore[arg-type]
    assert OrderReport((by_text,)).stale_reads == (by_text,)
    assert str(finding) == (
        "totals reads shop.Order, which later step(s) lines still change"
    )
