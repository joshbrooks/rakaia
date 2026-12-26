"""An outcome holds enums, and what a store keeps for it has not changed."""

from __future__ import annotations

from enum import StrEnum

import pytest

from rakaia import Outcome, OutcomeStatus, Stage, decode_outcome, encode_outcome

# Written by the version before `stage` and `status` were enums.
STORED_REFUSED = (
    '{"attempt": 1, "consumer": "c", "offset": null, "params": {"n": "1"}, '
    '"reasons": ["r"], "sequence_key": "k", "stage": "append", '
    '"status": "refused", "stream_path": "s", "subject": "a"}'
)
STORED_FAILED = (
    '{"attempt": 2, "consumer": "c", "offset": "5", "params": {}, "reasons": [], '
    '"sequence_key": "k", "stage": "project", "status": "failed", '
    '"stream_path": "s", "subject": "a"}'
)


def outcome(**changed: object) -> Outcome:
    fields: dict = {
        "consumer": "c",
        "stream_path": "s",
        "subject": "a",
        "offset": "5",
        "sequence_key": "k",
        "stage": Stage.PROJECT,
        "status": OutcomeStatus.FAILED,
        "attempt": 2,
    }
    return Outcome(**fields | changed)


REFUSED = outcome(
    offset=None,
    stage=Stage.APPEND,
    status=OutcomeStatus.REFUSED,
    reasons=("r",),
    params={"n": "1"},
    attempt=1,
)


@pytest.mark.parametrize(
    ("value", "stored"), [(REFUSED, STORED_REFUSED), (outcome(), STORED_FAILED)]
)
def test_the_stored_text_is_what_it_was_and_reads_back_equal(value, stored):
    assert encode_outcome(value) == stored
    read = decode_outcome(stored)
    assert read == value
    assert type(read.stage) is Stage
    assert type(read.status) is OutcomeStatus


def test_plain_text_becomes_the_enum():
    built = outcome(stage="project", status="failed")
    assert built == outcome()
    assert (type(built.stage), type(built.status)) == (Stage, OutcomeStatus)
    assert (built.stage, built.status) == ("project", "failed")


class _OtherEnum(StrEnum):
    PROJECT = "project"
    FAILED = "failed"


@pytest.mark.parametrize(
    "changed",
    [
        {"stage": _OtherEnum.PROJECT},
        {"status": _OtherEnum.FAILED},
        {"stage": "bogus"},
        {"status": "bogus"},
        {"stage": OutcomeStatus.FAILED},
        {"status": ["failed"]},
        {"status": None},
    ],
)
def test_anything_else_is_refused_and_the_choices_named(changed):
    choices = "'append', 'project'" if "stage" in changed else "'failed', 'refused'"
    with pytest.raises(ValueError, match=f"expected one of {choices}"):
        outcome(**changed)


def test_an_enum_is_still_refused_where_plain_text_is_stored():
    with pytest.raises(ValueError, match="expected text, got Stage"):
        outcome(params={"stage": Stage.APPEND})
