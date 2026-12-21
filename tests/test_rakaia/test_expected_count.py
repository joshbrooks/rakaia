"""The parts of `expected_count` that are not a store's: the option refuses a
value that is not a count, and the rule refuses to guess when a store forgot to
count. How each store honours it is in the shared server-store contract."""

from __future__ import annotations

import pytest

from rakaia.append_decision import StreamFacts, asks_for_count, decide_append
from rakaia.types import AppendOptions


@pytest.mark.parametrize("bad", [-1, True, 1.0, "1"])
def test_a_value_that_is_not_a_count_is_refused(bad: object) -> None:
    with pytest.raises(ValueError, match="expected_count"):
        AppendOptions(expected_count=bad)  # pyright: ignore[reportArgumentType]


def test_zero_is_a_count() -> None:
    assert AppendOptions(expected_count=0).expected_count == 0


def test_a_store_that_did_not_count_is_a_bug_not_a_pass() -> None:
    with pytest.raises(ValueError, match="did not count"):
        decide_append(StreamFacts(), AppendOptions(expected_count=0), now=0.0)


def test_only_an_append_that_states_a_count_asks_for_one() -> None:
    assert not asks_for_count([None, AppendOptions(seq="1")])
    assert asks_for_count([None, AppendOptions(expected_count=0)])
    assert asks_for_count([AppendOptions(expected_count=0), None])
