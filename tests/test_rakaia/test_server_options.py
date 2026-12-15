"""`ServerOptions.long_poll_timeout`: read from the environment when options are built."""

from __future__ import annotations

import pytest

from rakaia import ServerOptions


@pytest.fixture(autouse=True)
def _no_timeout_in_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("RAKAIA_LONG_POLL_TIMEOUT", raising=False)
    monkeypatch.delenv("LONG_POLL_TIMEOUT", raising=False)


def test_the_variable_is_read_when_options_are_built(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Read at class definition, the variable had to be set before the server
    module loaded; a deployment that set it later silently kept 3 s."""
    monkeypatch.setenv("LONG_POLL_TIMEOUT", "0.5")
    assert ServerOptions().long_poll_timeout == 0.5


def test_the_prefixed_variable_wins_over_the_old_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LONG_POLL_TIMEOUT", "0.5")
    monkeypatch.setenv("RAKAIA_LONG_POLL_TIMEOUT", "7")
    assert ServerOptions().long_poll_timeout == 7.0


def test_unset_means_three_seconds() -> None:
    assert ServerOptions().long_poll_timeout == 3.0


def test_a_value_that_is_not_a_number_names_the_variable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LONG_POLL_TIMEOUT", "abc")
    with pytest.raises(ValueError, match="LONG_POLL_TIMEOUT must be a number"):
        ServerOptions()
