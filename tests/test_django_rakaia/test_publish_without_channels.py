"""Appending without the `channels` extra tries the broadcast import once.

Python caches a module once it imports but not an import that failed, so the
store used to retry the failed import on every append. These drive `_publish`
directly; no database is needed, because nothing reads the entries until the
broadcast itself.
"""

from __future__ import annotations

import builtins
import importlib
import sys

import pytest

from django_rakaia import django_store

_SIGNALS = "django_rakaia.channels_signals"


@pytest.fixture
def import_attempts(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Every attempt to import `channels_signals`, as made by `_publish`."""
    seen: list[str] = []
    real_import = builtins.__import__

    def spying(name, *args, **kwargs):
        if name == "channels_signals" or name.endswith(".channels_signals"):
            seen.append(name)
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", spying)
    monkeypatch.setattr(django_store, "_channels_missing", False)
    return seen


def test_without_channels_the_import_is_tried_once(
    monkeypatch: pytest.MonkeyPatch, import_attempts: list[str]
) -> None:
    monkeypatch.setitem(sys.modules, "channels", None)
    monkeypatch.setitem(sys.modules, "channels.layers", None)
    monkeypatch.delitem(sys.modules, _SIGNALS, raising=False)

    for _ in range(5):
        django_store._publish("s", [object()])  # type: ignore[list-item]

    assert len(import_attempts) == 1


@pytest.mark.usefixtures("import_attempts")
def test_with_channels_every_append_still_broadcasts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # From `sys.modules`, which is where `_publish` imports it from; the package
    # attribute can be a stale copy after another test re-imported the module.
    channels_signals = importlib.import_module(_SIGNALS)

    sent: list[str] = []
    monkeypatch.setattr(
        channels_signals,
        "broadcast_entries",
        lambda stream_id, _entries: sent.append(stream_id),
    )

    for i in range(3):
        django_store._publish(f"s{i}", [object()])  # type: ignore[list-item]

    assert sent == ["s0", "s1", "s2"]
