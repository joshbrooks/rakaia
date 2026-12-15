"""Every store's append takes `AppendOptions`, not `Any`.

The options on an append are where the log hands the framework its envelope
(label, metadata, event time, tags, correlation id), so they are the write half of
the seam between the two. Typed `Any`, a caller could pass anything and only the
store's own rules would notice, by reading each field with `getattr` and a
default. Lives in the Django tests so `DjangoStreamStore` is checked beside the
stores in `rakaia`.
"""

from __future__ import annotations

import inspect
from typing import get_type_hints

import pytest

from django_rakaia.django_store import DjangoStreamStore
from django_rakaia.replay import append_and_project
from rakaia.append import append_if_changed
from rakaia.append_decision import decide_append
from rakaia.context import tags_and_correlation
from rakaia.jsonl_store import JsonlStreamStore
from rakaia.protocols import WritableStore
from rakaia.stamped_offsets import StampedOffsetStore
from rakaia.store import StreamStore
from rakaia.types import AppendOptions

STORES = [
    WritableStore,
    StreamStore,
    JsonlStreamStore,
    StampedOffsetStore,
    DjangoStreamStore,
]


@pytest.mark.parametrize("store", STORES, ids=lambda s: s.__name__)
def test_append_takes_append_options(store: type) -> None:
    assert get_type_hints(store.append)["options"] == AppendOptions | None


@pytest.mark.parametrize("store", STORES, ids=lambda s: s.__name__)
def test_append_many_takes_append_options(store: type) -> None:
    events = get_type_hints(store.append_many)["events"]
    assert events.__args__ == (tuple[bytes, AppendOptions | None],)


@pytest.mark.parametrize(
    ("fn", "param"),
    [
        (append_if_changed, "options"),
        (append_and_project, "options"),
        (tags_and_correlation, "options"),
    ],
    ids=lambda v: getattr(v, "__name__", v),
)
def test_helpers_take_append_options(fn: object, param: str) -> None:
    assert param in inspect.signature(fn).parameters  # type: ignore[arg-type]
    # `context` imports `AppendOptions` for type checking only.
    hints = get_type_hints(fn, localns={"AppendOptions": AppendOptions})
    assert hints[param] == AppendOptions | None


def test_deciding_one_append_takes_options_already_filled_in() -> None:
    # `plan_appends` stands in a default for an item with no options, so the rule
    # itself is never handed None.
    assert get_type_hints(decide_append)["options"] is AppendOptions
