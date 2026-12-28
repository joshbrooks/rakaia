"""Which store has which optional ability, checked through the contracts.

Code that wants an optional ability asks with `isinstance` against the contract in
`rakaia.protocols` or `rakaia.consumer`. A store that renamed or dropped one of
these methods would not fail anything: the caller would quietly take the "store
cannot do this" branch, and a consumer would stop noticing a replaced stream. This
table is what fails instead.
"""

from __future__ import annotations

import pytest

from django_rakaia.consumer import DjangoConsumerCursorStore
from django_rakaia.django_store import DjangoStreamStore
from rakaia import (
    AdoptsGeneration,
    InMemoryConsumerCursorStore,
    KeepsGeneration,
    ListsStreams,
    ReportsCreated,
    ReportsGeneration,
    ReportsSeq,
)
from rakaia.jsonl_store import JsonlStreamStore
from rakaia.stamped_offsets import StampedOffsetStore
from rakaia.store import StreamStore
from rakaia.subscription import generation_of

STREAM_STORES = {
    StreamStore: {ReportsGeneration, AdoptsGeneration, ListsStreams, ReportsSeq},
    JsonlStreamStore: {
        ReportsCreated,
        ReportsGeneration,
        AdoptsGeneration,
        ListsStreams,
        ReportsSeq,
    },
    DjangoStreamStore: {
        ReportsCreated,
        ReportsGeneration,
        AdoptsGeneration,
        ListsStreams,
        ReportsSeq,
    },
    StampedOffsetStore: {ReportsCreated, ReportsGeneration},
}
ABILITIES = [
    ReportsCreated,
    ReportsGeneration,
    AdoptsGeneration,
    ListsStreams,
    ReportsSeq,
]


@pytest.mark.parametrize("store", STREAM_STORES, ids=lambda s: s.__name__)
@pytest.mark.parametrize("ability", ABILITIES, ids=lambda a: a.__name__)
def test_each_store_has_the_abilities_it_should(store: type, ability: type) -> None:
    assert issubclass(store, ability) == (ability in STREAM_STORES[store])


@pytest.mark.parametrize(
    "cursors", [InMemoryConsumerCursorStore, DjangoConsumerCursorStore]
)
def test_both_cursor_stores_keep_the_stream_stamp(cursors: type) -> None:
    assert issubclass(cursors, KeepsGeneration)


def test_a_store_without_stamps_reports_none() -> None:
    assert generation_of(object(), "s") is None


def test_generation_of_asks_a_store_that_has_them() -> None:
    store = StreamStore()
    store.create("s")
    assert generation_of(store, "s") == store.get_generation("s") is not None


def test_stamped_offsets_refuse_a_store_without_stamps() -> None:
    with pytest.raises(TypeError, match="get_generation"):
        StampedOffsetStore(object(), stamp=lambda path: path)  # type: ignore[arg-type]
