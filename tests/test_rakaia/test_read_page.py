"""`read` answers with names as well as positions."""

from __future__ import annotations

import pytest

from rakaia import JsonlStreamStore, Offset, ReadPage, StampedOffsetStore, StreamStore
from rakaia.types import StreamMessage


@pytest.fixture(params=["memory", "file", "stamped"])
def store(request, tmp_path):
    if request.param == "file":
        return JsonlStreamStore(tmp_path)
    if request.param == "stamped":
        return StampedOffsetStore(StreamStore(), stamp=lambda _path: "app")
    return StreamStore()


@pytest.mark.parametrize("limit", [None, 1, 2])
def test_a_page_reads_by_name_and_still_unpacks(store, limit):
    store.create("s", content_type="text/plain")
    store.append_many("s", [(b"a", None), (b"b", None)])

    page = store.read("s", limit=limit)

    assert type(page) is ReadPage
    messages, up_to_date = page
    assert [m.data for m in page.messages] == [b"a", b"b"][:limit]
    assert messages is page.messages
    assert page.up_to_date is up_to_date is (limit != 1)


def test_an_offset_is_plain_text_when_it_runs():
    """`type(x) is str` is what an outcome's storage insists on."""
    assert type(Offset("5")) is str
    assert type(StreamMessage(data=b"", offset=Offset("5"), timestamp=0).offset) is str
