"""`seq_of`: where an offset falls in a stream, the same on every store that has it."""

from __future__ import annotations

import pytest

from django_rakaia.django_store import DjangoStreamStore
from rakaia import InvalidOffset, StreamNotFound
from rakaia.jsonl_store import JsonlStreamStore
from rakaia.store import StreamStore

pytestmark = pytest.mark.django_db


@pytest.fixture(params=["memory", "jsonl", "django"])
def store(request, tmp_path):
    if request.param == "memory":
        return StreamStore()
    if request.param == "jsonl":
        return JsonlStreamStore(tmp_path, segment_size=2)
    return DjangoStreamStore()


def _filled(store, count: int):
    store.create("s", content_type="application/json")
    for n in range(count):
        store.append("s", f'{{"n": {n}}}'.encode())
    messages, _ = store.read("s")
    return messages


def test_each_offset_reports_the_seq_of_the_message_after_it(store):
    messages = _filled(store, 5)
    assert [store.seq_of("s", m.offset) for m in messages] == [1, 2, 3, 4, 5]
    for m in messages:
        after, _ = store.read("s", m.offset)
        assert len(messages) - len(after) == store.seq_of("s", m.offset)


def test_the_start_is_zero_and_the_current_offset_is_the_length(store):
    _filled(store, 3)
    assert store.seq_of("s", None) == 0
    assert store.seq_of("s", "-1") == 0
    assert store.seq_of("s", store.get_current_offset("s")) == 3


def test_an_empty_stream_has_length_zero(store):
    _filled(store, 0)
    assert store.seq_of("s", store.get_current_offset("s")) == 0


def test_a_missing_stream_or_a_foreign_offset_raises_as_read_does(store):
    _filled(store, 1)
    with pytest.raises(StreamNotFound):
        store.seq_of("nope", None)
    foreign = "abc_def" if not isinstance(store, StreamStore) else "12345"
    with pytest.raises(InvalidOffset):
        store.read("s", foreign)
    with pytest.raises(InvalidOffset):
        store.seq_of("s", foreign)


def test_a_file_store_with_its_oldest_segment_removed_counts_what_read_returns(
    tmp_path,
):
    store = JsonlStreamStore(tmp_path, segment_size=2)
    _filled(store, 5)
    oldest = min(tmp_path.rglob("*.jsonl"), key=lambda p: p.name)
    oldest.unlink()
    messages, _ = store.read("s")
    assert 0 < len(messages) < 5
    assert [store.seq_of("s", m.offset) for m in messages] == list(
        range(1, len(messages) + 1)
    )
    assert store.seq_of("s", store.get_current_offset("s")) == len(messages)
