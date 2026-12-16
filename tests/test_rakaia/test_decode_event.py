"""An event that is not JSON fails the same way whichever framework reader finds it.

Every reader that turns stored bytes into a handler's dict goes through
`decode_event`, so each raises `UndecodableEventError` (a `ValueError`) naming
where the event sits. Before, the projection builders raised a bare
`json.JSONDecodeError` that said nothing about which event it was.
"""

from __future__ import annotations

import pytest

from rakaia import StreamMessage, StreamStore
from rakaia.decoding import UndecodableEventError, decode_event
from rakaia.executors import CollectingExecutor
from rakaia.history import history_effects
from rakaia.projections import project_latest
from rakaia.registry import HandlerRegistry
from rakaia.replaying import PipelineEvent, merge_replay, replay
from rakaia.replaying import UndecodableEventError as FromReplaying

BAD = StreamMessage(data=b"not json", offset="0_8", timestamp=0.0)


def _store_with_bad_second_event(path: str) -> StreamStore:
    store = StreamStore()
    store.create(path)
    store.append(path, b'{"n": 1}')
    store.append(path, b"not json")
    return store


def test_replaying_still_exports_the_error_it_raises() -> None:
    assert FromReplaying is UndecodableEventError


def test_decode_event_says_where_the_event_is() -> None:
    with pytest.raises(UndecodableEventError, match=r"at seq=3 in stream='orders'"):
        decode_event(b"{", stream_path="orders", seq=3)


def test_decode_event_returns_the_dict() -> None:
    assert decode_event(b'{"a": 1}') == {"a": 1}


def test_replay_names_the_stream_and_seq() -> None:
    store = _store_with_bad_second_event("s")

    with pytest.raises(UndecodableEventError, match=r"at seq=1 in stream='s'"):
        replay(
            store,
            "s",
            handler_registry=HandlerRegistry(),
            executor=CollectingExecutor(),
        )


def test_merge_replay_names_the_stream_and_seq() -> None:
    store = _store_with_bad_second_event("s")

    with pytest.raises(UndecodableEventError, match=r"at seq=1 in stream='s'"):
        merge_replay(
            store,
            ["s"],
            order_key="n",
            handler_registry=HandlerRegistry(),
            executor=CollectingExecutor(),
        )


def test_project_latest_names_the_offset() -> None:
    with pytest.raises(UndecodableEventError, match=r"at offset='0_8'"):
        project_latest(
            [BAD],
            model_label="app.Row",
            subject_of=lambda e: e["id"],
            defaults_of=lambda _m, _e: {},
        )


def test_history_effects_names_the_offset() -> None:
    with pytest.raises(UndecodableEventError, match=r"at offset='0_8'"):
        history_effects(
            [BAD],
            model_label="app.Audit",
            subject_of=lambda e: e["id"],
            defaults_of=lambda _m, _e: {},
        )


def test_a_pipeline_event_is_read_by_name_and_still_unpacks() -> None:
    item = PipelineEvent(seq=2, event_match="s", event={"a": 1})

    seq, event_match, event = item
    assert (item.seq, item.event_match, item.event) == (seq, event_match, event)
