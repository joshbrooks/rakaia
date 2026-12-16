"""`replay_messages`: replay events a caller already holds, numbered from `first_seq`."""

from __future__ import annotations

import json

import pytest

from rakaia import replay_messages
from rakaia.effects import Upsert
from rakaia.executors import CollectingExecutor
from rakaia.registry import HandlerRegistry
from rakaia.replaying import UndecodableEventError, replay
from rakaia.seed import seed_stream
from rakaia.types import StreamMessage

PATH = "orders"


def _message(position: int, **fields) -> StreamMessage:
    return StreamMessage(
        data=json.dumps(fields).encode(), offset=str(position), timestamp=0.0
    )


def _version(name: str):
    def handler(event):
        return Upsert(
            model_label="app.Row", lookup={"id": event["id"]}, defaults={"by": name}
        )

    return handler


def _registry() -> HandlerRegistry:
    """v1 handles positions 0 and 1, v2 every position from 2 on."""
    registry = HandlerRegistry()
    registry.register("row", PATH, _version("v1"), 0, 2)
    registry.register("row", PATH, _version("v2"), 2, None)
    return registry


def _versions(executor: CollectingExecutor) -> dict[str, str]:
    return {e.lookup["id"]: e.defaults["by"] for e in executor.effects}


def test_first_seq_picks_the_handler_version_for_each_position():
    executor = CollectingExecutor()
    replay_messages(
        [_message(0, id="a"), _message(1, id="b")],
        PATH,
        executor,
        first_seq=1,
        handler_registry=_registry(),
    )
    assert _versions(executor) == {"a": "v1", "b": "v2"}


def test_it_agrees_with_a_replay_of_the_whole_stream():
    events = [{"id": name} for name in "abcd"]
    store = seed_stream(PATH, events)
    whole = CollectingExecutor()
    replay(store, PATH, whole, handler_registry=_registry())

    messages, _ = store.read(PATH)
    tail = CollectingExecutor()
    replay_messages(messages[1:], PATH, tail, first_seq=1, handler_registry=_registry())

    assert _versions(tail) == {k: v for k, v in _versions(whole).items() if k != "a"}


def test_replay_start_and_end_still_count_from_the_stream_start():
    store = seed_stream(PATH, [{"id": name} for name in "abcd"])
    executor = CollectingExecutor()
    replay(store, PATH, executor, handler_registry=_registry(), start_seq=1, end_seq=3)
    assert _versions(executor) == {"b": "v1", "c": "v2"}


def test_a_malformed_message_is_named_by_its_position_and_earlier_ones_apply():
    executor = CollectingExecutor()
    bad = StreamMessage(data=b"not json {", offset="9", timestamp=0.0)
    with pytest.raises(UndecodableEventError) as raised:
        replay_messages(
            [_message(0, id="a"), bad],
            PATH,
            executor,
            first_seq=5,
            handler_registry=_registry(),
        )
    assert "at seq=6 " in str(raised.value)
    assert _versions(executor) == {"a": "v2"}


def test_a_negative_replay_bound_counts_as_zero_not_from_the_end():
    store = seed_stream(PATH, [{"id": name} for name in "abcd"])
    from_start = CollectingExecutor()
    replay(store, PATH, from_start, handler_registry=_registry(), start_seq=-2)
    assert _versions(from_start) == {"a": "v1", "b": "v1", "c": "v2", "d": "v2"}
    nothing = CollectingExecutor()
    replay(store, PATH, nothing, handler_registry=_registry(), end_seq=-1)
    assert nothing.effects == []
