"""The envelope is one value on the way in, on the way through and on the way out.

A producer's five envelope fields go in on `AppendOptions`, travel through the
planned write and (on Django) the event row as one `Envelope`, and come back on
`StreamMessage`. Each store is checked end to end, so a store that dropped one
field on the way through fails here instead of reading back a default.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Callable
from pathlib import Path

import pytest

from django_rakaia.django_store import DjangoStreamStore, NewEvent
from rakaia import AppendOptions, Envelope, PlannedWrite, StreamMessage
from rakaia.jsonl_store import JsonlStreamStore
from rakaia.protocols import WritableStore
from rakaia.store import StreamStore

SENT = AppendOptions(
    label="update",
    metadata={"user": "ana"},
    event_ts=1_700_000_000.5,
    tags=("zeta", "alpha"),
    correlation_id="incident-7",
)
EXPECTED = Envelope(
    label="update",
    metadata={"user": "ana"},
    event_ts=1_700_000_000.5,
    tags=("alpha", "zeta"),
    correlation_id="incident-7",
)


def _memory(_tmp: Path) -> WritableStore:
    return StreamStore()


def _jsonl(tmp: Path) -> WritableStore:
    return JsonlStreamStore(tmp / "streams", fsync=False)


def _django(_tmp: Path) -> WritableStore:
    return DjangoStreamStore()


@pytest.mark.django_db
@pytest.mark.parametrize("make", [_memory, _jsonl, _django], ids=lambda m: m.__name__)
def test_every_store_reads_back_the_envelope_it_was_sent(
    make: Callable[[Path], WritableStore], tmp_path: Path
) -> None:
    store = make(tmp_path)
    store.create("s", content_type="application/json")

    store.append("s", b'{"n": 1}', SENT)

    (message,), _ = store.read("s")
    assert message.envelope == EXPECTED


def test_options_show_their_envelope() -> None:
    assert SENT.envelope == EXPECTED


def test_a_message_envelope_is_its_own_fields() -> None:
    message = StreamMessage(
        data=b"{}", offset="0_2", timestamp=0.0, label="create", tags=("a",)
    )

    assert message.envelope == Envelope(label="create", tags=("a",))


def test_an_envelope_cannot_be_reassigned() -> None:
    with pytest.raises(dataclasses.FrozenInstanceError):
        EXPECTED.label = "delete"  # type: ignore[misc]


def test_a_planned_write_still_reads_by_the_old_names() -> None:
    write = PlannedWrite(payloads=(b"{}",), envelope=EXPECTED)

    assert (
        write.label,
        write.metadata,
        write.event_ts,
        write.tags,
        write.correlation_id,
    ) == ("update", {"user": "ana"}, 1_700_000_000.5, ("alpha", "zeta"), "incident-7")


def test_an_event_row_with_no_label_is_stored_as_append() -> None:
    assert NewEvent(data={}).event_type == "append"
    assert NewEvent(data={}, envelope=Envelope(label="delete")).event_type == "delete"
