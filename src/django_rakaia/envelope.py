"""The append envelope and the live fold — the two rituals every consumer retypes.

Two shapes show up at nearly every durable call site in a real Django consumer,
and neither is hard enough to be interesting or short enough to be safe:

* **Append an enveloped event** — JSON-encode the payload with Django's encoder,
  create the stream if it isn't there, wrap the label/actor/timestamp in an
  `AppendOptions`.
* **Fold a batch live** — encode the events as messages and `replay_messages()`
  them through a handler registry with a reader bound, so a projection can be
  materialised at write time using the same handlers a rebuild will use.

The first production consumer wrote the append ~37 times across 18 files and the
fold 11 times, and left a warning in its own module that names the risk exactly:
*"a second write path which re-implements the envelope is a path no gate
covers."* A copy that drifts — a missing `event_ts`, a `metadata` that is `None`
instead of `{}`, a `json.dumps` without the Django encoder — produces events that
replay differently from every other event in the same stream, and no test
anywhere is looking at the difference.

These live in `django_rakaia` rather than `rakaia` because both are Django-shaped:
the encoder is `DjangoJSONEncoder`, and the fold's default executor writes Django
models. The core package stays dependency-free.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import is_dataclass
from typing import TYPE_CHECKING, Any

from django.core.serializers.json import DjangoJSONEncoder

from rakaia import AppendOptions, AppendResult
from rakaia.effects import Executor
from rakaia.payloads import encode_payload
from rakaia.protocols import ProjectionReader, WritableStore
from rakaia.registry import HandlerRegistry
from rakaia.replaying import replay_messages
from rakaia.types import Offset, StreamMessage

if TYPE_CHECKING:
    from _typeshed import DataclassInstance

#: The in-memory stream path a live fold replays through.
#:
#: **Arbitrary, but load-bearing.** The store is in-memory and thrown away per
#: call, so the value means nothing on its own — but a registry's ``event_match``
#: has to name it for the handlers to fire, which makes it part of the calling
#: contract rather than an implementation detail. It is a constant so both sides
#: can refer to one name instead of repeating a string.
#:
#: The leading underscore marks it as rakaia's own namespace, so it cannot
#: collide with a consumer's stream paths. It previously read
#: ``"produce/submission"`` — domain language borrowed from the first consumer,
#: which implied a convention that does not exist and made every other consumer
#: register handlers against another project's vocabulary (#100).
SCRATCH_PATH = "_scratch/fold"


def _event_bytes(payload: dict[str, Any] | DataclassInstance) -> bytes:
    """The stored form of an event given as a dict or as a frozen dataclass.

    A dataclass goes through `encode_payload`, because `DjangoJSONEncoder` cuts a
    `datetime` to milliseconds and the handler would read back a different value.
    """
    if is_dataclass(payload):
        payload = encode_payload(payload)
    return json.dumps(payload, cls=DjangoJSONEncoder).encode("utf-8")


def append_event(
    store: WritableStore,
    stream_path: str,
    payload: dict[str, Any] | DataclassInstance,
    *,
    label: str,
    actor: Any = None,
    event_ts: float | None = None,
    metadata: dict[str, Any] | None = None,
    tags: Sequence[str] = (),
    correlation_id: str | None = None,
) -> AppendResult:
    """Append one enveloped event to ``stream_path``, creating the stream if absent.

    Returns the store's `AppendResult`; from `DjangoStreamStore` its
    ``event_id`` is the new `StreamEvent` row, for a caller that links to it.

    The envelope, fixed so every call site produces the same shape:

    * the payload is a dict, or a frozen dataclass, which `encode_payload` turns into
      one: a value that does not fit its field raises `PayloadMismatchError` before
      anything is written. Only its fields are stored, so it needs the one your handlers
      route on (``match_field``), or none of them will see the event;
    * a dict is JSON-encoded with `DjangoJSONEncoder`, so a `UUID`,
      `datetime` or `Decimal` survives the trip rather than raising `TypeError`
      at insert time;
    * an ``actor`` is recorded under ``user`` — the key
      `rakaia.history.envelope_actor` reads. Ambient `provenance()` still merges
      underneath, so a request-scoped `url`/`causation` is not shut out. A
      ``None`` actor is *omitted* rather than written: `merge_provenance` layers
      ambient under explicit, so an explicit ``{"user": None}`` would beat the
      actor `ProvenanceMiddleware` had already stamped on the block — turning
      the caller's silence into a positive assertion that nobody did this;
    * ``event_ts`` is passed through. ``None`` means "order by append time",
      which is the pre-existing default, not a silent loss of ordering;
    * ``metadata`` is recorded as given, with the actor laid over it under
      ``user``; ``tags`` and ``correlation_id`` go to `AppendOptions` unchanged,
      so an invalid one raises `ValueError` before anything is written.

    A dict is encoded as `rakaia.seed_stream` encodes it, handed the
    Django encoder. This calls the store itself rather than `seed_stream` only
    because `seed_stream` returns the store, and a caller here needs the result.

    ``create()`` is called unconditionally rather than guarded by ``has()``:
    creation is idempotent by contract and — as
    ``rakaia/testing/store_contract.py::test_create_on_an_existing_stream_preserves_its_messages``
    pins — a redundant create cannot truncate a populated stream or rewind its
    offsets. One round trip instead of two.
    """
    options = AppendOptions(
        label=label,
        metadata=(
            {**(metadata or {}), "user": actor} if actor is not None else metadata
        ),
        event_ts=event_ts,
        tags=tuple(tags),
        correlation_id=correlation_id,
    )
    data = _event_bytes(payload)
    store.create(stream_path)
    return store.append(
        stream_path,
        data,
        options,
    )


def fold_events(
    events: Sequence[dict[str, Any] | DataclassInstance],
    registry: HandlerRegistry,
    *,
    reader: ProjectionReader | None = None,
    executor: Executor | None = None,
    label: str = "import",
    scratch_path: str = SCRATCH_PATH,
    start_seq: int,
) -> None:
    """Project ``events`` now, through the handlers a replay would use.

    Each is a dict or a frozen dataclass, as `append_event` takes.

    Encodes ``events`` as messages, in list order, and replays them through
    ``registry`` with `replay_messages` — staged, and reader-bound when ``reader``
    is given so stage-1 handlers resolve against the rows stage 0 just wrote.

    ``scratch_path`` is the match string, and must match the ``event_match`` the registry's handlers were
    registered against, or nothing fires. It defaults to `SCRATCH_PATH`; register
    against that same constant rather than repeating the string.

    ``start_seq`` is the position ``events[0]`` has in the real stream it belongs
    to, which is what a rebuild numbers it. A handler version is chosen by that
    number, so a wrong one picks the wrong handler and can disagree with a
    rebuild once the stream is past a version boundary. It has no default, so a
    caller cannot number from 0 by forgetting it: pass the entity stream's event
    count before this batch is appended, which a store with `ReportsSeq` gives as
    ``store.seq_of(path, store.get_current_offset(path))``.

    The point is that write-time projection and rebuild-time projection run the
    *same* handler code. A consumer that instead materialises rows directly at
    write time has two implementations of one projection, and a rebuild that
    disagrees with live is then indistinguishable from a rebuild that is correct.

    A fold stores nothing: it leaves nothing in the durable log (append
    separately, with `append_event`, if the event should also be recorded), and
    successive folds cannot replay each other's events.

    ``executor`` defaults to a `DjangoExecutor`. Pass a `CollectingExecutor` to
    see what a fold *would* write without writing it.
    """
    if not events:
        return

    from .effect_executor import DjangoExecutor

    # Encoded as `append_event` would store them; the offsets are positions in
    # this list and are never read.
    messages = [
        StreamMessage(
            data=_event_bytes(event),
            offset=Offset(str(index)),
            timestamp=0.0,
            label=label,
        )
        for index, event in enumerate(events)
    ]
    replay_messages(
        messages,
        scratch_path,
        executor or DjangoExecutor(),
        first_seq=start_seq,
        handler_registry=registry,
        reader=reader,
    )
