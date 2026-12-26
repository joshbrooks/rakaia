"""Per-consumer stream cursors: read a stream incrementally with rewind detection.

A durable stream already carries monotonic offsets, so "give me what changed
since I last looked" is just *remember the last offset, read after it*. This is
the streams-native form of a hand-rolled ``last_change_id`` sync API (a
per-consumer cursor + a "the log was rebuilt, resync" signal).

`poll` is store-agnostic and pure with respect to the store: it derives its
status entirely from the stored cursor versus the current head, so replaying the
same reads yields the same result. It works over any `ReadableStore` that also
exposes ``get_current_offset`` — both the in-memory `StreamStore` and the Django
`DjangoStreamStore` qualify.

The consumer holds the cursor; `django_rakaia` provides a durable place to keep
it (`ConsumerCursor`) plus `load_cursor`/`commit_cursor` helpers, so a consumer
survives restarts and resumes exactly where it left off.

`consume` is the loop around `poll` that rakaia documented and did not have:
poll, apply, record any outcome, commit the cursor — in that order, with the
record written outside whatever transaction the apply used and the commit last.
See ADR 0007 for why each half of that order is load-bearing.

Rewind detection is offset-based: if the stored cursor sorts *after* the current
head, the log shrank beneath it, so the consumer resets and re-reads from the
start. Store offsets are **globally monotonic** — a stream recreated at a path
issues offsets strictly greater than any it issued before (#34, the EventStoreDB
``$all`` / Kinesis model) — so a normal delete+recreate can never collide with a
stale cursor: the recreated content sorts *past* it and is delivered as an
ordinary ``advanced``. ``rewound`` is therefore a **defensive** status: it fires
only for a genuinely truncated log or a cursor carried over from a different
stream, where the head really does sort before the cursor.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from enum import StrEnum
from typing import Literal

from .errors import EXCEPTION_TYPE_KEY, UNHANDLED, RakaiaError
from .offsets import after as offsets_after
from .outcomes import Outcome, OutcomeStatus, Stage
from .protocols import CursorStore, OutcomeStore, ReportsGeneration
from .types import Offset, StreamMessage

_log = logging.getLogger("rakaia.subscription")


class PollStatus(StrEnum):
    """Outcome of a `poll`:

    * ``fresh`` — first poll (no prior cursor); every message returned.
    * ``advanced`` — new messages since the cursor; the delta returned.
    * ``caught_up`` — no messages live above the cursor; nothing new. Covers both
      a cursor at the head and a cursor below a head that only reflects a persisted
      high-water (a stream recreated but not yet re-appended, #34).
    * ``rewound`` — cursor sorts past the head (log truncated/rebuilt); re-read from
      the start. The consumer should reset any derived state before applying.
    * ``replaced`` — the stream is not the one the cursor was saved against: it was
      deleted and recreated, or expired and recreated, since. Nothing returned; its
      offsets may sort past the cursor and so look like an ordinary advance, which
      is exactly why the stream's own ``get_generation`` stamp is compared (#350).
    * ``absent`` — the stream does not exist; nothing returned.

    Each compares equal to its plain text, so ``status == "rewound"`` works.
    """

    FRESH = "fresh"
    ADVANCED = "advanced"
    CAUGHT_UP = "caught_up"
    REWOUND = "rewound"
    REPLACED = "replaced"
    ABSENT = "absent"


# CursorStore lives in rakaia.protocols alongside the other store-facing seams.


@dataclass(frozen=True)
class Poll:
    """The result of polling a stream from a cursor."""

    messages: list[StreamMessage]
    """The messages to apply, oldest-first (empty when caught up or absent)."""

    cursor: Offset | None
    """The new cursor to persist — the last consumed offset. Unchanged when
    caught up; ``None`` when the stream is absent."""

    status: PollStatus

    generation: str | None = None
    """The stream's stamp as read by this poll, ``None`` if absent or the store
    keeps none. Save it with the cursor so a later poll can tell the stream was
    deleted and recreated."""

    @property
    def rewound(self) -> bool:
        """The log was rebuilt beneath the cursor; reset before applying."""
        return self.status == PollStatus.REWOUND

    @property
    def caught_up(self) -> bool:
        """No new messages since the cursor."""
        return self.status == PollStatus.CAUGHT_UP


def poll(
    store: CursorStore,
    path: str,
    cursor: Offset | None,
    *,
    generation: str | None = None,
) -> Poll:
    """Read `path` forward from `cursor`, detecting a rewound log.

    Args:
        store: a `ReadableStore` that also exposes ``get_current_offset``.
        path: the stream to poll.
        cursor: the last offset this consumer applied, or ``None`` on first poll.
        generation: the stream's stamp as saved with the cursor, or ``None`` if
            none was saved (a cursor from before stamps existed, which adopts
            whatever stamp the stream has now). A store with no
            ``get_generation`` is never reported ``replaced``.

    Returns:
        A `Poll`. Persist ``.cursor`` only after the messages are applied, so a
        crash mid-apply re-delivers rather than skips (at-least-once). A
        ``rewound`` result re-reads from the start, but the cursor it carries is
        behind the saved one: rebuild the derived state, and to start over delete
        the saved cursor first, because a database commit of a lower offset raises
        `CursorMovedBackwards`.
    """
    found = store.get_current_offset(path)
    if found is None:
        return Poll(messages=[], cursor=None, status=PollStatus.ABSENT)
    head = Offset(found)

    current = generation_of(store, path)
    if generation is not None and current is not None and current != generation:
        return Poll(
            messages=[], cursor=cursor, status=PollStatus.REPLACED, generation=current
        )

    if cursor is None:
        messages, _ = store.read(path)
        return Poll(
            messages=messages,
            cursor=_tail(messages, head),
            status=PollStatus.FRESH,
            generation=current,
        )

    if _after(cursor, head):
        # The cursor points beyond the current head: the log was truncated or
        # rebuilt shorter. Re-read from the start and signal the reset.
        messages, _ = store.read(path)
        return Poll(
            messages=messages,
            cursor=_tail(messages, head),
            status=PollStatus.REWOUND,
            generation=current,
        )

    if cursor == head:
        return Poll(
            messages=[], cursor=cursor, status=PollStatus.CAUGHT_UP, generation=current
        )

    messages, _ = store.read(path, cursor)
    if not messages:
        # The head sorts after the cursor, yet nothing lives above it: the head
        # reflects a persisted high-water for a stream recreated but not yet
        # re-appended (globally-monotonic offsets, #34). There is no delta to
        # apply, so this is `caught_up` — not an `advanced` with an empty delta,
        # which would falsely signal new content to a status-branching consumer.
        return Poll(
            messages=[], cursor=cursor, status=PollStatus.CAUGHT_UP, generation=current
        )
    return Poll(
        messages=messages,
        cursor=_tail(messages, cursor),
        status=PollStatus.ADVANCED,
        generation=current,
    )


def generation_of(store: object, path: str) -> str | None:
    """The stream's creation stamp, or ``None`` if the store keeps none.

    The stamp changes when a stream is deleted and recreated, and is how a
    consumer tells "the same stream, further on" from "a different stream that
    happens to have later offsets". Optional on a store, so one written before
    stamps existed keeps working — it just cannot report ``replaced``.
    """
    return store.get_generation(path) if isinstance(store, ReportsGeneration) else None


def _tail(messages: list[StreamMessage], fallback: Offset) -> Offset:
    """The last message's offset, or `fallback` when there are no messages."""
    return messages[-1].offset if messages else fallback


def _after(a: str, b: str) -> bool:
    """True if offset `a` sorts strictly after `b` (chronologically later).

    Delegates to `offsets.after`, which raises `ForeignOffset` rather than
    guessing when the two tokens are recognisably from different stores. This used
    to hold its own parse-and-compare, with a lexicographic fallback for the case
    it could not line up — and for that one pair the fallback answered *wrongly*
    rather than uncertainly: a padded compound offset sorts *above* a padded plain
    one, decided by the ``'_'`` at its seventeenth character. See `rakaia.offsets`
    for why there is nothing correct to return there, and why byte order is still
    the right answer for a store this library does not recognise.
    """
    return offsets_after(a, b)


class OnErrorPolicy(StrEnum):
    """What the consume loop does with an event whose apply raised.

    * ``skip`` — record the outcome, advance past it, keep going. What a continuous
      consumer wants: one poisoned event must not stop a live stream, and the record
      is how it is found again.
    * ``halt`` — record the outcome and stop, leaving the cursor *below* the event
      that failed. What a rebuild wants: a rebuild's whole claim is that the
      projection it produced is derived from every event, and one silently skipped
      event makes that claim false while the run still reports success.

    There is no default, for the same reason `on_drift` has none: the two modes have
    opposite invariants, and a shared default is right for one of them and quietly
    wrong for the other (ADR 0007, Decision 5).

    The plain text is accepted wherever this is, and anything else is refused.
    """

    SKIP = "skip"
    HALT = "halt"


@dataclass(frozen=True)
class Consumed:
    """What one pass of the consume loop did."""

    status: PollStatus
    """The poll's own verdict — ``rewound`` still means reset derived state."""

    applied: int
    """How many messages were handed to `apply` and did not raise."""

    outcomes: tuple[Outcome, ...]
    """Every outcome recorded this pass, in the order recorded: the ones `apply`
    returned as well as the ones the loop wrote for an exception."""

    cursor: Offset | None
    """The cursor as it stands now — what was last committed, not what was
    polled. Below the poll's cursor when the pass halted."""

    halted: bool
    """The pass stopped before the end of what it read: ``on_error="halt"`` hit a
    failure, or `transient` is set. Messages from there on were not applied and
    are still pending."""

    transient: bool = False
    """The apply raised a "try again later" error (a dropped connection, a
    deadlock). Nothing was recorded for it and the cursor is still below it, so
    run the consumer again; ``halted`` is set too."""

    @property
    def needs_rebuild(self) -> bool:
        """The stream is not what this consumer was reading: it went backwards
        (``rewound``) or was deleted and recreated (``replaced``). Nothing was
        applied and the cursor did not move; the consumer's derived state no
        longer matches the log and has to be rebuilt by the operator."""
        return self.status in (PollStatus.REWOUND, PollStatus.REPLACED)


def consume(
    store: CursorStore,
    path: str,
    apply: Callable[[StreamMessage], Iterable[Outcome] | None],
    *,
    consumer: str,
    on_error: OnErrorPolicy | Literal["skip", "halt"],
    cursor: Offset | None = None,
    commit: Callable[[Offset], None] | None = None,
    outcomes: OutcomeStore | None = None,
    subject_of: Callable[[StreamMessage], str] | None = None,
    sequence_of: Callable[[StreamMessage], str] | None = None,
    generation: str | None = None,
    commit_generation: Callable[[str], None] | None = None,
    transient: tuple[type[BaseException], ...] | None = None,
) -> Consumed:
    """Poll `path`, apply each message, record any outcome, then commit.

    The loop rakaia documented and never had. Every consumer was writing
    ``poll`` / apply / ``commit_cursor`` by hand, which is why there was nowhere
    to record that an apply had failed — and why an event that never applied was
    indistinguishable from one that did (ADR 0007).

    Three properties are the point of it, and each is a defect somewhere else:

    **An outcome is written outside the executor's transaction.** `apply` is
    called, and only once it has returned or raised does the loop record
    anything. A `DjangoExecutor` wraps its batch in ``transaction.atomic``, so a
    record written *inside* rolls back with the batch whose failure it exists to
    record — the alternative this ADR rejected.

    **Do not call `consume` from inside a transaction of your own.** The same
    rollback swallows the outcome again, one frame further out, and this module
    cannot see it: `rakaia` is stdlib-only and knows nothing about a Django
    atomic block. Measured on a database-backed outcome store, a caller-held
    transaction that rolls back leaves **0 of 1** recorded outcomes behind. It is
    a constraint on you, not a guard here.

    **The cursor is committed last, one message at a time.** A cursor committed
    before the side effect lands is at-most-once with silent loss, and under
    Decision 3 it is worse than lost: success writes no record, so an unapplied
    event below the cursor reads as an event that worked. Committing per message
    is what makes ``halt`` mean anything — the cursor stays below the event
    that failed, so the event is still pending and is delivered again. Redelivery
    is expected either way; **apply must be idempotent**.

    **`on_error` is explicit.** See `OnErrorPolicy`: ``"skip"`` for a continuous
    consumer, ``"halt"`` for a rebuild, never inferred from anything.

    Args:
        store: a `ReadableStore` that also exposes ``get_current_offset``.
        path: the stream to consume.
        apply: called once per message. Return an iterable of `Outcome` to record
            facts the apply itself decided — a reducer computing a value from a
            population with a hole in it is the case this exists for — or
            ``None`` when there is nothing to say. Returning outcomes is not a
            failure: the message still counts as applied and the cursor still
            advances.
        consumer: names who this cursor and these outcomes belong to.
        on_error: ``"skip"`` or ``"halt"``. No default, deliberately.
        cursor: the last committed offset, or ``None`` on first poll.
        commit: called with each offset once its message is applied and any
            outcome is recorded. Omit it to run the loop without persisting the
            cursor — the returned ``cursor`` still says where it got to.
        outcomes: where to keep outcomes. Omit it and nothing is recorded, which
            is the pre-ADR behaviour and is offered only so a caller can adopt
            the loop before it has a store.
        subject_of: what an outcome for a message is *about*. Defaults to the
            message's offset, which is honest here because every event this loop
            sees is already in the log; a refused event that never reached the
            log is not this loop's to record.
        sequence_of: what a message is ordered *within*. Defaults to the subject.
        generation: the stream stamp saved with `cursor`, or ``None``. If the
            stream's stamp differs the pass stops with status ``replaced``.
        commit_generation: called with the stream's stamp the first time this
            consumer sees it (a first run, or a cursor from before stamps), and
            after the first committed offset when there was no cursor yet.
        transient: exception types that mean "try again later". Defaults to
            none: core names no database library, so pass your driver's
            (`django_consumer` passes Django's). An apply that raises one stops the
            pass with ``Consumed.transient`` set, records nothing and leaves the
            cursor where it was, under either `on_error`.

    **A stream that went backwards or was replaced applies nothing.** The status
    is ``rewound`` or ``replaced`` (`Consumed.needs_rebuild`), the cursor does
    not move, and no automatic reset happens: derived rows built from events no
    longer in the log are never removed by re-reading, so the operator rebuilds.

    Returns:
        A `Consumed` describing the pass.
    """
    # Before anything is read: a misspelt policy would otherwise act as "skip".
    on_error = OnErrorPolicy(on_error)
    result = poll(store, path, cursor, generation=generation)
    if result.status in (PollStatus.REWOUND, PollStatus.REPLACED):
        # Said out loud as well as returned: nothing in the library runs the
        # consumer, so a caller that ignores the status would stall in silence.
        _log.error(
            "Consumer %r stopped on %r: the stream was %s, so its derived data "
            "no longer matches the log. Nothing was applied; rebuild it.",
            consumer,
            path,
            "rewound"
            if result.status == PollStatus.REWOUND
            else "deleted and recreated",
        )
        return Consumed(
            status=result.status,
            applied=0,
            outcomes=(),
            cursor=cursor,
            halted=False,
        )
    transient_types = transient or ()
    current_generation = (
        generation_of(store, path) if result.status != PollStatus.ABSENT else None
    )
    stamp_pending = (
        commit_generation is not None
        and current_generation is not None
        and current_generation != generation
    )

    def _stamp() -> None:
        # Saved beside the cursor, after it where there was none to save it on.
        nonlocal stamp_pending
        if stamp_pending and commit_generation and current_generation:
            commit_generation(current_generation)
            stamp_pending = False

    if cursor is not None:
        # A cursor saved before stamps existed adopts the stream's own.
        _stamp()
    subject_of = subject_of or (lambda message: message.offset)
    sequence_of = sequence_of or subject_of

    committed = cursor
    recorded: list[Outcome] = []
    applied = 0

    def _record(outcome: Outcome) -> None:
        # Outside the executor's transaction by construction: `apply` has already
        # returned or raised by the time anything gets here.
        recorded.append(outcome)
        if outcomes is not None:
            outcomes.record(outcome)

    for message in result.messages:
        try:
            emitted = apply(message)
        except Exception as exc:
            if transient_types and isinstance(exc, transient_types):
                # Not a bad event: the database blinked. Writing a failure for
                # it would skip it for good under "skip", so write nothing and
                # leave the cursor below it for the next run.
                _log.warning(
                    "Consumer %r paused on %r at a temporary error (%s); "
                    "it will retry on the next run.",
                    consumer,
                    path,
                    type(exc).__name__,
                )
                return Consumed(
                    status=result.status,
                    applied=applied,
                    outcomes=tuple(recorded),
                    cursor=committed,
                    halted=True,
                    transient=True,
                )
            code = exc.code if isinstance(exc, RakaiaError) else UNHANDLED
            _record(
                Outcome(
                    consumer=consumer,
                    stream_path=path,
                    subject=subject_of(message),
                    offset=message.offset,
                    sequence_key=sequence_of(message),
                    # It is in the log and it was not applied, so a replay
                    # recovers it — the first row of ADR 0007's recovery table.
                    stage=Stage.PROJECT,
                    status=OutcomeStatus.FAILED,
                    reasons=(code,),
                    # Only for what rakaia cannot name. A class name is not a
                    # promised code — it moves when the class is renamed — so
                    # anything outside `REASON_CODES` is counted as one code
                    # with the type recorded beside it, message and all field
                    # values left out.
                    params=(
                        {EXCEPTION_TYPE_KEY: type(exc).__name__}
                        if code == UNHANDLED
                        else {}
                    ),
                )
            )
            if on_error is OnErrorPolicy.HALT:
                # The cursor stays where it was, *below* this message, so the
                # message is still pending. Committing here would convert
                # "unapplied" into "succeeded" the moment the outcome was read.
                return Consumed(
                    status=result.status,
                    applied=applied,
                    outcomes=tuple(recorded),
                    cursor=committed,
                    halted=True,
                )
            # "skip" advances past it. The record is what makes that safe to do.
            _commit(commit, message.offset)
            committed = message.offset
            _stamp()
            continue

        applied += 1
        for outcome in emitted or ():
            _record(outcome)
        _commit(commit, message.offset)
        committed = message.offset
        _stamp()

    # `caught_up` and `absent` applied nothing, so they committed nothing and
    # `committed` is still the cursor they were handed. That is deliberate for
    # `absent` in particular, where `poll` reports a cursor of `None`: a stream
    # that is not there is no reason to forget how far this consumer once got.
    return Consumed(
        status=result.status,
        applied=applied,
        outcomes=tuple(recorded),
        cursor=committed,
        halted=False,
    )


def _commit(commit: Callable[[Offset], None] | None, offset: Offset) -> None:
    """Persist a cursor, if the caller gave somewhere to persist it."""
    if commit is not None:
        commit(offset)
