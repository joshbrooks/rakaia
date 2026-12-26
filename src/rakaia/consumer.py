"""A consumer you hold, rather than five arguments you repeat.

`consume` is the loop; this is the thing that runs it. It holds the store, the
stream path, the consumer's name, somewhere to keep the cursor and somewhere to
keep the outcomes, and hands them to the loop on every pass. The wiring in
`docs/subscriber-cursors.md` repeats the name and the path three times each, and
a name that is right in two of the three places is a consumer whose outcomes are
filed under one identity and whose cursor is kept under another.

**The outcome store is a required argument, and that is the point of this
module.** `consume(outcomes=None)` runs, applies, advances the cursor and records
nothing — which under ADR 0007 Decision 3 does not read as "nothing was
recorded", it reads as "every event succeeded". A consumer wired that way looks
correct in review, passes its own tests and reports a clean stream it never
checked. There is no equivalent shape here: a `Consumer` without somewhere to put
an outcome cannot be constructed.

`on_error` keeps having no default (Decision 5). The two modes have opposite
invariants — a live consumer skips a poisoned event, a rebuild must not — and a
module that guessed for the caller would be right for one of them and quietly
wrong for the other, which is the same failure as recording nothing.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Literal, Protocol, runtime_checkable

from .outcomes import Outcome
from .protocols import CursorStore, OutcomeStore
from .subscription import Consumed, OnErrorPolicy, consume
from .types import Offset, StreamMessage


@runtime_checkable
class ConsumerCursorStore(Protocol):
    """Somewhere to keep a consumer's cursor between runs.

    The seam `consume`'s ``cursor`` and ``commit`` arguments describe together:
    one loads, the other stores, and both are keyed by the same
    ``(consumer, stream_path)`` pair. Passing them as two unrelated callables is
    what let a consumer read one key and write another.

    A database-backed implementation should expose the alias it writes on as a
    public ``using`` attribute. `django_rakaia.consumer` reads it to know which
    connection must not already be inside the caller's transaction, and a store
    that spells it some other way is silently left unguarded.

    A store that is also `KeepsGeneration` keeps the stream's stamp beside the
    cursor, which is what lets a consumer notice that its stream was deleted and
    recreated (#350). Without it a consumer cannot.
    """

    def load(self, consumer: str, stream_path: str) -> str | None:
        """The last committed offset for this consumer and stream, or ``None``."""
        ...

    def commit(self, consumer: str, stream_path: str, offset: Offset) -> None:
        """Persist `offset` as the cursor. Called only after the message it
        belongs to has been applied and any outcome recorded."""
        ...


@runtime_checkable
class KeepsGeneration(Protocol):
    """An optional extra for a `ConsumerCursorStore`: the stream's stamp, kept
    beside the cursor and keyed the same way.

    Optional so that a cursor store written before stamps existed keeps working.
    `Consumer.run` checks for it and passes the stamp to `consume` when it is there.
    """

    def load_generation(self, consumer: str, stream_path: str) -> str | None:
        """The stamp saved with this consumer's cursor, or ``None``."""
        ...

    def commit_generation(
        self, consumer: str, stream_path: str, generation: str
    ) -> None:
        """Save `generation` as the stamp beside this consumer's cursor."""
        ...


class InMemoryConsumerCursorStore:
    """Cursors in a dict: the reference `ConsumerCursorStore`, for tests and demos.

    The counterpart of `InMemoryOutcomeStore`, and just as unsuited to anything
    that has to survive a restart — `django_rakaia.consumer` supplies the durable
    pair.
    """

    def __init__(self) -> None:
        self._offsets: dict[tuple[str, str], Offset] = {}
        self._generations: dict[tuple[str, str], str] = {}

    def load(self, consumer: str, stream_path: str) -> Offset | None:
        return self._offsets.get((consumer, stream_path))

    def commit(self, consumer: str, stream_path: str, offset: Offset) -> None:
        self._offsets[(consumer, stream_path)] = offset

    def load_generation(self, consumer: str, stream_path: str) -> str | None:
        return self._generations.get((consumer, stream_path))

    def commit_generation(
        self, consumer: str, stream_path: str, generation: str
    ) -> None:
        self._generations[(consumer, stream_path)] = generation


@dataclass(frozen=True)
class Consumer:
    """One consumer of one stream, with everywhere it keeps things attached.

    Frozen, because every field is part of the identity the outcomes and the
    cursor are filed under: a consumer that could be repointed at another stream
    mid-run would commit one stream's cursor under another stream's key.
    """

    store: CursorStore
    """Where the events are. Any `ReadableStore` that also reports its head."""

    path: str
    """The stream this consumer reads."""

    name: str
    """Who the cursor and the outcomes belong to. Said once, here."""

    cursors: ConsumerCursorStore
    """Where the cursor is kept between runs."""

    outcomes: OutcomeStore
    """Where outcomes are kept. Required — see the module docstring."""

    subject_of: Callable[[StreamMessage], str] | None = None
    """What an outcome for a message is *about*. Defaults to its offset."""

    sequence_of: Callable[[StreamMessage], str] | None = None
    """What a message is ordered *within*. Defaults to the subject."""

    transient: tuple[type[BaseException], ...] | None = None
    """Exception types that mean "try again later", as `consume` takes them.
    ``None`` treats none as transient; `django_consumer` passes Django's
    ``OperationalError`` and ``InterfaceError``."""

    def run(
        self,
        apply: Callable[[StreamMessage], Iterable[Outcome] | None],
        *,
        on_error: OnErrorPolicy | Literal["skip", "halt"],
    ) -> Consumed:
        """Load the cursor, run one pass of `consume`, and report what it did.

        One pass, not a loop until caught up: how often to run is the caller's
        scheduling decision, and a method that blocked until the stream was
        exhausted would take it away from them.

        Args:
            apply: called once per message, as `consume` describes. Must be
                idempotent — a run that halts, or one that crashes between
                applying and committing, delivers the same message again.
            on_error: ``"skip"`` or ``"halt"``. No default, deliberately.
        """
        cursors = self.cursors
        saved = cursors.load(self.name, self.path)
        keeps = cursors if isinstance(cursors, KeepsGeneration) else None
        return consume(
            self.store,
            self.path,
            apply,
            consumer=self.name,
            on_error=on_error,
            cursor=None if saved is None else Offset(saved),
            commit=lambda offset: self.cursors.commit(self.name, self.path, offset),
            outcomes=self.outcomes,
            subject_of=self.subject_of,
            sequence_of=self.sequence_of,
            generation=(
                None if keeps is None else keeps.load_generation(self.name, self.path)
            ),
            commit_generation=(
                None
                if keeps is None
                else lambda generation: keeps.commit_generation(
                    self.name, self.path, generation
                )
            ),
            transient=self.transient,
        )
