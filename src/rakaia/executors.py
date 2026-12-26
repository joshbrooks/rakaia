"""
Reusable Executor implementations.

The `Executor` protocol (see effects.py) is applied by `replay()` to every batch
of effects it produces. Three implementations live here, none of which needs a
database:

* `CollectingExecutor` records effects instead of applying them — the building
  block for a dry run and for migration verification: run `replay()` with one
  and inspect `.effects` to see exactly what a real executor would write, with
  zero side effects.
* `RecordingExecutor` wraps another executor, applies through it and keeps what
  it passed on — the answer to "what did this replay actually write?", which
  `ReplayResult` reports only as a count. It is what a rebuild gate needs when it
  must both write (so a later stage can read an earlier one) and diff.
* `InMemoryProjections` actually applies them, to dict-backed "tables", and reads
  them back through the same object — an `Executor` and a `ProjectionReader` in
  one. It is what lets a test, a demo or an example exercise the full
  effect/projection surface (`Ref`/`RefResolver`, `reconcile_*`, staged replay
  where stage 1 reads what stage 0 committed) without Django, and it is held to
  the same shared conformance contracts as `DjangoExecutor` and
  `DjangoProjectionReader` so "prove it in memory, ship it on Django" means
  something.
"""

from __future__ import annotations

from collections.abc import Iterable
from types import SimpleNamespace
from typing import Any

from .applying import RowAccessor, UpsertOutcome, apply_effects
from .effects import (
    ApplyReport,
    Delete,
    Effect,
    Exclude,
    Executor,
    Retire,
    SpareKeys,
    Update,
    Upsert,
)
from .errors import RakaiaError


class MultipleRowsMatched(RakaiaError):
    """An upsert's lookup matched more than one row.

    What `InMemoryProjections` raises where Django's ``update_or_create`` raises
    the model's own ``MultipleObjectsReturned``. A lookup that names a natural
    key matches one row; one that matches two is a bug in the handler, and
    quietly updating the first would hide it.

    A `RakaiaError`, like its siblings, so catching that around a replay sees it.
    """

    code = "multiple_rows_matched"


class CollectingExecutor:
    """An Executor that records effects instead of applying them.

    It writes nothing, but it runs the checks a real write runs, through the
    same loop (`rakaia.applying.apply_effects`): a batch whose effects write the
    same column of one row raises `EffectCollisionError`, a `Ref` with no
    producer raises `UnresolvedRefError`, and a retire with an empty patch
    raises `ValueError`. A batch that raises is not recorded. `.effects` keeps
    the effects as emitted, `Ref`s unresolved.

    The report carries what a write onto empty tables would report: every upsert
    counts as created, and every retire that asked for a `Transition` counts as
    flipping one row, however many rows it matches. A dry run cannot see the rows,
    so that count can be above or below the real run's, and a flip's identity holds the retire's own exact-match values for the
    transition's key fields (``None`` where the lookup does not pin one).

    Example — verify that replaying a stream reproduces existing state without
    touching the database::

        ex = CollectingExecutor()
        replay(store, "submissions", ex)
        for effect in ex.effects:
            ...  # diff against the current rows
    """

    def __init__(self) -> None:
        self.effects: list[Effect] = []

    def apply(self, effects: Iterable[Effect]) -> ApplyReport:
        batch = list(effects)
        report = apply_effects(
            batch,
            upsert=_pretend_upsert,
            update_run=_write_nothing,
            delete=_write_nothing,
            retire=_pretend_retire,
        )
        self.effects.extend(batch)
        return report


def _write_nothing(_effects: Any) -> None:
    """The update and delete writes of a dry run."""


def _pretend_upsert(eff: Upsert) -> tuple[UpsertOutcome, RowAccessor]:
    """An upsert onto an empty table: the row is created, and a `Ref` to it
    reads back what the upsert itself wrote (``None`` for anything else)."""
    written = {**eff.lookup, **(eff.defaults or {})}
    return UpsertOutcome.CREATED, lambda field: written.get(field)


def _pretend_retire(eff: Retire) -> list[dict[str, Any]]:
    if not eff.patch:
        raise ValueError("retire effect requires a non-empty patch")
    if eff.transition is None:
        return []
    return [{c: eff.lookup.get(c) for c in eff.transition.key_fields}]


class RecordingExecutor:
    """Applies through another `Executor` **and** keeps what it passed on.

    `ReplayResult.effects_applied` is a count, so "what did this replay actually
    write?" has no answer once the run is over. Wrapping the real executor is the
    answer: the effects go past on their way to it, and `.effects` holds them in
    the order they arrived. Both halves matter for a rebuild gate — applying is
    what lets a stage > 0 handler read what stage 0 wrote, and the recording is
    what the diff compares against the live rows, which a `CollectingExecutor`
    cannot supply because it never writes::

        rec = RecordingExecutor(DjangoExecutor(using="rebuild"))
        replay(store, "submissions", rec)
        rec.effects  # every effect handed to the inner executor, in order

    Transparent, deliberately: the wrapped executor's report is returned
    unchanged, and an exception it raises propagates. The batch is materialised
    before either sees it, so a one-shot iterable is not consumed by the
    recording and then applied nowhere.
    """

    def __init__(self, inner: Executor) -> None:
        self.inner = inner
        self.effects: list[Effect] = []

    def apply(self, effects: Iterable[Effect]) -> ApplyReport | None:
        batch = list(effects)
        self.effects.extend(batch)
        return self.inner.apply(batch)


def _in_database_order(
    identities: list[dict[str, Any]], cols: list[str]
) -> list[dict[str, Any]]:
    """Sort identities as ``ORDER BY cols`` does: by value, so 2 comes before 10.

    NULLs go last. That is this executor's own rule, chosen so the order is the
    same everywhere; databases differ (SQLite puts them first). A column mixing
    types, which a real column cannot, falls back to comparing text.
    """

    def by_value(identity: dict[str, Any]) -> tuple[Any, ...]:
        return tuple((identity[c] is None, identity[c]) for c in cols)

    try:
        return sorted(identities, key=by_value)
    except TypeError:
        return sorted(
            identities, key=lambda i: tuple((i[c] is None, str(i[c])) for c in cols)
        )


class InMemoryProjections:
    """An in-memory `Executor` **and** `ProjectionReader` over dict-backed tables.

    It applies through the same loop as `django_rakaia.effect_executor.DjangoExecutor`
    (`rakaia.applying.apply_effects`), so the three ordered passes, `Ref`
    resolution, `check_disjoint_defaults` and the report are the same code, and
    only the four writes differ.
    `rakaia/testing/executor_contract.py` and
    `rakaia/testing/projection_reader_contract.py` hold it and the Django pair to the same
    behaviour::

        proj = InMemoryProjections()
        replay(store, "submissions", proj, reader=proj)
        proj.get("app.Balance", suku="A").total

    Deliberately not an ORM. It matches the lookup operators the effect
    primitives actually emit — exact match, ``__in`` and ``__isnull`` — and
    nothing else; no relations, no constraints, no transaction. Rows are plain
    dicts (read `rows()` to assert on them); the reader hands them out as
    `SimpleNamespace` so a handler reads ``row.suku`` exactly as it would an ORM
    instance.

    Every row is minted with a synthetic integer ``pk``, so ``Ref("x")`` — whose
    default field is the primary key, the FK case — resolves here as it does on
    Django, rather than being the one thing an in-memory run cannot rehearse.
    """

    def __init__(self) -> None:
        # model_label -> {pk: row_dict}. Every row carries a synthetic "pk".
        self.tables: dict[str, dict[int, dict[str, Any]]] = {}
        self._next_pk = 1

    # -- row helpers --------------------------------------------------------

    def rows(self, model_label: str) -> list[dict[str, Any]]:
        """Every live row of a model, pk order — for asserting/printing state."""
        table = self.tables.get(model_label, {})
        return [table[pk] for pk in sorted(table)]

    def _table(self, model_label: str) -> dict[int, dict[str, Any]]:
        return self.tables.setdefault(model_label, {})

    @staticmethod
    def _matches(row: dict[str, Any], lookup: dict[str, Any]) -> bool:
        """Django-style filter matching, for the operators effects emit."""
        for key, expected in lookup.items():
            if key.endswith("__in"):
                if row.get(key[:-4]) not in expected:
                    return False
            elif key.endswith("__isnull"):
                if (row.get(key[:-8]) is None) is not expected:
                    return False
            elif row.get(key) != expected:
                return False
        return True

    def _find(self, model_label: str, lookup: dict[str, Any]) -> list[dict[str, Any]]:
        """Matching rows in pk order — the stable order `get()` reads "first" from."""
        return [r for r in self.rows(model_label) if self._matches(r, lookup)]

    @staticmethod
    def _spared(row: dict[str, Any], spare_keys: list[dict[str, Any]]) -> bool:
        return any(all(row.get(k) == v for k, v in key.items()) for key in spare_keys)

    # -- the Executor protocol ---------------------------------------------

    def apply(self, effects: Iterable[Effect]) -> ApplyReport:
        # The order, the refs and the report are `apply_effects`'s, shared with
        # the Django executor; this supplies the four writes over dicts.
        return apply_effects(
            effects,
            upsert=self._upsert,
            update_run=self._update_run,
            delete=self._delete,
            retire=self._retire,
        )

    def _upsert(self, eff: Upsert) -> tuple[UpsertOutcome, RowAccessor]:
        """Apply one upsert; return `CREATED` or `WRITTEN`, and the row.

        Never `SKIPPED` — that outcome belongs to `skip_unchanged`, which this
        executor does not implement (it holds no columns to compare against).
        """
        label = eff.model_label
        lookup = eff.lookup
        existing = self._find(label, lookup)
        if len(existing) > 1:
            raise MultipleRowsMatched(
                f"{label} upsert lookup {lookup} matched {len(existing)} rows"
            )
        if existing:
            row = existing[0]
            row.update(eff.defaults or {})
            outcome = UpsertOutcome.WRITTEN
        else:
            # Mirror update_or_create's create path: the lookup's concrete field
            # assignments plus defaults, dropping any operator lookup.
            row = {"pk": self._next_pk}
            row.update({k: v for k, v in lookup.items() if "__" not in k})
            row.update(eff.defaults or {})
            self._table(label)[self._next_pk] = row
            self._next_pk += 1
            outcome = UpsertOutcome.CREATED
        # What a sibling's Ref reads: this row's pk, or any other column.
        return (
            outcome,
            lambda field: row["pk"] if field in ("pk", "id") else row.get(field),
        )

    def _update_run(self, effects: list[Update]) -> None:
        for eff in effects:
            self._update(eff)

    def _update(self, eff: Update) -> None:
        """Update-if-exists: never mints a row (the multi-owner primitive)."""
        if not eff.defaults:
            return
        for row in self._find(eff.model_label, eff.lookup):
            row.update(eff.defaults)

    def _delete(self, eff: Delete) -> None:
        label = eff.model_label
        doomed = self._find(label, eff.lookup)
        if isinstance(eff.spare, Exclude) and eff.spare.lookup:
            doomed = [r for r in doomed if not self._matches(r, eff.spare.lookup)]
        elif isinstance(eff.spare, SpareKeys):
            doomed = [r for r in doomed if not self._spared(r, eff.spare.keys)]
        table = self._table(label)
        for row in doomed:
            del table[row["pk"]]

    def _retire(self, eff: Retire) -> list[dict[str, Any]]:
        if not eff.patch:
            raise ValueError("retire effect requires a non-empty patch")
        targets = self._find(eff.model_label, eff.lookup)
        if eff.spare is not None:
            targets = [r for r in targets if not self._spared(r, eff.spare.keys)]
        # The retire is open-guarded, so the rows it matches are exactly the ones
        # that flip. Capture their identities before the patch, and only when the
        # effect asked to notify.
        flipped: list[dict[str, Any]] = []
        if eff.transition is not None:
            cols = list(eff.transition.key_fields)
            flipped = _in_database_order(
                [{c: r.get(c) for c in cols} for r in targets], cols
            )
        for row in targets:
            row.update(eff.patch)
        return flipped

    # -- the ProjectionReader protocol --------------------------------------

    def get(self, model_label: str, /, **lookup: Any) -> Any | None:
        """The first row matching `lookup` in pk order, or None (never raises on absence).

        When several match the first is returned; an upsert raises instead.
        """
        found = self._find(model_label, lookup)
        return SimpleNamespace(**found[0]) if found else None

    def filter(self, model_label: str, /, **lookup: Any) -> list[Any]:
        """The rows matching `lookup`."""
        return [SimpleNamespace(**r) for r in self._find(model_label, lookup)]

    def query(self, model_label: str, /) -> list[Any]:
        """Every row of the model."""
        return [SimpleNamespace(**r) for r in self.rows(model_label)]
