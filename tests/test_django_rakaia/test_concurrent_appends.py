"""Two connections racing to append to one stream.

Everything else in this suite tests the durable store from a single
connection, which cannot observe the property offset allocation actually
promises: that two writers hitting the same stream at the same moment get
*different* offsets. That promise rests on the ``select_for_update()`` in
``Stream.lock_watermark`` — and on SQLite that call compiles to nothing
at all, because Django emits ``FOR UPDATE`` only when
``connection.features.has_select_for_update`` is true and the SQLite backend
leaves it false.

So these tests are skipped on SQLite. Not because they are slow or awkward
there, but because SQLite genuinely cannot answer the question: it has no row
locks, and it serialises writers with a whole-database write lock that hides
the defect behind a lock-timeout error instead of surfacing it as a duplicate
offset. Run them with ``RAKAIA_TEST_DB=postgres`` (the ``test-postgres`` CI
job) to get a real answer.

They also require ``django_db(transaction=True)``. Under a plain ``django_db``
test pytest-django wraps the whole test in one transaction on one connection
and rolls it back, so a second connection could never see the rows the first
one wrote, and the race would not exist to begin with.
"""

from __future__ import annotations

import threading
import time
from typing import Any

import pytest
from django.db import connection, connections, transaction

from django_rakaia.django_store import DjangoStreamStore
from django_rakaia.models import Stream, StreamEntry

requires_row_locks = pytest.mark.skipif(
    not connection.features.has_select_for_update,
    reason=(
        "backend has no row locks (has_select_for_update is False), so "
        "select_for_update() compiles to a plain SELECT and the race cannot "
        "be observed -- run with RAKAIA_TEST_DB=postgres"
    ),
)

PATH = "race"


def _run(*targets: Any) -> None:
    """Run each callable on its own thread and re-raise the first failure.

    Each thread gets its own database connection, which is the whole point;
    each also has to close it, or the test database cannot be torn down.
    """
    errors: list[BaseException] = []

    def wrap(fn: Any) -> Any:
        def inner() -> None:
            try:
                fn()
            except BaseException as exc:
                errors.append(exc)
            finally:
                connections.close_all()

        return inner

    threads = [threading.Thread(target=wrap(t)) for t in targets]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    for t in threads:
        assert not t.is_alive(), "a racing thread deadlocked"
    if errors:
        raise errors[0]


@requires_row_locks
@pytest.mark.django_db(transaction=True)
def test_a_second_writer_blocks_on_the_offset_watermark() -> None:
    """The forced-interleave case: B must not read A's watermark mid-flight.

    Thread A allocates an offset and then *holds its transaction open* while
    thread B tries to allocate one. If the watermark row is genuinely locked,
    B blocks until A commits and then reads the advanced high-water mark. If
    it is not, B reads the pre-A value and hands out the offset A already
    took -- two events at the same offset in the same stream, which the
    unique constraint would reject at insert time in production.

    **The first append is load-bearing.** Without it this test passes even with
    the `select_for_update()` removed, and so proves nothing: on a stream that
    has never allocated, the watermark row does not exist yet, so B's
    `get_or_create` races A's *insert* instead of reading a stale value. It
    blocks on the unique key, retries, and reads the committed high-water mark
    -- serialised by the constraint rather than by the lock. Only once the row
    exists is the lock the thing standing between the two writers. Verified by
    mutation: removing the lock leaves this failing and left the original
    passing.
    """
    store = DjangoStreamStore()
    store.create(PATH)
    store.append(PATH, b'{"seed": true}')

    got: dict[str, int] = {}
    a_allocated = threading.Event()
    b_started = threading.Event()

    def writer_a() -> None:
        with transaction.atomic():
            stream = Stream.objects.get(stream_id=PATH)
            got["a"] = stream.get_next_offset_block(1)
            a_allocated.set()
            # Stay inside the transaction until B has had a fair chance to
            # reach the lock. The sleep is what makes the interleave real
            # rather than accidental.
            assert b_started.wait(timeout=10)
            time.sleep(0.5)

    def writer_b() -> None:
        assert a_allocated.wait(timeout=10)
        b_started.set()
        with transaction.atomic():
            stream = Stream.objects.get(stream_id=PATH)
            got["b"] = stream.get_next_offset_block(1)

    _run(writer_a, writer_b)

    # Offset 1 belongs to the seed append, so the two racers must get 2 and 3.
    assert sorted(got.values()) == [2, 3], (
        f"two connections were handed overlapping offsets: {got}. "
        "The watermark row lock did not hold."
    )


@requires_row_locks
@pytest.mark.django_db(transaction=True)
def test_many_concurrent_appends_produce_no_duplicate_offsets() -> None:
    """The realistic case: four writers appending to one stream at once.

    No barriers, no orchestration -- just contention. Every append must land
    at its own offset, and the set of offsets must be exactly 1..N with no
    gaps, because allocation is a contiguous reservation and not a
    best-effort guess.
    """
    store = DjangoStreamStore()
    store.create(PATH)

    writers = 4
    per_writer = 15
    ready = threading.Barrier(writers)

    def writer(n: int) -> Any:
        def inner() -> None:
            # Start together, so the appends actually overlap.
            ready.wait(timeout=10)
            for i in range(per_writer):
                store.append(PATH, f'{{"w": {n}, "i": {i}}}'.encode())

        return inner

    _run(*[writer(n) for n in range(writers)])

    offsets = sorted(
        StreamEntry.objects.filter(stream__stream_id=PATH).values_list(
            "offset", flat=True
        )
    )
    total = writers * per_writer
    assert offsets == list(range(1, total + 1)), (
        f"expected offsets 1..{total} with no duplicates or gaps, got "
        f"{len(offsets)} offsets ending {offsets[-5:] if offsets else []}"
    )


@requires_row_locks
@pytest.mark.django_db(transaction=True)
def test_concurrent_batches_produce_no_duplicate_offsets() -> None:
    """The batch door under contention: four `append_many` calls at once.

    `test_many_concurrent_appends_produce_no_duplicate_offsets` races single
    appends; this races batches, so the batch path is held to the same promise:
    offsets exactly 1..N. The stream already has an event, so the high-water row
    exists and the locks, not its first insert, serialise the writers.

    Two locks stand between the writers, the stream row and the high-water, and
    either alone is enough: this goes red (a duplicate offset) only with both
    removed. That a batch's events then sit in one unbroken block follows from it
    taking its offsets in one step, which no lock mutation can split, so it is not
    asserted here.
    """
    store = DjangoStreamStore()
    store.create(PATH)
    store.append(PATH, b'{"seed": true}')

    writers = 4
    per_batch = 50
    ready = threading.Barrier(writers)

    def writer(n: int) -> Any:
        def inner() -> None:
            ready.wait(timeout=10)
            store.append_many(
                PATH,
                [(f'{{"w": {n}, "i": {i}}}'.encode(), None) for i in range(per_batch)],
            )

        return inner

    _run(*[writer(n) for n in range(writers)])

    offsets = sorted(
        StreamEntry.objects.filter(stream__stream_id=PATH).values_list(
            "offset", flat=True
        )
    )
    assert offsets == list(range(1, writers * per_batch + 2))


@requires_row_locks
@pytest.mark.django_db(transaction=True)
def test_fanning_into_the_same_streams_in_opposite_orders_does_not_deadlock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two events fanned into the same two streams, listed in opposite orders.

    Each watermark lock is held until the transaction
    ends. If `write_enveloped_event` locks in the order the caller listed the
    streams, writer A takes `left` and writer B takes `right`, and then each
    waits for the other's: Postgres aborts one of them with a deadlock error.
    Locking in one agreed order (by stream path) makes the second writer queue
    behind the first on its very first lock instead.

    The interleave is forced, not hoped for. After its first watermark lock each
    writer announces it and waits -- briefly, and without failing if the wait
    runs out -- for the other writer to announce too. When locks are taken in
    caller order both writers get there, both go on to their second stream,
    and they deadlock every time. When they are taken in path order the second
    writer is still blocked on its first lock, so the first writer's wait runs
    out, it commits, and the second follows.

    Both streams are seeded first, for the reason the first test in this file
    gives: a watermark row that does not exist yet is serialised by its unique
    key rather than by the lock.
    """
    from django_rakaia import django_store as ds

    store = DjangoStreamStore()
    for path in ("left", "right"):
        store.create(path)
        store.append(path, b'{"seed": true}')

    original = Stream.lock_watermark
    local = threading.local()
    first_taken = {"a": threading.Event(), "b": threading.Event()}

    def announcing(self: Stream) -> Any:
        watermark = original(self)
        if not getattr(local, "announced", False):
            local.announced = True
            first_taken[local.me].set()
            first_taken[local.other].wait(timeout=2)
        return watermark

    monkeypatch.setattr(Stream, "lock_watermark", announcing)

    got: dict[str, list[str]] = {}

    def writer(me: str, other: str, order: list[str]) -> Any:
        def inner() -> None:
            local.me, local.other = me, other
            with transaction.atomic():
                streams = [Stream.objects.get(stream_id=p) for p in order]
                _, entries = ds.write_enveloped_event(streams, {"w": me})
                got[me] = [e.stream.stream_id for e in entries]

        return inner

    _run(
        writer("a", "b", ["left", "right"]),
        writer("b", "a", ["right", "left"]),
    )

    # Entries come back in the order the caller listed the streams, whatever
    # order they were locked in.
    assert got == {"a": ["left", "right"], "b": ["right", "left"]}
    for path in ("left", "right"):
        offsets = sorted(
            StreamEntry.objects.filter(stream__stream_id=path).values_list(
                "offset", flat=True
            )
        )
        assert offsets == [1, 2, 3]


@requires_row_locks
@pytest.mark.django_db(transaction=True)
def test_two_model_saves_fanning_out_in_opposite_orders_do_not_deadlock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`append_to_many` locks its streams in path order, whatever order it is given.

    Two saves fan out to the same two streams, one listing them left-right and
    the other right-left. Same forced interleave as the test above: each save
    announces its first lock and waits for the other. Locked in the caller's
    order they hold one stream each and deadlock every time; locked in path
    order the second is still queued on the first stream, the first's wait runs
    out and both commit.
    """
    from django.test import override_settings

    from django_rakaia.decorators import create_stream_event

    from .models import AreaData

    store = DjangoStreamStore()
    for path in ("left", "right"):
        store.create(path)
        store.append(path, b'{"seed": true}')

    original = Stream.lock_watermark
    local = threading.local()
    first_taken = {"a": threading.Event(), "b": threading.Event()}

    def announcing(self: Stream) -> Any:
        watermark = original(self)
        if not getattr(local, "announced", False):
            local.announced = True
            first_taken[local.me].set()
            first_taken[local.other].wait(timeout=2)
        return watermark

    monkeypatch.setattr(Stream, "lock_watermark", announcing)

    def save(me: str, other: str, order: list[str]) -> Any:
        def inner() -> None:
            local.me, local.other = me, other
            create_stream_event(
                stream_paths=order,
                to_dataclass=lambda _i: AreaData(id=1, name=me),
                instance=object(),  # type: ignore[arg-type]
                action="update",
            )

        return inner

    with override_settings(RAKAIA_STORE="durable"):
        _run(
            save("a", "b", ["left", "right"]),
            save("b", "a", ["right", "left"]),
        )

    for path in ("left", "right"):
        offsets = sorted(
            StreamEntry.objects.filter(stream__stream_id=path).values_list(
                "offset", flat=True
            )
        )
        assert offsets == [1, 2, 3]


@requires_row_locks
@pytest.mark.django_db(transaction=True)
def test_a_model_save_and_a_protocol_append_on_one_stream_do_not_deadlock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A `@stream_model` save and a protocol append racing for one stream.

    The protocol append locks the stream row, then the offset watermark. A
    model save that went straight to the watermark would then need a share lock
    on that same stream row to insert its entry -- which waits on the append's
    row lock, while the append waits on the save's watermark. One stream is
    enough for Postgres to abort one of them (#298). Taking the stream row
    first on both paths makes the second writer queue behind the first.

    The interleave is forced the same way as the fan-out test above: the save
    announces once it holds the watermark, the append announces once it holds
    the row and is about to lock the watermark, and each waits briefly, without failing,
    for the other. With the old order both get there and deadlock every time;
    with the fix the second is still blocked on the row, the first's wait runs
    out, and both commit.
    """
    from django_rakaia.decorators import create_stream_event

    from .models import AreaData

    store = DjangoStreamStore()
    store.create(PATH)
    store.append(PATH, b'{"seed": true}')

    original = Stream.lock_watermark
    local = threading.local()
    save_has_watermark = threading.Event()
    append_has_row = threading.Event()

    def announcing(self: Stream) -> Any:
        if local.role == "append":
            append_has_row.set()
            save_has_watermark.wait(timeout=2)
            return original(self)
        watermark = original(self)
        save_has_watermark.set()
        append_has_row.wait(timeout=2)
        return watermark

    monkeypatch.setattr(Stream, "lock_watermark", announcing)

    def save() -> None:
        local.role = "save"
        create_stream_event(
            stream_paths=PATH,
            to_dataclass=lambda _i: AreaData(id=1, name="a"),
            instance=object(),  # type: ignore[arg-type]
            action="update",
        )

    def append() -> None:
        local.role = "append"
        store.append(PATH, b'{"w": "append"}')

    _run(save, append)

    offsets = sorted(
        StreamEntry.objects.filter(stream__stream_id=PATH).values_list(
            "offset", flat=True
        )
    )
    assert offsets == [1, 2, 3]


@requires_row_locks
@pytest.mark.django_db(transaction=True)
def test_two_plain_closes_cannot_both_claim_the_close() -> None:
    """A plain close reads `closed` under the stream's row lock (#322).

    Thread A closes the stream inside a transaction it holds open. Without the
    lock, B reads the row as A left it before committing — still open — and then
    only waits at its own UPDATE, so both report that they closed the stream.
    With it, B waits at the read and sees A's close: exactly one caller is told
    `already_closed=False`.
    """
    store = DjangoStreamStore()
    store.create(PATH)
    store.append(PATH, b'{"seed": true}')

    got: dict[str, bool] = {}
    a_closed = threading.Event()
    b_started = threading.Event()

    def closer_a() -> None:
        with transaction.atomic():
            result = store.close_stream(PATH)
            assert result is not None
            got["a"] = result.already_closed
            a_closed.set()
            assert b_started.wait(timeout=10)
            time.sleep(0.5)

    def closer_b() -> None:
        assert a_closed.wait(timeout=10)
        b_started.set()
        result = store.close_stream(PATH)
        assert result is not None
        got["b"] = result.already_closed

    _run(closer_a, closer_b)

    assert sorted(got.values()) == [False, True], (
        f"both closes claimed the stream: {got}. The row lock did not hold."
    )


@requires_row_locks
@pytest.mark.django_db(transaction=True)
def test_two_appends_with_the_same_next_stream_seq_cannot_both_succeed() -> None:
    """The `Stream-Seq` check reads `last_seq` under the stream's row lock.

    Thread A appends with `seq="2"` inside a transaction it holds open. Without
    the lock, B reads `last_seq` as A left it before committing -- still `"1"` --
    passes the check with the same `"2"`, and only then waits at its write, so
    both appends succeed and the stream holds two messages at one sequence
    number. With it, B waits at the read, sees A's `"2"` and raises
    `SequenceConflict`: exactly one caller wins.
    """
    from rakaia.types import AppendOptions, SequenceConflict

    store = DjangoStreamStore()
    store.create(PATH)
    store.append(PATH, b'{"seed": true}', AppendOptions(seq="1"))

    outcome: dict[str, str] = {}
    a_appended = threading.Event()
    b_started = threading.Event()

    def writer_a() -> None:
        with transaction.atomic():
            store.append(PATH, b'{"w": "a"}', AppendOptions(seq="2"))
            outcome["a"] = "ok"
            a_appended.set()
            assert b_started.wait(timeout=10)
            time.sleep(0.5)

    def writer_b() -> None:
        assert a_appended.wait(timeout=10)
        b_started.set()
        try:
            store.append(PATH, b'{"w": "b"}', AppendOptions(seq="2"))
            outcome["b"] = "ok"
        except SequenceConflict:
            outcome["b"] = "conflict"

    _run(writer_a, writer_b)

    assert outcome == {"a": "ok", "b": "conflict"}, (
        f"both appends claimed seq 2: {outcome}. The row lock did not hold."
    )
    assert (
        StreamEntry.objects.filter(stream__stream_id=PATH).count() == 2
    )  # the seed and A's append; B's never landed
