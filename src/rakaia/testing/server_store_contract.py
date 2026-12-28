"""Shared conformance contract for the protocol-server store surface.

`rakaia/testing/store_contract.py` covers `WritableStore` — what `replay()` and
projections need. This covers `StreamServerStore`: the protocol lifecycle a
Durable Streams server needs from whatever is under it — producer fencing,
close, TTL, long-poll, response formatting.

Both the in-memory `StreamStore` and the durable `DjangoStreamStore` must pass
it. That is the point: one protocol server implementation runs on either, so
the Django integration does not need a protocol implementation of its own.

Not named `test_*`, so pytest collects it only via the backend subclasses.

**This file supersedes the "permanent architectural divergence" note that used
to open `store_contract.py`.** Close, TTL, Stream-Seq and producer fencing were
described there as concerns the durable store would never model. They are
modelled now, and asserted here for both. What remains genuinely
backend-specific is only the offset *format* (compound `{read_seq}_{byte}` vs
zero-padded int) — the protocol mandates opacity, not one format (§6).

Nothing in this file is permitted a per-backend answer. It briefly was: whether
`append_many` flattens a top-level JSON array was recorded here as an open
divergence, keyed on a flag each backend set for itself, so that neither could
drift while #214 was undecided. #214 decided it — both flatten, matching
`append` — so the flag is gone and the question is one assertion again.
"""

from __future__ import annotations

import asyncio
import inspect
import json

from rakaia.live_read import LiveRead
from rakaia.protocols import ListsStreams, ReportsCreated, StreamServerStore
from rakaia.types import (
    AppendOptions,
    ContentTypeMismatch,
    DeleteNotAllowed,
    EmptyJsonArray,
    ExpectedCountMismatch,
    ExpiryNotAllowed,
    InvalidJson,
    Offset,
    ProducerAccepted,
    ProducerDuplicate,
    ProducerInvalidEpochSeq,
    ProducerSequenceGap,
    ProducerStaleEpoch,
    ProducerStreamClosed,
    SequenceConflict,
    StreamConfigConflict,
    StreamMessage,
    StreamNotFound,
)
from rakaia.types import Stream as ProtocolStream

from ._need_pytest import pytest


async def _wait_for_messages(
    store: StreamServerStore, path: str, offset: str, timeout_seconds: float
) -> tuple[list[StreamMessage], bool, bool]:
    """`(messages, timed_out, closed)` for one long-poll wait on `store`."""
    page = await LiveRead(store, path, Offset(offset), limit=None).next_page(
        timeout_seconds
    )
    if page is None:
        return [], True, False
    if page.messages:
        return page.messages, False, False
    return [], not page.stream.closed, page.stream.closed


def _needs_get_or_create(store: object) -> None:
    if not isinstance(store, ReportsCreated):
        pytest.skip("the store does not report whether a create made the stream")


def _protocol_methods() -> list[str]:
    """Every method the protocol declares, inherited ones included."""
    return sorted(
        name
        for name in dir(StreamServerStore)
        if not name.startswith("_")
        and inspect.isfunction(getattr(StreamServerStore, name))
    )


def _calls_the_declaration_permits(sig):
    """The extreme calls a declared signature allows: required-only and all-in.

    Dummy values stand in for real arguments — `bind` checks shape, not types.
    If both extremes bind on an implementation, everything between them does
    too (parameters are independent once positional order is fixed).
    """
    minimal_args, minimal_kwargs = [], {}
    maximal_args, maximal_kwargs = [], {}
    for p in sig.parameters.values():
        if p.name == "self":
            continue
        if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD):
            maximal_args.append(p.name)
            if p.default is p.empty:
                minimal_args.append(p.name)
        elif p.kind is p.KEYWORD_ONLY:
            maximal_kwargs[p.name] = p.name
            if p.default is p.empty:
                minimal_kwargs[p.name] = p.name
    return [(minimal_args, minimal_kwargs), (maximal_args, maximal_kwargs)]


class ServerStoreContract:
    """Contract every protocol-server store must uphold.

    Subclasses provide::

        @pytest.fixture
        def store(self):
            return MyStore()
    """

    # =========================================================================
    # Shape
    # =========================================================================

    def test_satisfies_the_server_store_protocol(self, store):
        from rakaia import StreamServerStore

        assert isinstance(store, StreamServerStore)

    @pytest.mark.parametrize("method", _protocol_methods())
    def test_takes_the_arguments_the_protocol_declares(self, store, method):
        """`isinstance` above only checks that the *names* exist.

        A `runtime_checkable` Protocol does not compare signatures, so a store
        can satisfy it while taking arguments the server does not pass — which
        is how the fenced close came to be declared one way and
        implemented another in both stores at once.

        Checked with `Signature.bind` rather than name-list equality: every
        call the declared signature permits must bind on the implementation.
        That also covers the inherited methods (a name list skipped them), and
        it allows a store to accept a *superset* — extra defaulted parameters
        of its own — which is a valid way to satisfy a Protocol.
        """
        impl = inspect.signature(getattr(store, method))
        declared = inspect.signature(getattr(StreamServerStore, method))
        for args, kwargs in _calls_the_declaration_permits(declared):
            try:
                impl.bind(*args, **kwargs)
            except TypeError as e:
                pytest.fail(
                    f"StreamServerStore.{method} permits a call "
                    f"{type(store).__name__} cannot take: "
                    f"{method}(*{args}, **{kwargs}) — {e}"
                )

    def test_get_exposes_what_a_server_reads(self, store):
        """A server reads exactly these six off a stream."""
        store.create("s", content_type="text/plain", ttl_seconds=60)
        stream = store.get("s")
        for attr in (
            "current_offset",
            "closed",
            "content_type",
            "ttl_seconds",
            "expires_at",
            "last_seq",
        ):
            assert hasattr(stream, attr), f"stream is missing {attr}"

    def test_get_is_none_for_a_missing_stream(self, store):
        assert store.get("nope") is None

    def test_get_returns_the_shared_stream_type(self, store):
        """`get()` returns `rakaia.types.Stream` — the same type from every store.

        `test_get_exposes_what_a_server_reads` only checks `hasattr`, which a
        backend's own row object satisfies too: the durable store used to return
        its ORM `Stream` model, which carries all six of those attributes. So the
        contract passed while the two stores returned structurally similar but
        entirely different types, and `StreamServerStore.get` was declared
        `-> Any`, so the type checker had nothing to say either.

        That is not hypothetical — it is exactly what happened, and it broke the
        first downstream consumer, which was doing
        `StreamEntry.objects.filter(stream=store.get(path))` and relying on
        getting an ORM row back. Returning a snapshot is the *right* call (a
        protocol server is async, and an ORM row is lazy — reading
        `stream.current_offset` off it would issue a query at attribute access,
        which Django refuses from an async context). The mistake was that
        nothing stated it, so the change was invisible until it reached a
        consumer.
        """
        store.create("s", content_type="text/plain", ttl_seconds=60)
        assert isinstance(store.get("s"), ProtocolStream)

    def test_get_does_not_leak_a_backend_row(self, store):
        """The returned metadata is inert: reading it issues no further query.

        The reason the durable store hands back a snapshot rather than its ORM
        row. A server resolves everything inside the store's `run_sync` bridge
        and reads it afterwards, outside — so anything lazy would blow up there
        rather than here.
        """
        store.create("s", ttl_seconds=60)
        stream = store.get("s")
        # Consuming every field a server touches must not need a live connection.
        snapshot = (
            stream.path,
            stream.current_offset,
            stream.content_type,
            stream.ttl_seconds,
            stream.expires_at,
            stream.last_seq,
            stream.closed,
        )
        assert snapshot[0] == "s"

    # =========================================================================
    # Create
    # =========================================================================

    def test_create_is_idempotent_for_matching_config(self, store):
        store.create("s", content_type="application/json")
        store.create("s", content_type="application/json")
        assert store.has("s")

    def test_create_with_different_config_conflicts(self, store):
        store.create("s", content_type="text/plain")
        with pytest.raises(StreamConfigConflict):
            store.create("s", content_type="application/json")

    def test_create_with_a_body_seeds_the_stream(self, store):
        """`PUT` with a body creates and appends in one step.

        This is also the durable store's only write path that ever ran outside
        a transaction — invisible on SQLite (no row locks), a guaranteed
        `TransactionManagementError` 500 on Postgres. The case exists so a
        Postgres CI leg fails if the `transaction.atomic()` around create is
        ever removed.
        """
        import json

        store.create("s", content_type="application/json", initial_data=b'{"id": 1}')
        messages, _ = store.read("s")
        assert [json.loads(m.data) for m in messages] == [{"id": 1}]

    def test_a_create_body_records_no_ambient_provenance(self, store):
        """A `PUT` body is not an append, so no store copies the surrounding
        `provenance()` onto it. The durable store used to record both the
        metadata and the correlation id; the other two never did."""
        from rakaia.context import provenance

        with provenance(user=7, correlation="INC-1"):
            store.create(
                "s", content_type="application/json", initial_data=b'{"id": 1}'
            )

        (message,), _ = store.read("s")
        assert message.correlation_id is None
        assert not message.metadata

    # =========================================================================
    # Append
    # =========================================================================

    def test_append_returns_the_message(self, store):
        store.create("s")
        result = store.append("s", b'{"id": 1}')
        assert result.message is not None
        assert result.message.offset

    def test_append_to_a_missing_stream_raises(self, store):
        with pytest.raises(StreamNotFound):
            store.append("nope", b'{"id": 1}')

    def test_append_to_a_closed_stream_reports_closed(self, store):
        store.create("s")
        store.close_stream("s")
        result = store.append("s", b'{"id": 1}')
        assert result.stream_closed is True
        assert result.message is None

    def test_content_type_mismatch_raises(self, store):
        store.create("s", content_type="text/plain")
        with pytest.raises(ContentTypeMismatch):
            store.append("s", b'{"id": 1}', AppendOptions(content_type="text/csv"))

    def test_seq_conflict_raises(self, store):
        store.create("s")
        store.append("s", b'{"id": 1}', AppendOptions(seq="5"))
        with pytest.raises(SequenceConflict):
            store.append("s", b'{"id": 2}', AppendOptions(seq="5"))

    def test_seq_advances_lexicographically(self, store):
        """`Stream-Seq` is an opaque string compared byte-wise, so "10" after
        "9" is a conflict and a writer that wants ordering pads its values."""
        store.create("s")
        store.append("s", b'{"id": 1}', AppendOptions(seq="9"))
        with pytest.raises(SequenceConflict):
            store.append("s", b'{"id": 2}', AppendOptions(seq="10"))

        store.create("padded")
        store.append("padded", b'{"id": 1}', AppendOptions(seq="09"))
        result = store.append("padded", b'{"id": 2}', AppendOptions(seq="10"))
        assert result.message is not None

    def test_append_with_close_closes_the_stream(self, store):
        """`Stream-Closed: true` on a POST with a body: append, then close.

        The handler expresses this as `AppendOptions(close=True)`. A store
        that ignores the flag hands the client a 204 implying the close
        happened while the stream stays writable forever.
        """
        store.create("s")
        result = store.append("s", b'{"id": 1}', AppendOptions(close=True))
        assert result.stream_closed is True
        assert result.message is not None, "the body is appended before the close"
        assert store.get("s").closed is True
        refused = store.append("s", b'{"id": 2}')
        assert refused.stream_closed is True
        assert refused.message is None

    # =========================================================================
    # Batch append
    # =========================================================================

    def test_append_many_to_a_closed_stream_refuses_every_item(self, store):
        store.create("s")
        store.close_stream("s")
        results = store.append_many("s", [(b'{"id": 1}', None), (b'{"id": 2}', None)])
        assert all(r.stream_closed and r.message is None for r in results)
        messages, _ = store.read("s")
        assert messages == []

    def test_a_closed_stream_refuses_a_conflicting_batch_rather_than_raising(
        self, store
    ):
        """Closed outranks both conflicts, for a batch as for a single append.

        `test_append_many_to_a_closed_stream_refuses_every_item` uses a clean
        batch, so it cannot see a store that forgets the stream is closed while
        scanning for conflicts: such a store raises `SequenceConflict` here and
        answers the clean batch correctly, which is a refusal turned into a 400
        on one backend and not the other — #181's own shape.
        """
        store.create("s", content_type="application/json")
        store.append("s", b'{"n": 1}', AppendOptions(seq="5", close=True))

        results = store.append_many(
            "s",
            [
                (b'{"n": 2}', AppendOptions(seq="1")),
                (b"raw", AppendOptions(content_type="text/plain")),
            ],
        )
        assert all(r.stream_closed and r.message is None for r in results)

    def test_append_many_validates_content_type_per_item(self, store):
        store.create("s", content_type="text/plain")
        with pytest.raises(ContentTypeMismatch):
            store.append_many(
                "s", [(b"ok", None), (b"no", AppendOptions(content_type="text/csv"))]
            )
        messages, _ = store.read("s")
        assert messages == [], "a refused batch must write nothing"

    def test_append_many_validates_seq_per_item(self, store):
        store.create("s")
        store.append("s", b'{"id": 1}', AppendOptions(seq="5"))
        with pytest.raises(SequenceConflict):
            store.append_many("s", [(b'{"id": 2}', AppendOptions(seq="5"))])

    def test_a_seq_conflict_late_in_a_batch_writes_nothing(self, store):
        """All-or-nothing, on the *other* conflict.

        A single-item batch cannot tell a refusal apart from a refusal that
        happened to leave nothing behind, and the content-type case above is the
        only multi-item one — so a store could scan for content type, skip
        `Stream-Seq` entirely, and stay green while a conflicting batch left its
        prefix written. The durable store's transaction rolls back either way;
        the in-memory store has nothing to roll back and must refuse up front.
        """
        store.create("s")
        with pytest.raises(SequenceConflict):
            store.append_many(
                "s",
                [
                    (b'{"id": 1}', AppendOptions(seq="2")),
                    (b'{"id": 2}', AppendOptions(seq="1")),
                ],
            )
        messages, _ = store.read("s")
        assert messages == [], "a refused batch must write nothing"
        assert store.get("s").last_seq is None

    # ----- expected_count: refuse a write decided from a stale read ----------

    def test_an_append_stating_the_count_it_read_is_written(self, store):
        store.create("s")
        first = store.append("s", b'{"id": 1}', AppendOptions(expected_count=0))
        second = store.append("s", b'{"id": 2}', AppendOptions(expected_count=1))
        assert first.message is not None and second.message is not None
        assert len(store.read("s")[0]) == 2

    def test_a_stale_count_is_refused_and_writes_nothing(self, store):
        store.create("s")
        store.append("s", b'{"id": 1}')
        with pytest.raises(ExpectedCountMismatch) as refused:
            store.append("s", b'{"id": 2}', AppendOptions(expected_count=0))
        assert (refused.value.expected, refused.value.actual) == (0, 1)
        assert len(store.read("s")[0]) == 1

    def test_a_write_without_options_still_moves_the_count(self, store):
        """What `seq` cannot do: a writer that sends no `Stream-Seq` leaves the
        last seq where it was, so a stale seq still passes, but it does change
        the count, so a stale count does not."""
        store.create("s")
        store.append("s", b'{"id": 1}', AppendOptions(seq="1", expected_count=0))
        store.append("s", b'{"id": 2}')  # someone else, sending nothing
        with pytest.raises(ExpectedCountMismatch):
            store.append("s", b'{"id": 3}', AppendOptions(seq="2", expected_count=1))

    def test_the_count_advances_across_a_batch(self, store):
        store.create("s")
        store.append_many(
            "s",
            [
                (b'{"id": 1}', AppendOptions(expected_count=0)),
                (b'{"id": 2}', None),
                (b'{"id": 3}', AppendOptions(expected_count=2)),
            ],
        )
        assert len(store.read("s")[0]) == 3

    def test_a_json_array_in_a_batch_moves_the_count_by_its_elements(self, store):
        store.create("j", content_type="application/json")
        store.append_many(
            "j",
            [
                (b'[{"id": 1}, {"id": 2}]', AppendOptions(expected_count=0)),
                (b'{"id": 3}', AppendOptions(expected_count=2)),
            ],
        )
        assert len(store.read("j")[0]) == 3

    def test_a_count_on_any_item_of_a_batch_is_checked(self, store):
        """The store must count when any item asks, not only the last."""
        store.create("s")
        store.append_many(
            "s", [(b'{"id": 1}', AppendOptions(expected_count=0)), (b'{"id": 2}', None)]
        )
        with pytest.raises(ExpectedCountMismatch):
            store.append_many(
                "s",
                [(b'{"id": 3}', AppendOptions(expected_count=0)), (b'{"id": 4}', None)],
            )
        assert len(store.read("s")[0]) == 2

    def test_a_stale_count_late_in_a_batch_writes_nothing(self, store):
        store.create("s")
        with pytest.raises(ExpectedCountMismatch):
            store.append_many(
                "s",
                [
                    (b'{"id": 1}', AppendOptions(expected_count=0)),
                    (b'{"id": 2}', AppendOptions(expected_count=0)),
                ],
            )
        assert store.read("s")[0] == [], "a refused batch must write nothing"

    def test_a_json_array_counts_as_its_elements(self, store):
        store.create("j", content_type="application/json")
        store.append("j", b'[{"id": 1}, {"id": 2}]', AppendOptions(expected_count=0))
        with pytest.raises(ExpectedCountMismatch):
            store.append("j", b'{"id": 3}', AppendOptions(expected_count=1))
        store.append("j", b'{"id": 3}', AppendOptions(expected_count=2))

    def test_a_closed_stream_answers_closed_not_a_count(self, store):
        store.create("s")
        store.close_stream("s")
        result = store.append("s", b'{"id": 1}', AppendOptions(expected_count=5))
        assert result.stream_closed is True and result.message is None

    def test_a_fenced_retry_is_a_duplicate_not_a_stale_count(self, store):
        """A producer retrying an append that already landed sends the count it
        read before its first attempt. Fencing answers first, so the retry is
        absorbed rather than refused for a count its own write moved."""
        store.create("s")
        options = AppendOptions(
            producer_id="p", producer_epoch=1, producer_seq=0, expected_count=0
        )
        store.append("s", b'{"id": 1}', options)
        retry = store.append("s", b'{"id": 1}', options)
        assert isinstance(retry.producer_result, ProducerDuplicate)
        assert len(store.read("s")[0]) == 1

    def test_a_batch_conflicting_with_the_stream_writes_nothing(self, store):
        """The same rule, against the sequence the stream already had.

        The sibling above starts from a fresh stream, so its conflict is between
        two items of the batch — which a store that never read the stream's own
        `Stream-Seq` still catches. This one puts an *admissible* item in front
        of an item that conflicts with the pre-batch value, which is the only
        arrangement that can leave a written prefix behind. Getting it wrong
        breaks all-or-nothing on one backend and not the other: the durable
        store's transaction rolls the prefix back whatever it decided.
        """
        store.create("s")
        store.append("s", b'{"id": 0}', AppendOptions(seq="5"))

        with pytest.raises(SequenceConflict):
            store.append_many(
                "s",
                [
                    (b'{"id": 1}', None),
                    (b'{"id": 2}', AppendOptions(seq="3")),
                ],
            )
        messages, _ = store.read("s")
        assert len(messages) == 1, "the admissible item must not have been written"
        assert store.get("s").last_seq == "5"

    def test_append_many_advances_seq_like_a_loop_of_append(self, store):
        store.create("s")
        store.append_many(
            "s",
            [
                (b'{"id": 1}', AppendOptions(seq="1")),
                (b'{"id": 2}', AppendOptions(seq="2")),
            ],
        )
        with pytest.raises(SequenceConflict):
            store.append("s", b'{"id": 3}', AppendOptions(seq="2"))

    def test_append_many_close_item_refuses_the_rest(self, store):
        """A batch is a loop of `append`: an item with `close=True` closes the
        stream, and the items after it observe the closed stream."""
        store.create("s")
        results = store.append_many(
            "s",
            [
                (b'{"id": 1}', None),
                (b'{"id": 2}', AppendOptions(close=True)),
                (b'{"id": 3}', None),
            ],
        )
        assert results[0].message is not None and not results[0].stream_closed
        assert results[1].message is not None and results[1].stream_closed
        assert results[2].message is None and results[2].stream_closed
        assert store.get("s").closed is True
        messages, _ = store.read("s")
        assert len(messages) == 2, "the item after the close must not be written"

    # -------------------------------------------------------------------------
    # Batch payload validity (#214)
    # -------------------------------------------------------------------------

    def test_a_bad_body_late_in_a_batch_writes_nothing(self, store):
        """All-or-nothing covers the *body*, not only the options.

        This is the case that made #214: the in-memory store's pre-flight read
        the options and never the payloads, so the loop of `append` behind it
        raised `InvalidJson` on item two with item one already persisted — a
        written prefix sitting behind a refusal. The durable store encoded each
        item on its own and did not raise at all.

        The first item is deliberately admissible, because a single-item batch
        cannot tell "refused" from "refused and happened to leave nothing".
        """
        store.create("s", content_type="application/json")
        with pytest.raises(InvalidJson):
            store.append_many("s", [(b'{"id": 1}', None), (b"not json", None)])
        messages, _ = store.read("s")
        assert messages == [], "a refused batch must write nothing"

    def test_an_empty_array_late_in_a_batch_writes_nothing(self, store):
        """The other body the protocol rejects, and a separate code path.

        `[]` parses, so a store could validate JSON syntax and still take the
        no-op append the protocol says is a 400 (§7.1). Same prefix problem.
        """
        store.create("s", content_type="application/json")
        with pytest.raises(EmptyJsonArray):
            store.append_many("s", [(b'{"id": 1}', None), (b"[]", None)])
        messages, _ = store.read("s")
        assert messages == [], "a refused batch must write nothing"

    def test_a_single_item_batch_with_a_bad_body_raises(self, store):
        """The narrow case, so a store cannot pass by only checking item two
        onwards — a batch of one is still a batch.

        Named for the raise and nothing more, because that is all it can see.
        Deleting the pre-flight's payload check leaves this test green on all
        backends: with one item there is no prefix to strand, so "refused by the
        pre-flight" and "raised by the write that followed" leave identical
        state. The sibling above is what pins the pre-flight; this pins only
        that a lone bad body does not get in.
        """
        store.create("s", content_type="application/json")
        with pytest.raises(InvalidJson):
            store.append_many("s", [(b"not json", None)])
        messages, _ = store.read("s")
        assert messages == []

    def test_a_closed_stream_answers_closed_rather_than_raising_on_a_bad_body(
        self, store
    ):
        """Closed outranks payload validity, exactly as it outranks the two
        conflicts.

        A refused item is never written, so its body is never parsed — which is
        what a loop of `append` does, since `append` reports the closed stream
        before it looks at the data. Checking the payloads in a pass of their own
        would tell a client to fix a body whose write can never land.
        """
        store.create("s", content_type="application/json")
        store.close_stream("s")
        results = store.append_many("s", [(b"not json", None)])
        assert results[0].stream_closed and results[0].message is None

    def test_a_bad_body_after_a_close_in_the_batch_is_not_parsed_either(self, store):
        """The same rule where the close comes from *inside* the batch.

        The sibling above starts from an already-closed stream, which a store
        could handle by short-circuiting before it ever reaches the per-item
        loop. Here item one closes the stream and item two — refused because of
        it — carries a body that would raise. It must not.
        """
        store.create("s", content_type="application/json")
        results = store.append_many(
            "s",
            [(b'{"id": 1}', AppendOptions(close=True)), (b"not json", None)],
        )
        assert results[0].message is not None
        assert results[1].message is None and results[1].stream_closed
        messages, _ = store.read("s")
        assert len(messages) == 1

    def test_a_non_json_stream_takes_a_body_that_is_not_json(self, store):
        """Only a stream declared `application/json` constrains its bodies.

        The guard against over-correcting #214 into a store that parses every
        payload: a `text/plain` batch of arbitrary bytes must still be written.
        """
        store.create("s", content_type="text/plain")
        results = store.append_many("s", [(b"not json", None), (b"[]", None)])
        assert all(r.message is not None for r in results)
        messages, _ = store.read("s")
        assert len(messages) == 2

    def test_append_many_does_not_advance_seq_for_a_refused_item(self, store):
        """An item the fence refuses is not written, so it cannot move
        `Stream-Seq` for the items after it.

        A loop of `append` gets this for free: `last_seq` is only assigned after
        a write lands. A batch has to say so, because its admission scan walks
        every item before anything is written — and if the scan advances the seq
        view on an item that will never be written, a later legitimate item
        collides with a sequence nothing ever took. #181: the two stores
        hand-rolled that scan separately and only one of them got this right.
        """
        store.create("s")
        store.append("s", b'{"n": 0}', self._producer("p", 2, 0))
        results = store.append_many(
            "s",
            [
                # Stale epoch: refused, so its seq="9" is never taken.
                (
                    b'{"n": 1}',
                    AppendOptions(
                        producer_id="p", producer_epoch=1, producer_seq=0, seq="9"
                    ),
                ),
                (b'{"n": 2}', AppendOptions(seq="3")),
            ],
        )
        assert isinstance(results[0].producer_result, ProducerStaleEpoch)
        assert results[0].message is None
        assert results[1].message is not None, (
            "seq='3' is free: the refused item never took seq='9'"
        )
        stream = store.get("s")
        assert stream.last_seq == "3"

    def test_append_many_to_a_closed_stream_recognises_the_closing_producer(
        self, store
    ):
        """A batch is admitted on the same terms as a single append, including
        the idempotent re-send of the append that closed the stream.

        `append` reports that tuple as a duplicate so the producer can tell "my
        close landed" from "someone else closed this". A batch that answers a
        bare "closed" to the same tuple tells the producer to give up on a write
        that in fact succeeded.
        """
        store.create("s")
        closing = AppendOptions(
            producer_id="p", producer_epoch=1, producer_seq=0, close=True
        )
        store.append("s", b'{"n": 1}', closing)

        results = store.append_many("s", [(b'{"n": 1}', closing)])

        assert results[0].stream_closed is True
        assert results[0].message is None
        assert isinstance(results[0].producer_result, ProducerDuplicate)

    def test_append_many_items_after_a_close_are_admitted_like_a_loop(self, store):
        """The items after an in-batch close observe the stream the close left
        behind — including the closing tuple, so a producer re-sending its own
        closing append inside the same batch is told it is a duplicate rather
        than a bare "closed"."""
        store.create("s")
        closing = AppendOptions(
            producer_id="p", producer_epoch=1, producer_seq=0, close=True
        )
        results = store.append_many(
            "s", [(b'{"n": 1}', closing), (b'{"n": 1}', closing)]
        )

        assert results[0].message is not None and results[0].stream_closed
        assert results[1].message is None and results[1].stream_closed
        assert isinstance(results[1].producer_result, ProducerDuplicate)

    def test_append_many_fences_the_second_item_against_the_first(self, store):
        """Within one batch a producer's state advances item by item, so a
        second item repeating the first item's sequence is a duplicate — the
        same answer a loop of `append` gives."""
        store.create("s")
        opts = self._producer("p", 1, 0)
        results = store.append_many("s", [(b'{"n": 1}', opts), (b'{"n": 2}', opts)])

        assert isinstance(results[0].producer_result, ProducerAccepted)
        assert isinstance(results[1].producer_result, ProducerDuplicate)
        assert results[1].message is None
        messages, _ = store.read("s")
        assert len(messages) == 1, "the duplicate must not be written"

    # -------------------------------------------------------------------------
    # Batch array flattening (#214)
    # -------------------------------------------------------------------------

    def test_append_many_flattens_a_json_array_like_append(self, store):
        """A batch item whose body is a top-level JSON array becomes one message
        per element, exactly as passing that body to `append` would.

        The two backends used to disagree here (#214): the in-memory store
        inherited the flatten by delegating to `append`, and the durable store
        declined it, on the grounds that a batch item is one event whose payload
        may be a list. Deciding for the flatten keeps `append_many` semantically
        identical to a loop of `append` *within* each backend, which is what
        both of them promise, and stops a list payload reaching `replay()`,
        where it raises.
        """
        import json

        store.create("s", content_type="application/json")
        store.append_many("s", [(b'[{"id": 1}, {"id": 2}]', None)])
        messages, _ = store.read("s")
        assert [json.loads(m.data) for m in messages] == [{"id": 1}, {"id": 2}]

    def test_a_flattened_batch_item_still_returns_exactly_one_result(self, store):
        """One `AppendResult` per input item, even for an item that wrote more
        than one message — its result carries the last of them, which is the
        offset a caller resumes from. This is why the old divergence was easy to
        miss: nothing in the return value reveals how many messages an item
        became."""
        import json

        store.create("s", content_type="application/json")
        results = store.append_many(
            "s", [(b'[{"id": 1}, {"id": 2}]', None), (b'{"id": 3}', None)]
        )
        assert len(results) == 2
        assert all(r.message is not None for r in results)
        messages, _ = store.read("s")
        assert len(messages) == 3
        # Parsed, not compared byte-for-byte: the two backends re-serialise a
        # flattened element with different whitespace, which
        # `test_a_json_array_append_flattens_into_separate_messages` already
        # treats as immaterial.
        assert json.loads(results[0].message.data) == {"id": 2}
        assert json.loads(results[1].message.data) == {"id": 3}

    def test_an_append_result_lists_every_message_it_stored(self, store):
        """`AppendResult.messages` holds all of an item's messages, oldest first,
        as `read()` returns them, so a caller can replay exactly what one append
        wrote; empty when nothing was written."""
        store.create("s", content_type="application/json")
        results = store.append_many(
            "s", [(b'[{"id": 1}, {"id": 2}]', None), (b'{"id": 3}', None)]
        )
        messages, _ = store.read("s")
        assert [m.offset for m in results[0].messages] == [
            m.offset for m in messages[:2]
        ]
        assert [m.offset for m in results[1].messages] == [messages[2].offset]
        assert results[0].messages[-1] == results[0].message
        store.close_stream("s")
        assert store.append("s", b'{"id": 4}').messages == ()

    # =========================================================================
    # Close
    # =========================================================================

    def test_close_reports_the_final_offset(self, store):
        store.create("s")
        store.append("s", b'{"id": 1}')
        result = store.close_stream("s")
        assert result is not None
        assert result.final_offset
        assert result.already_closed is False

    def test_close_is_idempotent(self, store):
        store.create("s")
        first = store.close_stream("s")
        second = store.close_stream("s")
        assert second.already_closed is True
        assert second.final_offset == first.final_offset

    def test_close_of_a_missing_stream_is_none(self, store):
        assert store.close_stream("nope") is None

    def test_closed_shows_on_the_stream(self, store):
        store.create("s")
        assert store.get("s").closed is False
        store.close_stream("s")
        assert store.get("s").closed is True

    def test_a_different_producer_cannot_reclose_a_closed_stream(self, store):
        """An already-closed stream is reported, never re-closed.

        Overwriting `closed_by` with the second producer's tuple would make a
        retry of the *original* closing tuple unrecognisable as a duplicate —
        the exact idempotence the tuple is recorded for.
        """
        store.create("s")
        store.close_stream("s", producer_id="p1", producer_epoch=0, producer_seq=0)
        result = store.close_stream(
            "s", producer_id="p2", producer_epoch=0, producer_seq=0
        )
        assert result.already_closed is True
        assert isinstance(result.producer_result, ProducerStreamClosed)
        by = (store.get("s")).closed_by
        assert by is not None and by.producer_id == "p1", "closed_by must not move"

    def test_a_fenced_close_reports_the_producer_accepted(self, store):
        """A close that lands says so, the way a fenced append does.

        The server reads a missing result as accepted, so this never showed over
        HTTP; a caller of the store saw `None` from one store and
        `ProducerAccepted` from the other two.
        """
        store.create("s")
        result = store.close_stream(
            "s", producer_id="p", producer_epoch=0, producer_seq=0
        )
        assert result.already_closed is False
        assert isinstance(result.producer_result, ProducerAccepted)

    def test_a_retried_closing_tuple_is_a_duplicate(self, store):
        store.create("s")
        store.close_stream("s", producer_id="p", producer_epoch=0, producer_seq=0)
        again = store.close_stream(
            "s", producer_id="p", producer_epoch=0, producer_seq=0
        )
        assert again.already_closed is True
        assert isinstance(again.producer_result, ProducerDuplicate)

    # =========================================================================
    # Producer fencing
    # =========================================================================

    @staticmethod
    def _producer(pid: str, epoch: int, seq: int) -> AppendOptions:
        return AppendOptions(producer_id=pid, producer_epoch=epoch, producer_seq=seq)

    def test_a_new_producer_must_open_at_seq_zero(self, store):
        store.create("s")
        result = store.append("s", b'{"id": 1}', self._producer("p", 0, 3))
        assert isinstance(result.producer_result, ProducerSequenceGap)
        assert result.message is None

    def test_a_producer_opening_at_zero_is_accepted(self, store):
        store.create("s")
        result = store.append("s", b'{"id": 1}', self._producer("p", 0, 0))
        assert isinstance(result.producer_result, ProducerAccepted)
        assert result.message is not None

    def test_a_replayed_seq_is_a_duplicate_not_a_write(self, store):
        store.create("s")
        store.append("s", b'{"id": 1}', self._producer("p", 0, 0))
        again = store.append("s", b'{"id": 1}', self._producer("p", 0, 0))
        assert isinstance(again.producer_result, ProducerDuplicate)
        assert again.message is None
        messages, _ = store.read("s")
        assert len(messages) == 1, "a duplicate must not write a second time"

    def test_a_stale_epoch_is_refused(self, store):
        store.create("s")
        store.append("s", b'{"id": 1}', self._producer("p", 5, 0))
        result = store.append("s", b'{"id": 2}', self._producer("p", 4, 0))
        assert isinstance(result.producer_result, ProducerStaleEpoch)

    def test_a_new_epoch_must_also_open_at_zero(self, store):
        store.create("s")
        store.append("s", b'{"id": 1}', self._producer("p", 0, 0))
        result = store.append("s", b'{"id": 2}', self._producer("p", 1, 7))
        assert isinstance(result.producer_result, ProducerInvalidEpochSeq)

    def test_a_gap_is_refused_with_the_expected_seq(self, store):
        store.create("s")
        store.append("s", b'{"id": 1}', self._producer("p", 0, 0))
        result = store.append("s", b'{"id": 2}', self._producer("p", 0, 5))
        assert isinstance(result.producer_result, ProducerSequenceGap)
        assert result.producer_result.expected_seq == 1

    def test_a_refused_write_does_not_advance_the_producer(self, store):
        """A rejected append must leave the sequence where it was."""
        store.create("s")
        store.append("s", b'{"id": 1}', self._producer("p", 0, 0))
        store.append("s", b'{"id": 2}', self._producer("p", 0, 9))
        accepted = store.append("s", b'{"id": 2}', self._producer("p", 0, 1))
        assert isinstance(accepted.producer_result, ProducerAccepted)

    def test_a_fenced_append_to_a_closed_stream_reports_closed(self, store):
        """Closed is decided before fencing.

        A producer whose seq happens to be wrong must learn the stream is
        closed, not about a gap in a write that could never land anyway.
        """
        store.create("s")
        store.append("s", b'{"id": 1}', self._producer("p", 0, 0))
        store.close_stream("s")

        result = store.append("s", b'{"id": 2}', self._producer("p", 0, 9))
        assert result.stream_closed is True
        assert result.message is None
        assert isinstance(result.producer_result, ProducerStreamClosed)

    def test_a_fenced_append_retrying_a_closing_tuple_is_a_duplicate(self, store):
        """A producer that loses the response to its own closing append must be
        able to tell "my close landed" from "someone else closed this"."""
        store.create("s")
        opts = AppendOptions(
            producer_id="p", producer_epoch=0, producer_seq=0, close=True
        )
        store.append("s", b'{"id": 1}', opts)

        again = store.append("s", b'{"id": 1}', opts)
        assert again.stream_closed is True
        assert isinstance(again.producer_result, ProducerDuplicate)
        assert again.message is None

    def test_append_to_a_closed_stream_by_another_producer_is_refused(self, store):
        store.create("s")
        store.append(
            "s",
            b'{"id": 1}',
            AppendOptions(
                producer_id="p", producer_epoch=0, producer_seq=0, close=True
            ),
        )
        other = store.append("s", b'{"id": 2}', self._producer("other", 0, 0))
        assert other.stream_closed is True
        assert isinstance(other.producer_result, ProducerStreamClosed)
        assert other.message is None

    # =========================================================================
    # Peek and long-poll
    # =========================================================================

    def test_peek_returns_the_messages_after_an_offset(self, store):
        store.create("s")
        first = store.append("s", b'{"id": 1}').message
        store.append("s", b'{"id": 2}')
        assert [json.loads(m.data) for m in store.peek("s", "-1")] == [
            {"id": 1},
            {"id": 2},
        ]
        assert [json.loads(m.data) for m in store.peek("s", first.offset)] == [
            {"id": 2}
        ]

    def test_peek_of_a_missing_stream_raises(self, store):
        with pytest.raises(StreamNotFound):
            store.peek("nope", "-1")

    def test_an_append_extends_the_ttl_window(self, store):
        """The counterpart to `peek` below: a write is activity."""
        import time

        store.create("s", ttl_seconds=1)
        time.sleep(0.6)
        store.append("s", b'{"id": 1}')
        time.sleep(0.6)
        assert store.get("s") is not None, "the append did not extend the window"

    def test_peek_does_not_extend_the_ttl_window(self, store):
        """What separates `peek` from `read`: a long-poll calls it on every
        tick, and a stream that a waiter is only watching must still expire."""
        import time

        store.create("s", ttl_seconds=1)
        time.sleep(0.6)
        store.peek("s", "-1")
        time.sleep(0.6)
        assert store.get("s") is None, "peek kept the stream alive"

    def test_a_refused_page_size_does_not_extend_the_ttl_window(self, store):
        """A read refused for its `limit` is no read at all, so it is not
        activity either (#322)."""
        import time

        store.create("s", ttl_seconds=1)
        time.sleep(0.6)
        with pytest.raises(ValueError):
            store.read("s", limit=0)
        time.sleep(0.6)
        assert store.get("s") is None, "a refused read kept the stream alive"

    def test_closing_a_closed_stream_still_counts_as_activity(self, store):
        """Every store touches the TTL window on a plain close, already closed or
        not; the durable one used to skip the second (#322)."""
        import time

        store.create("s", ttl_seconds=1)
        store.close_stream("s")
        time.sleep(0.6)
        store.close_stream("s")
        time.sleep(0.6)
        assert store.get("s") is not None, "the second close did not touch"

    def test_get_or_create_says_whether_it_made_the_stream(self, store):
        _needs_get_or_create(store)
        made, created = store.get_or_create("s", initial_data=b"first")
        again, created_again = store.get_or_create("s", initial_data=b"second")
        assert (created, created_again) == (True, False)
        assert made == again == store.get("s")
        assert [m.data for m in store.read("s")[0]] == [b"first"]

    def test_get_or_create_returns_a_stream_that_has_already_expired(self, store):
        _needs_get_or_create(store)
        stream, created = store.get_or_create("s", expires_at="2020-01-01T00:00:00Z")
        assert (stream.expires_at, created) == ("2020-01-01T00:00:00Z", True)
        assert store.get("s") is None

    def test_an_expired_stream_can_be_created_again_differently(self, store):
        """An expired stream is absent: creating its path again with another
        configuration makes a new stream rather than a conflict (#404)."""
        import time

        store.create("s", content_type="text/plain", ttl_seconds=0)
        time.sleep(0.01)
        stream = store.create("s", content_type="application/json")
        assert stream.content_type.startswith("application/json")
        assert stream.ttl_seconds is None

    # =========================================================================
    # Permanent streams
    # =========================================================================
    #
    # Every store honours the switch the same way (#322). The cases flip it on
    # the store under test, the way a project turns the setting on after
    # streams already exist.

    def test_a_permanent_store_refuses_an_expiry_on_create(self, store):
        store.permanent = True
        with pytest.raises(ExpiryNotAllowed):
            store.create("s", ttl_seconds=60)
        with pytest.raises(ExpiryNotAllowed):
            store.create("t", expires_at="2099-01-01T00:00:00Z")
        assert store.get("s") is None and store.get("t") is None
        # A refused create leaves nothing behind that a store lists (#404).
        if isinstance(store, ListsStreams):
            assert store.list_paths() == []

    def test_a_stream_given_an_expiry_earlier_never_expires(self, store):
        import time

        store.create("s", ttl_seconds=0)
        store.permanent = True
        time.sleep(0.01)
        stream = store.get("s")
        assert stream is not None
        assert (stream.ttl_seconds, stream.expires_at) == (None, None)

    def test_recreating_it_without_the_expiry_is_the_idempotent_case(self, store):
        store.create("s", ttl_seconds=60)
        store.permanent = True
        store.create("s")
        with pytest.raises(ExpiryNotAllowed):
            store.create("s", ttl_seconds=60)

    def test_a_permanent_store_refuses_a_delete_unless_forced(self, store):
        store.create("s")
        store.permanent = True
        with pytest.raises(DeleteNotAllowed):
            store.check_protocol_delete("s")
        with pytest.raises(DeleteNotAllowed):
            store.delete("s")
        assert store.has("s")
        assert store.delete("s", force=True) is True
        assert not store.has("s")

    def test_a_refused_first_body_leaves_nothing_on_a_permanent_store(self, store):
        """A create whose body is refused must leave no stream behind, and the
        clean-up must not itself be refused as a delete."""
        store.permanent = True
        with pytest.raises(InvalidJson):
            store.create("s", content_type="application/json", initial_data=b"{no")
        assert not store.has("s")

    def test_force_does_nothing_while_the_switch_is_off(self, store):
        store.create("s")
        assert store.delete("s", force=True) is True

    def test_check_protocol_delete_answers_without_raising_by_default(self, store):
        store.create("s")
        store.check_protocol_delete("s")

    # The server's long-poll loop, driven against this store. It is the server's
    # code, but what it waits on is the store's answers, so it runs once per
    # backend.

    def test_wait_returns_immediately_when_messages_exist(self, store):
        asyncio.run(self._wait_returns_immediately_when_messages_exist(store))

    async def _wait_returns_immediately_when_messages_exist(self, store):
        await store.run_sync(store.create, "s")
        await store.run_sync(store.append, "s", b'{"id": 1}')
        messages, _, _ = await _wait_for_messages(store, "s", "-1", 5.0)
        assert len(messages) == 1

    def test_wait_times_out_empty_when_caught_up(self, store):
        asyncio.run(self._wait_times_out_empty_when_caught_up(store))

    async def _wait_times_out_empty_when_caught_up(self, store):
        await store.run_sync(store.create, "s")
        await store.run_sync(store.append, "s", b'{"id": 1}')
        head = await store.run_sync(store.get_current_offset, "s")
        messages, timed_out, _ = await _wait_for_messages(store, "s", head, 0.15)
        assert messages == []
        assert timed_out is True

    def test_wait_returns_on_a_closed_stream(self, store):
        asyncio.run(self._wait_returns_on_a_closed_stream(store))

    async def _wait_returns_on_a_closed_stream(self, store):
        await store.run_sync(store.create, "s")
        await store.run_sync(store.append, "s", b'{"id": 1}')
        head = await store.run_sync(store.get_current_offset, "s")
        await store.run_sync(store.close_stream, "s")
        messages, _, closed = await _wait_for_messages(store, "s", head, 5.0)
        assert messages == []
        assert closed is True

    def test_wait_wakes_for_an_append_made_while_waiting(self, store):
        asyncio.run(self._wait_wakes_for_an_append_made_while_waiting(store))

    async def _wait_wakes_for_an_append_made_while_waiting(self, store):
        await store.run_sync(store.create, "s")
        head = await store.run_sync(store.get_current_offset, "s")

        async def append_soon():
            await asyncio.sleep(0.1)
            await store.run_sync(store.append, "s", b'{"id": 1}')

        task = asyncio.create_task(append_soon())
        messages, timed_out, _ = await _wait_for_messages(store, "s", head, 5.0)
        await task
        assert timed_out is False
        assert [json.loads(m.data) for m in messages] == [{"id": 1}]

    def test_a_wait_that_returns_messages_extends_the_ttl_window(self, store):
        asyncio.run(self._a_wait_that_returns_messages_extends_the_ttl_window(store))

    async def _a_wait_that_returns_messages_extends_the_ttl_window(self, store):
        """The wait reads with `peek`, which does not touch, so it must touch on
        the way out with messages. Without that, a stream kept alive by
        long-polling readers alone would expire under them."""
        await store.run_sync(store.create, "s", ttl_seconds=1)
        await store.run_sync(store.append, "s", b'{"id": 1}')
        await asyncio.sleep(0.6)
        messages, _, _ = await _wait_for_messages(store, "s", "-1", 5.0)
        assert messages
        await asyncio.sleep(0.6)
        assert await store.run_sync(store.get, "s") is not None, (
            "the wait did not extend the window"
        )

    def test_wait_on_a_missing_stream_raises(self, store):
        asyncio.run(self._wait_on_a_missing_stream_raises(store))

    async def _wait_on_a_missing_stream_raises(self, store):
        with pytest.raises(StreamNotFound):
            await _wait_for_messages(store, "nope", "-1", 0.1)

    # =========================================================================
    # TTL
    # =========================================================================

    def test_an_expired_stream_reads_as_absent(self, store):
        store.create("s", ttl_seconds=0)
        # ttl_seconds=0 expires as soon as any time has passed.
        import time

        time.sleep(0.01)
        assert store.get("s") is None
        assert store.has("s") is False

    def test_an_expired_stream_has_no_current_offset(self, store):
        """Expiry applies to the head report exactly as to every other read."""
        import time

        store.create("s", ttl_seconds=0)
        time.sleep(0.01)
        assert store.get_current_offset("s") is None

    def test_an_expired_stream_refuses_appends(self, store):
        import time

        store.create("s", ttl_seconds=0)
        time.sleep(0.01)
        with pytest.raises(StreamNotFound):
            store.append("s", b'{"id": 1}')

    def test_touch_is_a_no_op_for_a_missing_stream(self, store):
        store.touch("nope")  # must not raise

    # =========================================================================
    # JSON mode
    # =========================================================================

    def test_a_json_array_append_flattens_into_separate_messages(self, store):
        """`[a, b]` is two messages, not one message that is an array.

        The protocol flattens a top-level array one level on append. A store
        that keeps the array whole reads back a different shape and, for the
        durable store, hands a *list* to everything expecting an event object.
        """
        import json

        store.create("s", content_type="application/json")
        store.append("s", b'[{"id": 1}, {"id": 2}]')
        messages, _ = store.read("s")
        assert [json.loads(m.data) for m in messages] == [{"id": 1}, {"id": 2}]

    def test_an_empty_json_array_is_refused_on_append(self, store):
        from rakaia.types import EmptyJsonArray

        store.create("s", content_type="application/json")
        with pytest.raises(EmptyJsonArray):
            store.append("s", b"[]")

    def test_malformed_json_is_refused_before_anything_is_written(self, store):
        from rakaia.types import InvalidJson

        store.create("s", content_type="application/json")
        with pytest.raises(InvalidJson):
            store.append("s", b"{not json")
        messages, _ = store.read("s")
        assert messages == [], "a refused append must not leave a message behind"

    # =========================================================================
    # Content types other than JSON
    # =========================================================================
    #
    # The protocol lets a stream declare any content type; only
    # `application/json` turns on JSON mode. A store that assumes every payload
    # is JSON crashes on the rest — as a 500, since a `json.JSONDecodeError` is
    # not one of the named store failures.

    def test_a_text_stream_round_trips_its_payload(self, store):
        store.create("s", content_type="text/plain")
        store.append("s", b"hello")
        messages, _ = store.read("s")
        assert [m.data for m in messages] == [b"hello"]

    def test_a_text_stream_is_not_reformatted_as_json(self, store):
        """Text that happens to be JSON is still text, byte for byte."""
        store.create("s", content_type="text/plain")
        store.append("s", b'{"a":  1}')
        messages, _ = store.read("s")
        assert [m.data for m in messages] == [b'{"a":  1}']

    def test_a_text_stream_keeps_each_payload_whole(self, store):
        store.create("s", content_type="text/csv")
        store.append("s", b"a,b\n")
        store.append("s", b"c,d\n")
        messages, _ = store.read("s")
        assert [m.data for m in messages] == [b"a,b\n", b"c,d\n"]

    def test_a_binary_payload_round_trips(self, store):
        """Bytes that are not valid UTF-8 must survive too."""
        payload = b"\x89PNG\r\n\x1a\n\xff\xfe"
        store.create("s", content_type="application/octet-stream")
        store.append("s", payload)
        messages, _ = store.read("s")
        assert [m.data for m in messages] == [payload]

    # =========================================================================
    # Paged reads (#289)
    # =========================================================================

    def _five(self, store):
        store.create("s", content_type="application/json")
        for i in range(5):
            store.append("s", json.dumps({"id": i}).encode())

    @staticmethod
    def _ids(messages):
        return [json.loads(m.data)["id"] for m in messages]

    def test_a_page_stops_short_and_says_more_remain(self, store):
        self._five(store)
        page, up_to_date = store.read("s", limit=2)
        assert self._ids(page) == [0, 1]
        assert up_to_date is False

    def test_pages_resume_from_the_last_offset_until_up_to_date(self, store):
        self._five(store)
        seen, offset, up_to_date = [], None, False
        rounds = 0
        while not up_to_date:
            page, up_to_date = store.read("s", offset, limit=2)
            seen += self._ids(page)
            offset = page[-1].offset if page else offset
            rounds += 1
        assert seen == [0, 1, 2, 3, 4]
        assert rounds == 3

    def test_a_page_that_ends_exactly_at_the_tail_is_up_to_date(self, store):
        # The boundary: nothing remains after the last message returned, so
        # this is the final page and must say so -- not send the client back
        # for an empty one.
        self._five(store)
        page, up_to_date = store.read("s", limit=5)
        assert self._ids(page) == [0, 1, 2, 3, 4]
        assert up_to_date is True
        first, _ = store.read("s", limit=3)
        rest, up_to_date = store.read("s", first[-1].offset, limit=2)
        assert self._ids(rest) == [3, 4]
        assert up_to_date is True

    def test_no_limit_is_the_whole_stream(self, store):
        self._five(store)
        messages, up_to_date = store.read("s", limit=None)
        assert self._ids(messages) == [0, 1, 2, 3, 4]
        assert up_to_date is True

    @pytest.mark.parametrize("limit", [0, -1, -2])
    def test_a_limit_below_one_is_refused(self, store, limit):
        self._five(store)
        with pytest.raises(ValueError, match="limit"):
            store.read("s", limit=limit)

    # =========================================================================
    # Offsets
    # =========================================================================

    def test_reading_from_a_foreign_offset_is_refused(self, store):
        """An offset this store did not issue must fail, not resolve to some
        other position.

        The server's syntactic guard cannot tell whose offset a token is — the
        protocol makes them opaque, not uniform (§6). A store that parses one
        leniently silently returns the wrong window: `int("0_5")` is 5 in
        Python, so the in-memory store's compound offset reads as an unrelated
        position rather than an error.
        """
        from rakaia.types import InvalidOffset

        store.create("s", content_type="application/json")
        store.append("s", b'{"id": 1}')
        messages, _ = store.read("s")
        head = messages[-1].offset

        with pytest.raises(InvalidOffset):
            store.read("s", _foreign_offset(head))


def _foreign_offset(own_offset: str) -> str:
    """An offset in the *other* store's format, to hand to this one."""
    return "1_00000000000000000005" if "_" not in own_offset else "5"
