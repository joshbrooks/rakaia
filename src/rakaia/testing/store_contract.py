"""Shared conformance contract for the framework store surface (`WritableStore`).

Both the in-memory `StreamStore` and the durable `DjangoStreamStore` must satisfy
the create/append/read/has surface that `replay()`, producers, and the
meta-stream registry rely on — so "test on the in-memory store, ship on the
durable store" is safe. Subclass `StoreContract` in each backend's test package
and provide a `store` fixture returning a fresh, empty store. See ADR 0002 / #36.

This module is intentionally not named `test_*`, so pytest does not collect it
directly; only the backend subclasses run it.

Scope note. This file used to declare `create()` conflict detection, stream
close, Stream-Seq and producer fencing "genuine, permanent architectural
divergences, not gaps to close", on the grounds that the durable `Stream` model
had no content_type/ttl/closed columns and never would. That is no longer true:
the durable store now backs a protocol server, so it models all of them, and
both stores are held to them by `rakaia/testing/server_store_contract.py`. They are out
of scope *here* only because they belong to the protocol-server surface
(`StreamServerStore`), not the framework one (`WritableStore`) — a different
contract, not an absent one.

What remains genuinely backend-specific is the offset *format* (compound
`{read_seq}_{byte}` vs zero-padded int) — and, because of it, each store rejects the
other's offsets with `InvalidOffset` rather than resolving them to some
position of its own.

The offset **format** stays backend-specific (the compound `{read_seq}_{byte}` vs
zero-padded int divergence above) — the protocol mandates opacity, not one
format (§6). What *is* now contract, asserted here for both stores, is the
offset **behaviour**: opaque, lexicographically sortable, strictly increasing
per append, and usable as a resume token. See #39.
"""

from __future__ import annotations

import json
from itertools import pairwise

from rakaia.types import AppendOptions

from ._need_pytest import pytest


class StoreContract:
    """Contract every framework store must uphold.

    Subclasses provide::

        @pytest.fixture
        def store(self):
            return MyStore()
    """

    def test_satisfies_store_protocols(self, store):
        from rakaia import CursorStore, ReadableStore, WritableStore

        assert isinstance(store, WritableStore)
        assert isinstance(store, ReadableStore)
        assert isinstance(store, CursorStore)  # get_current_offset (subscribers)

    def test_create_is_idempotent(self, store):
        store.create("s")
        store.create("s")
        assert store.has("s") is True

    def test_create_on_an_existing_stream_preserves_its_messages(self, store):
        """Idempotent means *no-op*, not *reset*.

        `test_create_is_idempotent` only checks the stream still exists, which a
        create-that-truncates would also satisfy. This is the property callers
        rely on when they drop the `has()` guard and call `create()`
        unconditionally: the create-if-missing shorthand is safe only because a
        redundant `create()` cannot destroy a populated stream.
        """
        store.create("s")
        store.append("s", b'{"n": 1}', AppendOptions(label="create"))
        store.append("s", b'{"n": 2}', AppendOptions(label="update"))

        store.create("s")

        messages, _ = store.read("s")
        assert [json.loads(m.data)["n"] for m in messages] == [1, 2]

    def test_create_on_an_existing_stream_does_not_rewind_offsets(self, store):
        """Any offset a caller is already holding stays valid."""
        store.create("s")
        store.append("s", b'{"n": 1}', AppendOptions(label="create"))
        offset_before = store.get_current_offset("s")

        store.create("s")

        assert store.get_current_offset("s") == offset_before

    def test_a_stream_keeps_its_generation_until_it_is_recreated(self, store):
        """The stamp a consumer saves beside its cursor (#350): offsets keep
        rising across a recreate, so only this says "a different stream"."""
        assert store.get_generation("s") is None

        store.create("s")
        first = store.get_generation("s")
        assert first
        store.append("s", b"a")
        store.create("s")  # idempotent: the same stream
        assert store.get_generation("s") == first

        store.delete("s")
        assert store.get_generation("s") is None
        store.create("s")
        assert store.get_generation("s") not in (None, first)

    def test_has_reflects_existence(self, store):
        assert store.has("s") is False
        store.create("s")
        assert store.has("s") is True

    def test_append_requires_existing_stream(self, store):
        # The durable store raises; the contract requires create-before-append.
        with pytest.raises(KeyError):
            store.append("missing", b"{}")

    def test_read_missing_stream_raises(self, store):
        with pytest.raises(KeyError):
            store.read("nope")

    def test_append_then_read_roundtrips_in_order(self, store):
        store.create("s")
        events = [{"id": 1}, {"id": 2}, {"id": 3}]
        for ev in events:
            store.append("s", json.dumps(ev).encode("utf-8"))
        messages, up_to_date = store.read("s")
        assert up_to_date is True
        assert [json.loads(m.data) for m in messages] == events

    def test_partial_read_from_offset(self, store):
        store.create("s")
        for ev in [{"id": 1}, {"id": 2}, {"id": 3}]:
            store.append("s", json.dumps(ev).encode("utf-8"))
        messages, _ = store.read("s")
        rest, _ = store.read("s", offset=messages[0].offset)
        # each store's own offset is portable within that store (ordering semantics)
        assert [json.loads(m.data) for m in rest] == [{"id": 2}, {"id": 3}]

    def test_envelope_label_and_metadata_roundtrip(self, store):
        store.create("s")
        store.append(
            "s",
            b'{"id": 1}',
            AppendOptions(label="update", metadata={"user": 7, "url": "/x"}),
        )
        messages, _ = store.read("s")
        assert messages[-1].label == "update"
        assert messages[-1].metadata == {"user": 7, "url": "/x"}

    def test_raw_append_has_empty_envelope(self, store):
        # A raw append (no options) reads back label="" / metadata=None on both
        # backends, so handlers see a uniform envelope regardless of store.
        store.create("s")
        store.append("s", b'{"id": 1}')
        messages, _ = store.read("s")
        assert messages[-1].label == ""
        assert messages[-1].metadata is None

    def test_message_timestamp_is_float(self, store):
        store.create("s")
        store.append("s", b'{"id": 1}')
        messages, _ = store.read("s")
        assert isinstance(messages[0].timestamp, float)

    def test_event_ts_defaults_to_append_time_when_unset(self, store):
        # With no producer-set logical ts, the envelope ts is populated with the
        # append time — never None after a store append.
        store.create("s")
        store.append("s", b'{"id": 1}')
        messages, _ = store.read("s")
        assert isinstance(messages[0].event_ts, float)
        assert messages[0].event_ts == pytest.approx(messages[0].timestamp)

    def test_event_ts_roundtrips_producer_logical_time(self, store):
        # A producer-set logical ts (e.g. a backfilled historical time) is
        # preserved verbatim and stays distinct from transport time.
        store.create("s")
        logical = 1_600_000_000.5  # well in the past vs append time
        store.append("s", b'{"id": 1}', AppendOptions(event_ts=logical))
        messages, _ = store.read("s")
        assert messages[-1].event_ts == logical
        assert messages[-1].timestamp != logical

    @pytest.fixture
    def clock(self, monkeypatch):
        """A wall clock the test sets by hand, including backwards."""
        now = [2_000_000_000.0]
        monkeypatch.setattr("time.time", lambda: now[0])
        return now

    def test_own_event_ts_never_goes_backwards_when_the_clock_does(self, store, clock):
        # The store's own stamp is `max(last stamp, now)`, so a clock stepped
        # backwards repeats the last time instead of dating a later event
        # before an earlier one. Readers break the tie by offset (#284).
        store.create("s")
        store.append("s", b'{"id": 1}')
        clock[0] -= 100
        store.append("s", b'{"id": 2}')
        clock[0] += 150
        store.append("s", b'{"id": 3}')
        messages, _ = store.read("s")
        assert [m.event_ts for m in messages] == [
            2_000_000_000.0,
            2_000_000_000.0,
            2_000_000_050.0,
        ]

    @pytest.mark.usefixtures("clock")
    def test_a_producer_time_does_not_move_the_store_s_own_stamp(self, store):
        # A producer's time is kept as sent and takes no part in the stamp rule,
        # so a backfill dated far ahead cannot pin every later stamp to it.
        store.create("s")
        store.append("s", b'{"id": 1}', AppendOptions(event_ts=3_000_000_000.0))
        store.append("s", b'{"id": 2}')
        messages, _ = store.read("s")
        assert [m.event_ts for m in messages] == [3_000_000_000.0, 2_000_000_000.0]

    def test_own_event_ts_carries_over_a_delete_and_recreate(self, store, clock):
        # The durable store keeps the last stamp on its offset watermark, which
        # outlives the stream, so a path deleted and created again carries on
        # from it rather than dating its first new event before its last old one.
        store.create("s")
        store.append("s", b'{"id": 1}')
        store.delete("s")
        clock[0] -= 100
        store.create("s")
        store.append("s", b'{"id": 2}')
        messages, _ = store.read("s")
        assert [m.event_ts for m in messages] == [2_000_000_000.0]

    def test_own_event_ts_never_goes_backwards_across_a_batch(self, store, clock):
        # `append_many` stamps through the same rule as `append`.
        store.create("s")
        store.append("s", b'{"id": 1}')
        clock[0] -= 100
        store.append_many("s", [(b'{"id": 2}', None), (b'{"id": 3}', None)])
        messages, _ = store.read("s")
        assert [m.event_ts for m in messages] == [2_000_000_000.0] * 3

    def test_a_producer_time_neither_is_clamped_nor_moves_the_stamp(self, store, clock):
        # Only the store's own stamp is clamped. A producer-set time -- here one
        # far in the past, then one far in the future -- is stored verbatim, and
        # does not drag the stamps after it along with it. The future one comes
        # last, directly before the next stamp: were it recorded as the stream's
        # last stamp, that stamp would be pinned to it.
        store.create("s")
        store.append("s", b'{"id": 1}')
        store.append("s", b'{"id": 2}', AppendOptions(event_ts=1_000_000_000.0))
        store.append("s", b'{"id": 3}', AppendOptions(event_ts=3_000_000_000.0))
        clock[0] += 10
        store.append("s", b'{"id": 4}')
        messages, _ = store.read("s")
        assert [m.event_ts for m in messages] == [
            2_000_000_000.0,
            1_000_000_000.0,
            3_000_000_000.0,
            2_000_000_010.0,
        ]

    def test_offsets_strictly_increase_lexicographically(self, store):
        # The offset contract (protocol §6): successive appends yield offsets that
        # are strictly increasing under plain string (lexicographic) comparison —
        # on both stores, without parsing the offset. This is what lets a consumer
        # order/resume portably.
        store.create("s")
        for ev in [{"id": 1}, {"id": 2}, {"id": 3}]:
            store.append("s", json.dumps(ev).encode("utf-8"))
        offsets = [m.offset for m in store.read("s")[0]]
        assert offsets == sorted(offsets)
        assert len(set(offsets)) == len(offsets)  # no duplicates
        assert all(a < b for a, b in pairwise(offsets))

    def test_offset_is_an_opaque_resume_token(self, store):
        # An offset round-trips as a resume token without any numeric parsing:
        # reading from message[k].offset returns exactly the messages after it.
        store.create("s")
        for ev in [{"id": 1}, {"id": 2}, {"id": 3}, {"id": 4}]:
            store.append("s", json.dumps(ev).encode("utf-8"))
        messages, _ = store.read("s")
        rest, _ = store.read("s", offset=messages[1].offset)
        assert [json.loads(m.data) for m in rest] == [{"id": 3}, {"id": 4}]

    def test_get_current_offset_none_then_advances(self, store):
        assert store.get_current_offset("s") is None
        store.create("s")
        before = store.get_current_offset("s")
        store.append("s", b'{"id": 1}')
        after = store.get_current_offset("s")
        assert after is not None and after != before

    def test_append_many_matches_append_loop(self, store):
        # append_many([...]) produces the same read-back stream state as calling
        # append once per item — same data, order, envelope (label/metadata/
        # event_ts), and strictly-increasing offsets — on every backend. Result
        # object types differ per backend (AppendResult vs StreamEntry), so the
        # contract asserts read-back state, not the return values.
        batch = [
            (b'{"id": 1}', None),
            (b'{"id": 2}', AppendOptions(label="update", metadata={"user": 7})),
            (b'{"id": 3}', AppendOptions(event_ts=1_600_000_000.5)),
        ]

        store.create("loop")
        for data, options in batch:
            store.append("loop", data, options)

        store.create("bulk")
        store.append_many("bulk", batch)

        loop_msgs, _ = store.read("loop")
        bulk_msgs, _ = store.read("bulk")
        assert len(bulk_msgs) == len(loop_msgs) == 3
        for loop_m, bulk_m in zip(loop_msgs, bulk_msgs, strict=True):
            assert json.loads(bulk_m.data) == json.loads(loop_m.data)
            assert bulk_m.label == loop_m.label
            assert bulk_m.metadata == loop_m.metadata
        # A producer-set event_ts round-trips verbatim; an unset one defaults to
        # each store's own append time (so it differs between the two runs by
        # design) — assert it's populated as a float rather than equal.
        assert bulk_msgs[2].event_ts == 1_600_000_000.5
        assert isinstance(bulk_msgs[0].event_ts, float)
        offsets = [m.offset for m in bulk_msgs]
        assert all(a < b for a, b in pairwise(offsets))

    def test_append_many_empty_is_noop(self, store):
        store.create("s")
        assert store.append_many("s", []) == []
        messages, _ = store.read("s")
        assert messages == []

    # -- tags and correlation id ----------------------------------------------
    #
    # The producer's own words about an event: tags to find it by, and the
    # business correlation (an incident, an import) it belongs to. Every store
    # hands both back on read, so code written against the in-memory store sees
    # what the durable one stores.

    #: Whether `AppendResult.event_id` names a stored event row.
    records_event_ids = False

    def test_tags_come_back_sorted_without_duplicates(self, store):
        store.create("s")
        store.append("s", b'{"a": 1}', AppendOptions(tags=("loss", "audit", "loss")))

        (message,), _ = store.read("s")

        assert message.tags == ("audit", "loss")

    def test_an_untagged_append_reads_back_with_no_tags(self, store):
        store.create("s")
        store.append("s", b'{"a": 1}')

        (message,), _ = store.read("s")

        assert message.tags == ()
        assert message.correlation_id is None

    def test_an_explicit_correlation_id_is_recorded(self, store):
        store.create("s")
        store.append("s", b'{"a": 1}', AppendOptions(correlation_id="INC-7"))

        (message,), _ = store.read("s")

        assert message.correlation_id == "INC-7"

    def test_the_ambient_correlation_is_used_when_none_is_given(self, store):
        from rakaia.context import provenance

        store.create("s")
        with provenance(correlation="INC-8"):
            store.append("s", b'{"a": 1}')
            store.append("s", b'{"a": 2}', AppendOptions(correlation_id="INC-9"))

        first, second = store.read("s")[0]

        assert first.correlation_id == "INC-8"
        assert second.correlation_id == "INC-9"  # explicit wins over ambient

    def test_append_many_takes_the_ambient_correlation_too(self, store):
        from rakaia.context import provenance

        store.create("s")
        with provenance(correlation="INC-10"):
            store.append_many("s", [(b'{"a": 1}', None)])

        (message,), _ = store.read("s")

        assert message.correlation_id == "INC-10"

    def test_append_many_keeps_each_items_own_tags(self, store):
        store.create("s")
        store.append_many(
            "s",
            [
                (b'{"a": 1}', AppendOptions(tags=("x",), correlation_id="c1")),
                (b'{"a": 2}', AppendOptions()),
                (b'{"a": 3}', AppendOptions(tags=("y", "x"))),
            ],
        )

        messages, _ = store.read("s")

        assert [(m.tags, m.correlation_id) for m in messages] == [
            (("x",), "c1"),
            ((), None),
            (("x", "y"), None),
        ]

    def test_the_append_result_carries_the_tags_it_wrote(self, store):
        store.create("s")
        result = store.append("s", b'{"a": 1}', AppendOptions(tags=("b", "a")))

        assert result.message.tags == ("a", "b")

    def test_event_id(self, store):
        store.create("s")
        first = store.append("s", b'{"a": 1}')
        (second,) = store.append_many("s", [(b'{"a": 2}', None)])

        if self.records_event_ids:
            assert isinstance(first.event_id, int)
            assert isinstance(second.event_id, int)
            assert second.event_id != first.event_id
        else:
            assert first.event_id is None
            assert second.event_id is None

    @pytest.mark.parametrize(
        "options",
        [
            {"tags": ("",)},
            {"tags": ("x" * 101,)},
            {"tags": "a-string"},
            {"tags": ("a\x00b",)},
            {"tags": ("a\ud800b",)},
            {"correlation_id": ""},
            {"correlation_id": "x" * 129},
            {"correlation_id": "a\x00b"},
            {"correlation_id": "a\ud800b"},
        ],
    )
    def test_a_bad_tag_or_correlation_id_is_refused_before_writing(
        self, store, options
    ):
        store.create("s")

        with pytest.raises(ValueError):
            store.append("s", b'{"a": 1}', AppendOptions(**options))

        assert store.read("s")[0] == []

    @pytest.mark.parametrize(
        ("field", "value"), [("tags", ["ok", ""]), ("correlation_id", "x" * 129)]
    )
    def test_a_value_set_after_the_options_were_built_is_still_refused(
        self, store, field, value
    ):
        """The options check their fields when built, and a caller can set one
        afterwards; the store checks again, so that cannot reach the log."""
        options = AppendOptions()
        setattr(options, field, value)
        store.create("s")

        with pytest.raises(ValueError):
            store.append("s", b'{"a": 1}', options)

        assert store.read("s")[0] == []

    def test_one_bad_item_refuses_the_whole_batch(self, store):
        bad = AppendOptions()
        bad.correlation_id = "x" * 129
        store.create("s")

        with pytest.raises(ValueError):
            store.append_many(
                "s", [(b'{"a": 1}', AppendOptions(tags=("ok",))), (b'{"a": 2}', bad)]
            )

        assert store.read("s")[0] == []

    def test_append_many_returns_each_items_tags(self, store):
        store.create("s")
        first, second = store.append_many(
            "s",
            [
                (b'{"a": 1}', AppendOptions(tags=("b", "a"))),
                (b'{"a": 2}', AppendOptions(correlation_id="c")),
            ],
        )

        assert (first.message.tags, first.message.correlation_id) == (("a", "b"), None)
        assert (second.message.tags, second.message.correlation_id) == ((), "c")
