"""How an app handles stream positions, as its type checker sees it.

Never run: `just typecheck` checks it. A line marked `pyright: ignore` must be an
error, and stops being accepted as soon as it is not.
"""
# pyright: reportUnnecessaryTypeIgnoreComment=error

from typing import assert_type

from django_rakaia import commit_cursor, load_cursor
from rakaia import (
    InMemoryConsumerCursorStore,
    Offset,
    ReadPage,
    StreamMessage,
    StreamStore,
    consume,
    page_of,
    poll,
)
from rakaia.consumer import ConsumerCursorStore
from rakaia.protocols import CursorStore, ReadableStore, StreamServerStore

store = StreamStore()

page = store.read("s")
assert_type(page, ReadPage[StreamMessage])
messages, up_to_date = page
assert_type(messages[0].offset, Offset)

cursors = InMemoryConsumerCursorStore()
cursors.commit("reporting", "s", messages[0].offset)
cursors.commit(messages[0].offset, "s", "reporting")  # pyright: ignore[reportArgumentType]
commit_cursor("reporting", "s", messages[0].offset)
commit_cursor("reporting", messages[0].offset, "s")  # pyright: ignore[reportArgumentType]

# Text from elsewhere says it is a position; a position still works as text.
text_from_a_request = "0000000000000001"
store.read("s", text_from_a_request)  # pyright: ignore[reportArgumentType]
store.read("s", Offset(text_from_a_request))
kept: str = messages[0].offset

poll(store, "s", load_cursor("reporting", "s"))


def save(cursor: str) -> None: ...


consume(store, "s", print, consumer="c", on_error="skip", commit=save)

assert_type(page_of([1, 2, 3], 2), ReadPage[int])


class StoreFromBefore:
    """A store written before `Offset` and `ReadPage` existed still fits."""

    def read(
        self, path: str, offset: str | None = None
    ) -> tuple[list[StreamMessage], bool]:
        return [], True

    def has(self, path: str) -> bool:
        return True

    def get_current_offset(self, path: str) -> str | None:
        return None


class CursorsFromBefore:
    def load(self, consumer: str, stream_path: str) -> str | None:
        return None

    def commit(self, consumer: str, stream_path: str, offset: str) -> None: ...


def a_server_store_still_returns_a_plain_pair(server: StreamServerStore) -> None:
    assert_type(server.read("s"), tuple[list[StreamMessage], bool])


assert_type(poll(store, "s", None).cursor, Offset | None)
assert_type(
    consume(store, "s", print, consumer="c", on_error="skip").cursor, Offset | None
)

cursors_from_before: ConsumerCursorStore = CursorsFromBefore()
readable: ReadableStore = StoreFromBefore()
with_a_head: CursorStore = StoreFromBefore()
