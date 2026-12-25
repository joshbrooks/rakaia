"""How an app passes and reads the fixed choices, as its type checker sees it.

Never run: `just typecheck` checks it. A line marked `pyright: ignore` must be an
error, and stops being accepted as soon as it is not.
"""
# pyright: reportUnnecessaryTypeIgnoreComment=error

from typing import assert_never, assert_type

from rakaia import (
    CollectingExecutor,
    OnDriftPolicy,
    OnErrorPolicy,
    PollStatus,
    StreamStore,
    consume,
    replay,
)

store = StreamStore()

consume(store, "s", print, consumer="c", on_error="skip")
consume(store, "s", print, consumer="c", on_error=OnErrorPolicy.HALT)
consume(store, "s", print, consumer="c", on_error="hault")  # pyright: ignore[reportArgumentType]

replay(store, "s", CollectingExecutor(), on_drift="raise")
replay(store, "s", CollectingExecutor(), on_drift=OnDriftPolicy.WARN)
replay(store, "s", CollectingExecutor(), on_drift="rasie")  # pyright: ignore[reportArgumentType]

result = consume(store, "s", print, consumer="c", on_error="skip")
assert_type(result.status, PollStatus)


def every_status_is_handled(status: PollStatus) -> str:
    match status:
        case PollStatus.FRESH | PollStatus.ADVANCED | PollStatus.CAUGHT_UP:
            return "fine"
        case PollStatus.REWOUND | PollStatus.REPLACED:
            return "rebuild"
        case PollStatus.ABSENT:
            return "nothing there"
        case _:
            assert_never(status)
