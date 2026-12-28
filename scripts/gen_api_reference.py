"""Generate `docs/api-reference.md` from what the packages actually export.

A hand-written list of 130-odd names goes stale the first time someone adds one.
This reads `rakaia.__all__` and `django_rakaia.__all__` at runtime, so the
reference cannot drift from the code — the worst it can do is be regenerated.

Run it with `just api-reference` (or `uv run python scripts/gen_api_reference.py`)
and commit the result. CI checks the committed file is up to date.

Grouping is the one editorial choice here: `GROUPS` below assigns names to
sections by hand, because the module a name happens to live in is an
implementation detail the public API deliberately does not promise. Anything
unassigned makes the script exit non-zero, naming it, so it cannot go unfiled.
"""

from __future__ import annotations

import inspect
import os
import pathlib
import re
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "src"))
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "tests.test_django_rakaia.settings")
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))

import django

django.setup()

import django_rakaia  # noqa: E402
import rakaia  # noqa: E402

TARGET = pathlib.Path(__file__).resolve().parent.parent / "docs" / "api-reference.md"

GROUPS: dict[str, tuple[str, ...]] = {
    "Running a server": (
        "app",
        "create_app",
        "get_asgi_app",
        "ServerOptions",
        "get_store",
        "reset_store_cache",
    ),
    "Reading and writing streams": (
        "Stream",
        "StreamStore",
        "StampedOffsetStore",
        "JsonlStreamStore",
        "SegmentSizeMismatch",
        "DjangoStreamStore",
        "ReadableStore",
        "WritableStore",
        "StreamServerStore",
        "TaggedReads",
        "ReportsCreated",
        "ReportsGeneration",
        "ReportsSeq",
        "AdoptsGeneration",
        "ListsStreams",
        "append_event",
        "append_if_changed",
        "seed_stream",
        "migrate_stream",
        "migrate_all",
        "Migration",
        "create_stream_event",
        "AppendOptions",
        "AppendResult",
        "CloseResult",
        "ClosedBy",
        "StreamMessage",
        "Offset",
        "ReadPage",
        "ChangeLabel",
        "Envelope",
        "EnvelopeMetadata",
        "Poll",
        "PollStatus",
        "poll",
        "poll_consumer",
    ),
    "Rebuilding tables (replay)": (
        "replay",
        "replay_messages",
        "replay_stream",
        "append_and_project",
        "merge_replay",
        "ReplayResult",
        "DriftLedger",
        "ImpureHandlerError",
        "ImpureHandlerWarning",
        "UndeclaredTableWarning",
        "PipelineStep",
        "check_order",
        "OrderReport",
        "OrderFinding",
        "FindingKind",
        "fold_events",
        "project_latest",
    ),
    "Describing changes (effects)": (
        "Effect",
        "AnyEffect",
        "HandlerResult",
        "Upsert",
        "Update",
        "Delete",
        "Retire",
        "Exclude",
        "RowEffect",
        "ExternalEffect",
        "Ref",
        "RefResolver",
        "UnresolvedRefError",
        "Transition",
        "TouchedSubject",
    ),
    "Registering rules (handlers, reducers, upcasters)": (
        "register_handler",
        "register_reducer",
        "register_simple",
        "register_upcaster",
        "upcast",
        "HandlerRegistry",
        "UpcasterRegistry",
        "HandlerVersion",
        "ReducerVersion",
        "UpcasterVersion",
        "get_default_registry",
        "get_default_upcaster_registry",
        "reset_default_registries",
        "check_disjoint_defaults",
    ),
    "Applying changes (executors and readers)": (
        "Executor",
        "CollectingExecutor",
        "RecordingExecutor",
        "DjangoExecutor",
        "InMemoryProjections",
        "SqliteExecutor",
        "ProjectionReader",
        "SqliteProjectionReader",
        "DjangoProjectionReader",
        "PreloadedProjectionReader",
        "ModelStreamReader",
    ),
    "Writing your own store or executor": (
        "plan_appends",
        "asks_for_count",
        "plan_initial_write",
        "StreamFacts",
        "AppendPlan",
        "AppendVerdict",
        "PlannedWrite",
        "page_of",
        "check_page_size",
        "check_tagged_read",
        "pick_tagged",
        "decide_create",
        "decide_close",
        "CloseVerdict",
        "StreamConfig",
        "check_expiry_allowed",
        "is_expired",
        "reported_expiry",
        "check_delete",
        "check_protocol_delete",
        "is_producer_state_expired",
        "own_stamp",
        "clean_tags",
        "MAX_TAG_LENGTH",
        "MAX_CORRELATION_ID_LENGTH",
        "outcome_order",
        "apply_effects",
        "RowAccessor",
        "UpsertOutcome",
        "ApplyReport",
        "OnDriftPolicy",
    ),
    "Rehearsing a rebuild safely": (
        "rebuild_and_verify",
        "GuardNotArmed",
        "ScratchAliasNotEmpty",
        "deny_database_access",
        "assert_no_live_writes",
        "AmbientDatabaseAccess",
        "LiveWriteLeaked",
        "diff_effects_against_rows",
        "DiffReport",
        "RowDiff",
        "FieldDiff",
        "snapshots_equal",
        "GREEN",
        "RED",
        "VACUOUS",
        "VacuousVerification",
        "VerificationError",
        "PreloadMismatch",
    ),
    "Checking a stream against its table": (
        "stream_coverage",
        "StreamCoverage",
    ),
    "Audit trails and provenance": (
        "provenance",
        "get_provenance",
        "ProvenanceMiddleware",
        "envelope_actor",
        "label_marker",
        "materialize_history",
        "history_effects",
        "ENVELOPE_TS",
    ),
    "Keeping child rows in step": (
        "reconcile_children",
        "reconcile_tree",
        "reconcile_aggregate",
        "reconcile_by_key",
    ),
    "Consumer cursors": (
        "CursorStore",
        "CursorOptions",
        "calculate_cursor",
        "generate_response_cursor",
        "commit_cursor",
        "load_cursor",
    ),
    "Consuming, and what happened to an event": (
        "Consumer",
        "django_consumer",
        "DjangoConsumer",
        "ConsumerCursorStore",
        "KeepsGeneration",
        "InMemoryConsumerCursorStore",
        "DjangoConsumerCursorStore",
        "CallerTransactionOpen",
        "CursorMovedBackwards",
        "consume",
        "Consumed",
        "OnErrorPolicy",
        "Outcome",
        "OutcomeStatus",
        "Stage",
        "OutcomeStore",
        "InMemoryOutcomeStore",
        "JsonlOutcomeStore",
        "DjangoOutcomeStore",
        "encode_outcome",
        "decode_outcome",
    ),
    "Producer fencing": (
        "ProducerState",
        "ProducerAccepted",
        "ProducerDuplicate",
        "ProducerStaleEpoch",
        "ProducerSequenceGap",
        "ProducerInvalidEpochSeq",
        "ProducerStreamClosed",
        "ProducerValidationResult",
    ),
    "Django model integration": (
        "stream_model",
        "AddEventDataIndex",
        "register_stream_event_admin",
        "canonical_value",
        "DEFAULT_NORMALIZERS",
        "Normalizer",
    ),
    "Constants": (
        "__version__",
        "REASON_CODES",
        "UNHANDLED",
        "EXCEPTION_TYPE_KEY",
        "HANDLERS_META_STREAM",
        "REDUCERS_META_STREAM",
        "UPCASTERS_META_STREAM",
        "SCRATCH_PATH",
    ),
    "Errors": (
        "RakaiaError",
        "StreamError",
        "StreamNotFound",
        "SequenceConflict",
        "ExpectedCountMismatch",
        "ContentTypeMismatch",
        "InvalidJson",
        "InvalidOffset",
        "OffsetGone",
        "ForeignOffset",
        "EmptyJsonArray",
        "ExpiryNotAllowed",
        "DeleteNotAllowed",
        "SpareKeys",
        "StreamClosed",
        "StreamConfigConflict",
        "HandlerDriftError",
        "HandlerGapError",
        "HandlerOverlapError",
        "EffectCollisionError",
        "DuplicateProducesError",
        "UpcasterChainError",
        "UpcasterConflictError",
        "MissingReaderError",
        "UndecodableEventError",
        "PayloadMismatchError",
        "decode_payload",
        "encode_payload",
        "MergeKeyError",
    ),
}

INTRO = """---
icon: lucide/list
---

# Python API reference

Every name the two packages export, with its signature. This page is generated
from `rakaia.__all__` and `django_rakaia.__all__`, so it lists exactly what is
importable and nothing else.

For *what these names promise* — which are stable, which may change, and how to
pin a version — see [the public API](public-api.md). This page is the index; that
page is the contract.

!!! note "Generated file"

    Do not edit by hand. Run `just api-reference` and commit the result.

"""


def signature_of(obj: object) -> str:
    if not (inspect.isfunction(obj) or inspect.isclass(obj) or inspect.ismethod(obj)):
        return ""  # constants have no signature; str/tuple instances would report their type's
    try:
        sig = str(inspect.signature(obj))  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return ""
    # Default values that repr as `<function f at 0x7f…>` embed a memory address,
    # which changes every run and would churn the committed diff for no reason.
    return re.sub(r" at 0x[0-9a-f]+", "", sig)


def summary_of(obj: object) -> str:
    doc = inspect.getdoc(obj)
    if not doc:
        return ""
    # `inspect.getdoc` falls back to the *type's* docstring for instances, so a
    # module-level `FOO: str = "…"` would otherwise be documented as `str(...)`.
    is_callable = (
        inspect.isfunction(obj) or inspect.isclass(obj) or inspect.ismethod(obj)
    )
    if not is_callable and doc == inspect.getdoc(type(obj)):
        return ""
    first = doc.strip().split("\n\n")[0].replace("\n", " ").strip()
    return first if len(first) < 200 else first[:197].rsplit(" ", 1)[0] + "…"


def main() -> int:
    home: dict[str, list[str]] = {}
    for pkg_name, pkg in (("rakaia", rakaia), ("django_rakaia", django_rakaia)):
        for name in pkg.__all__:
            home.setdefault(name, []).append(pkg_name)

    grouped = {n for names in GROUPS.values() for n in names}
    ungrouped = sorted(n for n in home if n not in grouped)

    if ungrouped:
        print(
            f"exported but not in GROUPS in {pathlib.Path(__file__).name}: "
            f"{', '.join(ungrouped)}. Add each to a section.",
            file=sys.stderr,
        )
        return 1

    out = [INTRO]
    sections = list(GROUPS.items())

    for title, names in sections:
        present = [n for n in names if n in home]
        if not present:
            continue
        out.append(f"## {title}\n")
        out.append("| Name | Import from | Signature | What it does |")
        out.append("|---|---|---|---|")
        for name in present:
            pkgs = home[name]
            obj = getattr(rakaia if "rakaia" in pkgs else django_rakaia, name)
            imports = " / ".join(f"`{p}`" for p in pkgs)
            sig = signature_of(obj).replace("|", "\\|")
            sig = f"`{sig}`" if sig else "—"
            summary = summary_of(obj).replace("|", "\\|") or "—"
            out.append(f"| `{name}` | {imports} | {sig} | {summary} |")
        out.append("")

    missing = sorted(
        n
        for n in home
        if not summary_of(getattr(rakaia if "rakaia" in home[n] else django_rakaia, n))
    )
    out.append("---\n")
    out.append("## Appendix — coverage\n")
    out.append(
        f"{len(home)} exported names across {len(sections)} sections. "
        f"{len(home) - len(missing)} carry a docstring; {len(missing)} do not "
        "and show `—` above.\n"
    )
    if missing:
        out.append("Undocumented: " + ", ".join(f"`{n}`" for n in missing) + ".\n")

    TARGET.write_text("\n".join(out))
    print(f"wrote {TARGET} — {len(home)} names")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
