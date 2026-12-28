"""The public surface is pinned, so changing it is a decision rather than a diff.

`docs/public-api.md` promises that Tier 1 — the names in `rakaia.__all__` and
`django_rakaia.__all__` — does not change without a major bump and an
`UPGRADING.md` entry. A promise nothing checks is a promise that gets broken by
an unrelated refactor, so the full list is written out below.

**When this test fails, that is the test working.** Adding a name is fine: add it
here too. Removing or renaming one is a breaking change — do it deliberately,
with the changelog and upgrade note that go with it.
"""

from __future__ import annotations

import pytest

import rakaia

RAKAIA_PUBLIC = {
    # app factory
    "app",
    "create_app",
    # store
    "StreamStore",
    "StampedOffsetStore",
    "JsonlStreamStore",
    "SegmentSizeMismatch",
    "seed_stream",
    # moving a log between backends
    "Migration",
    "migrate_all",
    "migrate_stream",
    # extension protocols
    "CursorStore",
    "ProjectionReader",
    "ReadableStore",
    "StreamServerStore",
    "TaggedReads",
    "ReportsCreated",
    "ReportsGeneration",
    "ReportsSeq",
    "AdoptsGeneration",
    "ListsStreams",
    "WritableStore",
    # envelope / provenance
    "append_if_changed",
    "envelope_actor",
    "get_provenance",
    "history_effects",
    "label_marker",
    "provenance",
    "snapshots_equal",
    # options
    "CursorOptions",
    "ServerOptions",
    # types
    "AppendOptions",
    "AppendResult",
    "ChangeLabel",
    "Envelope",
    "EnvelopeMetadata",
    "ClosedBy",
    "CloseResult",
    "ProducerState",
    "Stream",
    "StreamMessage",
    "Offset",
    "ReadPage",
    # producer validation
    "ProducerAccepted",
    "ProducerDuplicate",
    "ProducerInvalidEpochSeq",
    "ProducerSequenceGap",
    "ProducerStaleEpoch",
    "ProducerStreamClosed",
    "ProducerValidationResult",
    # named store failures
    "ContentTypeMismatch",
    "DeleteNotAllowed",
    "EmptyJsonArray",
    "ExpiryNotAllowed",
    "InvalidJson",
    "ForeignOffset",
    "InvalidOffset",
    "OffsetGone",
    "SequenceConflict",
    "ExpectedCountMismatch",
    "StreamClosed",
    "StreamConfigConflict",
    "StreamError",
    "StreamNotFound",
    # cursors
    "calculate_cursor",
    "generate_response_cursor",
    # effects
    "CollectingExecutor",
    "InMemoryProjections",
    "RecordingExecutor",
    "SqliteExecutor",
    "SqliteProjectionReader",
    "DuplicateProducesError",
    "Effect",
    "AnyEffect",
    "HandlerResult",
    "RowEffect",
    "Upsert",
    "Update",
    "Delete",
    "Retire",
    "ExternalEffect",
    "Exclude",
    "SpareKeys",
    "Transition",
    "EffectCollisionError",
    "Executor",
    "Ref",
    "RefResolver",
    "UnresolvedRefError",
    "check_disjoint_defaults",
    # projections
    "project_latest",
    "reconcile_aggregate",
    "reconcile_by_key",
    "reconcile_children",
    "reconcile_tree",
    # registry
    "HANDLERS_META_STREAM",
    "REDUCERS_META_STREAM",
    "UPCASTERS_META_STREAM",
    "DriftLedger",
    "ImpureHandlerError",
    "ImpureHandlerWarning",
    "UndeclaredTableWarning",
    "PipelineStep",
    "check_order",
    "OrderReport",
    "OrderFinding",
    "FindingKind",
    "HandlerDriftError",
    "HandlerGapError",
    "HandlerOverlapError",
    "HandlerRegistry",
    "HandlerVersion",
    "ReducerVersion",
    "UpcasterChainError",
    "UpcasterConflictError",
    "UpcasterRegistry",
    "UpcasterVersion",
    "get_default_registry",
    "get_default_upcaster_registry",
    "register_handler",
    "register_reducer",
    "register_simple",
    "register_upcaster",
    "reset_default_registries",
    "upcast",
    # replay
    "ENVELOPE_TS",
    "ReplayResult",
    "TouchedSubject",
    "merge_replay",
    "replay",
    "replay_messages",
    # what the apply path raises, and the codes an outcome records for it
    "EXCEPTION_TYPE_KEY",
    "MergeKeyError",
    "MissingReaderError",
    "REASON_CODES",
    "RakaiaError",
    "UNHANDLED",
    "UndecodableEventError",
    "PayloadMismatchError",
    "decode_payload",
    "encode_payload",
    # subscriptions
    "Poll",
    "PollStatus",
    "poll",
    # the consume loop, and what it records about an event it could not apply
    "Consumed",
    "InMemoryOutcomeStore",
    "JsonlOutcomeStore",
    "OnErrorPolicy",
    "Outcome",
    "OutcomeStatus",
    "OutcomeStore",
    "Stage",
    "consume",
    # the consumer that holds the loop's wiring so recording cannot be omitted
    "Consumer",
    "ConsumerCursorStore",
    "KeepsGeneration",
    "InMemoryConsumerCursorStore",
    "decode_outcome",
    "encode_outcome",
    # what a store or executor written outside this repo is built from (#363)
    "AppendPlan",
    "AppendVerdict",
    "ApplyReport",
    "OnDriftPolicy",
    "PlannedWrite",
    "RowAccessor",
    "StreamFacts",
    "UpsertOutcome",
    "apply_effects",
    "check_page_size",
    "check_tagged_read",
    "page_of",
    "pick_tagged",
    "plan_appends",
    "asks_for_count",
    "plan_initial_write",
    "CloseVerdict",
    "MAX_CORRELATION_ID_LENGTH",
    "MAX_TAG_LENGTH",
    "StreamConfig",
    "check_delete",
    "check_expiry_allowed",
    "check_protocol_delete",
    "clean_tags",
    "decide_close",
    "decide_create",
    "is_expired",
    "is_producer_state_expired",
    "outcome_order",
    "own_stamp",
    "reported_expiry",
    # version
    "__version__",
}

DJANGO_RAKAIA_PUBLIC = {
    "AmbientDatabaseAccess",
    "DEFAULT_NORMALIZERS",
    "DiffReport",
    "DjangoExecutor",
    "DjangoProjectionReader",
    "DjangoStreamStore",
    "FieldDiff",
    "GREEN",
    "LiveWriteLeaked",
    "ModelStreamReader",
    # Added when `DjangoExecutor` gained `normalizers=` (#160): both public entry
    # points taking a normalizer sequence needed the element type to be nameable
    # without importing a submodule.
    "Normalizer",
    "PreloadedProjectionReader",
    # Added with `diff_effects_against_rows(preload=True)` (#190): the diff
    # refuses a hand-built preloaded reader that covers a different batch, and a
    # consumer catching that needs to name the error without a submodule import.
    "PreloadMismatch",
    "GuardNotArmed",
    "ProvenanceMiddleware",
    "RED",
    "RowDiff",
    "SCRATCH_PATH",
    "ScratchAliasNotEmpty",
    "VACUOUS",
    "VacuousVerification",
    "VerificationError",
    "append_event",
    "assert_no_live_writes",
    "canonical_value",
    "DjangoOutcomeStore",
    "CallerTransactionOpen",
    "CursorMovedBackwards",
    "DjangoConsumer",
    "DjangoConsumerCursorStore",
    "django_consumer",
    "commit_cursor",
    "create_stream_event",
    "deny_database_access",
    "diff_effects_against_rows",
    "fold_events",
    "get_asgi_app",
    "get_store",
    "load_cursor",
    "materialize_history",
    "poll_consumer",
    "rebuild_and_verify",
    "reset_store_cache",
    "register_stream_event_admin",
    "replay_stream",
    "append_and_project",
    "stream_model",
    # A migration step that indexes a key inside event data.
    "AddEventDataIndex",
    # Added with the stream-coverage check (#285).
    "stream_coverage",
    "StreamCoverage",
}


class TestRakaiaSurface:
    def test_all_is_exactly_the_pinned_set(self):
        assert set(rakaia.__all__) == RAKAIA_PUBLIC

    def test_every_exported_name_resolves(self):
        """`__all__` listing a name that isn't there breaks `import *` and every
        documentation example that uses it."""
        for name in rakaia.__all__:
            assert hasattr(rakaia, name), f"rakaia.__all__ lists missing {name!r}"

    def test_no_private_name_is_exported(self):
        assert [n for n in rakaia.__all__ if n.startswith("_")] == ["__version__"]


class TestTheLazyRootResolvesOnce:
    """`__getattr__` caches into `globals()`, and that caching is the contract.

    Deleting the cache line left the whole suite green while making every
    `rakaia.app` access mint a fresh app and a fresh `StreamStore` — so the
    property the module root is *for* had no test at all. These are those tests.
    """

    def test_a_resolved_name_becomes_a_real_module_attribute(self):
        """The cache is what makes the *second* access free, and identity alone
        cannot see it.

        `rakaia.StreamStore is rakaia.StreamStore` passes with the caching line
        deleted — re-resolving imports an already-imported module and returns
        the same class object, so the assertion is satisfied by `importlib`
        being idempotent rather than by anything this module does. What the
        cache actually promises is that the name stops going through
        `__getattr__` at all, which is visible in the module dict and nowhere
        else.

        A subprocess because the check is about the transition from absent to
        present, and any earlier test in the session may already have resolved
        the name.
        """
        import subprocess
        import sys
        import textwrap

        program = textwrap.dedent("""
            import rakaia
            print("before" if "StreamStore" not in vars(rakaia) else "PRESENT")
            rakaia.StreamStore
            print("after" if "StreamStore" in vars(rakaia) else "MISSING")
        """)
        result = subprocess.run(
            [sys.executable, "-c", program], capture_output=True, text=True, timeout=60
        )

        assert result.returncode == 0, result.stderr
        assert result.stdout.split() == ["before", "after"], result.stdout

    def test_a_resolved_name_is_the_submodule_s_own_object(self):
        """Lazy resolution must hand back the real thing, not a copy or proxy."""
        from rakaia import store

        assert rakaia.StreamStore is store.StreamStore

    def test_the_app_is_built_once(self):
        assert rakaia.app is rakaia.app

    def test_the_app_is_built_once_under_concurrent_first_touch(self):
        """The regression this guards is invisible after the first access.

        `app` is *constructed*, not imported, so before the lock every thread
        that raced past the cache check built its own — 16 threads gave 16
        stores, 15 of them orphaned and holding their own log. The eager
        `app = create_app()` this replaced was serialised by the import lock, so
        this asserts a property that used to come for free.

        A fresh interpreter per run, because `app` is cached after first touch
        and the race exists only on the way in.
        """
        import subprocess
        import sys
        import textwrap

        program = textwrap.dedent("""
            import threading
            import rakaia

            start = threading.Barrier(16)
            seen = []

            def touch():
                start.wait()
                seen.append(id(rakaia.app))

            threads = [threading.Thread(target=touch) for _ in range(16)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            print(len(set(seen)))
        """)
        result = subprocess.run(
            [sys.executable, "-c", program], capture_output=True, text=True, timeout=60
        )

        assert result.returncode == 0, result.stderr
        assert result.stdout.strip() == "1", (
            f"16 threads saw {result.stdout.strip()} distinct apps; each extra "
            "one is an orphaned StreamStore holding its own log"
        )


class TestTheLazyRootRefusesWhatItDoesNotExport:
    """A module `__getattr__` that returns instead of raising makes `hasattr`
    unconditionally true, which is worse than a missing name — it turns a typo
    into `None` at the call site rather than an error at the import."""

    def test_an_unknown_name_raises(self):
        with pytest.raises(AttributeError):
            rakaia.not_a_real_export  # noqa: B018

    def test_the_error_names_the_module_and_the_attribute(self):
        with pytest.raises(AttributeError) as exc:
            rakaia.not_a_real_export  # noqa: B018

        assert "rakaia" in str(exc.value)
        assert "not_a_real_export" in str(exc.value)

    def test_hasattr_is_false_for_a_name_that_is_not_exported(self):
        assert not hasattr(rakaia, "not_a_real_export")

    # Deliberately not asserted: that an unexported *submodule* — `read_decision`
    # and friends — is unreachable as `rakaia.<name>`. It is reachable, once
    # anything in the process has imported it, because the import system binds a
    # submodule onto its parent package. That is ordinary Python and is true of
    # the eager version too (checked on both), so an assertion here would pin
    # import order rather than this module's surface, and would pass or fail
    # depending on what else the test session had touched.


def _package_tree(package: str):
    import ast
    import importlib.util
    import pathlib

    spec = importlib.util.find_spec(package)
    assert spec is not None and spec.origin is not None
    return ast.parse(pathlib.Path(spec.origin).read_text())


def _type_checking_imports(package: str) -> set[str]:
    import ast

    for node in ast.walk(_package_tree(package)):
        is_guard = (
            isinstance(node, ast.If)
            and isinstance(node.test, ast.Name)
            and node.test.id == "TYPE_CHECKING"
        )
        if not is_guard:
            continue
        return {
            alias.asname or alias.name
            for child in ast.walk(node)
            if isinstance(child, ast.ImportFrom)
            for alias in child.names
        }
    raise AssertionError(f"no `if TYPE_CHECKING:` block in {package}/__init__.py")


def _exports(package: str) -> dict[str, str]:
    import importlib

    return importlib.import_module(package)._EXPORTS


@pytest.mark.parametrize("package", ["rakaia", "django_rakaia"])
class TestAllIsWrittenOutForTypeCheckers:
    """A type checker reads `__init__.py` without running it, and believes a
    name is public only if a literal `__all__` lists it. Rakaia 0.7.0 built
    `__all__` from `_EXPORTS` at runtime, which was correct for `import *` and
    invisible to every checker: pyright before 1.1.410 and `mypy --strict`
    rejected every `from rakaia import X` a consumer wrote.

    Checked here by reading the file, because importing the package runs the
    comprehension and so cannot tell the two apart.
    """

    def test_all_is_one_literal_list_of_strings(self, package):
        import ast

        assignments = [
            node
            for node in _package_tree(package).body
            if isinstance(node, (ast.Assign, ast.AugAssign, ast.AnnAssign))
            and any(
                isinstance(t, ast.Name) and t.id == "__all__"
                for t in (
                    node.targets if isinstance(node, ast.Assign) else [node.target]
                )
            )
        ]
        assert len(assignments) == 1, "assign `__all__` exactly once"
        value = assignments[0].value
        assert isinstance(value, ast.List) and all(
            isinstance(e, ast.Constant) and isinstance(e.value, str) for e in value.elts
        ), f"{package}.__all__ must be written out as a list of names"

    def test_all_lists_exactly_what_the_runtime_resolves(self, package):
        import importlib

        computed = {"app", "__version__"} if package == "rakaia" else set()

        assert set(importlib.import_module(package).__all__) == (
            set(_exports(package)) | computed
        )


@pytest.mark.parametrize("package", ["rakaia", "django_rakaia"])
class TestTheLazyRootAndItsTypeCheckingBlockAgree:
    """The package root resolves exports lazily, so it carries the same list
    twice: `_EXPORTS`, which the runtime uses, and a `TYPE_CHECKING` block, which
    is the only thing pyright can follow. Two lists drift.

    Drift here is silent in the worst way. A name missing from the block still
    *works* — `__getattr__` returns it — but pyright types it as `Any`, so every
    annotation checked against it stops being checked and nothing goes red.
    """

    def test_the_block_covers_every_lazily_resolved_name(self, package):
        lazily_resolved = set(_exports(package))

        missing = lazily_resolved - _type_checking_imports(package)

        assert not missing, (
            f"in `_EXPORTS` but not the TYPE_CHECKING block: {sorted(missing)}. "
            "These still import at runtime, and pyright silently types them "
            "`Any` — add them to the block."
        )

    def test_the_block_imports_each_name_from_the_module_exports_names(self, package):
        import ast

        from_block: dict[str, str] = {}
        for node in ast.walk(_package_tree(package)):
            if isinstance(node, ast.If) and getattr(node.test, "id", "") == (
                "TYPE_CHECKING"
            ):
                for child in ast.walk(node):
                    if isinstance(child, ast.ImportFrom):
                        for alias in child.names:
                            from_block[alias.name] = f"{package}.{child.module}"

        wrong = {
            name: (from_block[name], module)
            for name, module in _exports(package).items()
            if from_block.get(name) != module
        }
        assert not wrong, f"name: (type checkers see, runtime resolves): {wrong}"

    def test_the_block_imports_nothing_that_is_not_exported(self, package):
        extra = _type_checking_imports(package) - set(_exports(package))

        assert not extra, (
            f"imported for type checkers but not exported: {sorted(extra)}."
        )


class TestDjangoRakaiaSurface:
    def test_all_is_exactly_the_pinned_set(self):
        import django_rakaia

        assert set(django_rakaia.__all__) == DJANGO_RAKAIA_PUBLIC

    def test_every_exported_name_resolves(self):
        import django_rakaia

        for name in django_rakaia.__all__:
            assert getattr(django_rakaia, name) is not None

    def test_an_unknown_name_raises_attribute_error(self):
        """The lazy `__getattr__` must not turn a typo into an ImportError from
        somewhere unrelated."""
        import django_rakaia

        with pytest.raises(AttributeError, match="no attribute"):
            _ = django_rakaia.definitely_not_exported

    def test_dir_includes_the_public_names(self):
        """So tab-completion and `help()` show the surface."""
        import django_rakaia

        assert set(dir(django_rakaia)) >= DJANGO_RAKAIA_PUBLIC


class TestImportingTheDjangoPackageStaysCheap:
    """The reason this package exported nothing for so long: eager imports pull
    the ORM in at package-import time and raise `AppRegistryNotReady` during
    Django's own startup. Lazy resolution is what makes a declared surface
    possible at all, so the laziness is part of the contract."""

    def test_the_models_module_is_not_imported_as_a_side_effect(self):
        import subprocess
        import sys

        result = subprocess.run(
            [
                sys.executable,
                "-c",
                (
                    "import sys, django_rakaia; "
                    "print('django_rakaia.models' in sys.modules)"
                ),
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        assert result.stdout.strip() == "False", (
            "importing django_rakaia pulled in the ORM — that raises "
            "AppRegistryNotReady during Django startup"
        )


class TestTierTwoIsDeliberatelyNotExported:
    """The ORM models are usable but weaker than Tier 1 (`docs/public-api.md`).
    Keeping them out of `__all__` is what makes the weaker guarantee visible at
    the import site."""

    @pytest.mark.parametrize(
        "model",
        [
            "Stream",
            "StreamEvent",
            "StreamEntry",
            "StreamProducer",
            "StreamOffsetWatermark",
            "ConsumerCursor",
            "ConsumerOutcome",
        ],
    )
    def test_a_model_is_not_in_the_stable_surface(self, model):
        import django_rakaia

        assert model not in django_rakaia.__all__

    def test_models_remain_importable_from_their_module(self):
        """Not exported is not the same as not supported — Tier 2 is usable."""
        from django_rakaia.models import Stream, StreamEntry, StreamEvent

        assert Stream and StreamEntry and StreamEvent


class TestNoExportSharesASubmoduleName:
    """A public name that is also a submodule name is a function or a module
    depending on import order (#161 item 1).

    Importing a submodule sets it as an attribute of its package, and from then
    on `__getattr__` is never asked. Until 0.8 the replay engine was
    `rakaia.replay`, and the package root rebound that attribute to the function
    to make `from rakaia import replay` deterministic. That left a
    `monkeypatch.setattr("rakaia.replay.<name>", ...)` landing on the function
    and patching nothing, which cost a wrong measurement while verifying #156.
    The module is now `rakaia.replaying`, and these cases keep the clash from
    coming back.
    """

    def test_no_public_name_is_also_a_submodule(self):
        import pkgutil

        submodules = {m.name for m in pkgutil.iter_modules(rakaia.__path__)}

        assert not submodules & set(rakaia.__all__)

    def test_replay_is_the_function_after_the_engine_module_loads(self):
        import rakaia.replaying as engine

        assert rakaia.replay is engine.replay
        assert hasattr(engine, "build_pipeline")
