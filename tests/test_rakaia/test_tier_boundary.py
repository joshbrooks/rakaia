"""The framework and the protocol server do not depend on each other.

ADR 0002 records that rakaia is two products in one package — the event-sourcing
framework people build on, and the Durable Streams protocol server — and chose
*not* to split them, on the explicit understanding that the boundary would be
"a **convention** enforced by docs and layering discipline, not by the
packaging". #191 notes the ADR's own trigger for revisiting the split has since
fired.

This file turns that convention into an assertion, which is worth doing whichever
way the split question is eventually answered:

* If the tiers really are separable, a split is mechanical and this is the proof.
* If they are not, the import that says so is named here rather than discovered
  half way through the split.

It is a fitness function, not a style check: the failure it prevents is a
framework module reaching for a protocol-server implementation, which is how a
seam ends up typed against one store instead of the protocol every store
satisfies. That had already happened — `HandlerRegistry(store=...)` was annotated
as the in-memory `StreamStore`, so pyright rejected the durable store, which is
the one case the parameter exists for (a meta-stream surviving a process
restart). Nothing in the suite could see it, because every in-repo caller passes
the in-memory store.

The rule runs both ways, each with its own list of documented exceptions, because
the README promises either half can be used without the other. `django_rakaia` is
held to the same line: a Django module may import the protocol server only if it
is listed in `DJANGO_SERVER_IMPORTS`, and `rakaia` never imports `django_rakaia`.
"""

from __future__ import annotations

import ast
import pathlib

import pytest

SRC = pathlib.Path(__file__).resolve().parents[2] / "src" / "rakaia"

#: The event-sourcing framework: effects, registries, replay, projections. What a
#: consumer builds on, and what would become the "projections" package.
FRAMEWORK = {
    "append",
    "applying",
    "batching",
    "context",
    "declared_tables",
    "drift",
    "effects",
    "executors",
    "history",
    "order_check",
    "projections",
    "registration_log",
    "registry",
    "replaying",
    "seed",
    "source_hash",
    "sqlite_executor",
}

#: The Durable Streams protocol server: ASGI surface, wire semantics, the stores
#: that implement the protocol lifecycle, and the pure rule modules those two
#: decide with. What would become the "streams" package.
PROTOCOL_SERVER = {
    "_asgi",
    "append_decision",
    "consumer",
    "jsonl_outcomes",
    "jsonl_store",
    "live_read",
    "migrate",
    "producer",
    "protocol_server",
    "read_body",
    "read_decision",
    "response_cursor",
    "stamped_offsets",
    "store",
    "stream_rules",
    "subscription",
}

#: Shared vocabulary both tiers are allowed to import: the types on the wire and
#: in the log, the protocols that describe a store without being one, and the two
#: format rules (`json_mode`, `offsets`) both tiers must agree on. ADR 0002 calls
#: these out as the reason the tiers "genuinely share types today" — they are the
#: substance of the split question, so a change here is the thing to look at.
SHARED = {"types", "protocols", "json_mode", "offsets", "outcomes", "errors"}
# `errors` is shared for the same reason `outcomes` is: the framework tier
# raises the exceptions and the consume loop, in the server tier, reads the
# code off one to record it. Neither tier owns the vocabulary.

#: Deliberate, documented crossings. Keep this empty if you can; every entry is a
#: thing a package split would have to resolve, so the list is the running cost
#: of not having split.
ALLOWED_CROSSINGS = {
    # `seed_stream` is a convenience whose whole contract is "omit the store and
    # get a fresh in-memory one". It already types its parameter as
    # `WritableStore`; the concrete import is the default value, not a
    # dependency of the framework on the server. `seed` stays in FRAMEWORK so
    # the rest of its imports are still checked — an exemption is per crossing,
    # not per module, or a module could escape the rule by being listed here.
    ("seed", "store"),
}

#: The same, for the protocol server importing the framework.
ALLOWED_SERVER_TO_FRAMEWORK = {
    # The append rules build each event's envelope (tags, correlation id, and
    # the provenance set for the current request), and that code lives in the
    # framework's `context`. The envelope belongs to the log both halves share,
    # so #403 moves it out and deletes this entry.
    ("append_decision", "context"),
}

DJANGO_SRC = SRC.parent / "django_rakaia"

#: Each `django_rakaia` module that imports a `rakaia` protocol-server module, and
#: why. Per crossing, like `ALLOWED_CROSSINGS`, so a listed module cannot quietly
#: pick up a second one. Imports between Django modules are not followed:
#: `models` is the database-backed log and nearly every Django module imports it,
#: so a transitive rule would only restate that.
DJANGO_SERVER_IMPORTS = {
    ("models", "append_decision"): "stamps event time with `own_stamp`",
    ("django_store", "append_decision"): "decides appends like every store",
    ("django_store", "read_decision"): "cuts read pages like every store",
    ("django_store", "stream_rules"): "decides expiry, close and delete",
    ("store", "store"): "`RAKAIA_STORE = 'memory'` builds the in-memory store",
    ("store", "jsonl_store"): "`RAKAIA_STORE = 'jsonl'` builds the file store",
    ("integration", "protocol_server"): "mounts the protocol server in Django",
    ("subscription", "subscription"): "keeps a cursor for the server-tier `poll`",
    ("consumer", "subscription"): "runs the server-tier consume loop",
    ("consumer", "consumer"): "subclasses the server-tier `Consumer`",
}


def _imports_in(source: str) -> set[str]:
    """Sibling `rakaia` modules `source` imports, including under `TYPE_CHECKING`.

    Type-only imports count. The defect this file exists for was type-only: a
    `TYPE_CHECKING` import of the in-memory store, used in a public signature,
    which made the annotation wrong without creating any runtime coupling at all.

    All four spellings of the same dependency are read, because a checker that
    saw only the house style would be evaded by the first author who wrote one of
    the others — and evaded silently, which is the one thing a fitness function
    must not be.
    """
    found: set[str] = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.ImportFrom):
            if node.level == 1 and node.module:  # from .store import X
                found.add(node.module.split(".")[0])
            elif node.level == 1 or node.module == "rakaia":
                # `from . import store`, `from rakaia import store` — the module
                # is the imported *name*. A name that is a function rather than a
                # module can land here; the cost is a false positive, which is
                # loud, rather than a miss, which is not.
                found.update(alias.name for alias in node.names)
            elif node.module and node.module.startswith("rakaia."):
                found.add(node.module.split(".")[1])  # from rakaia.store import X
        elif isinstance(node, ast.Import):
            for alias in node.names:  # import rakaia.store
                if alias.name.startswith("rakaia."):
                    found.add(alias.name.split(".")[1])
    return found


def _internal_imports(module: str) -> set[str]:
    return _imports_in((SRC / f"{module}.py").read_text())


def _modules() -> set[str]:
    return {p.stem for p in SRC.glob("*.py") if p.stem not in {"__init__", "__main__"}}


def test_the_tier_map_covers_every_module() -> None:
    """A new module must be classified, or the check below silently skips it.

    This is the assertion that keeps the rest honest: without it, adding
    `src/rakaia/whatever.py` to neither set would leave its imports unexamined
    and the boundary would erode exactly where nobody looked.
    """
    unclassified = _modules() - (FRAMEWORK | PROTOCOL_SERVER | SHARED)

    assert not unclassified, (
        f"unclassified module(s): {sorted(unclassified)} — add each to FRAMEWORK, "
        "PROTOCOL_SERVER or SHARED in this file. Which tier a module belongs to "
        "is a design decision; leaving it out is not a way of deferring it."
    )


@pytest.mark.parametrize(
    "source",
    [
        "from .store import StreamStore",
        "from . import store",
        "from rakaia.store import StreamStore",
        "from rakaia import store",
        "import rakaia.store",
        "if TYPE_CHECKING:\n    from .store import StreamStore",
    ],
)
def test_the_reader_sees_every_way_of_spelling_a_dependency(source: str) -> None:
    """The check below is only as good as this, so this is checked directly.

    Every line here is the same dependency, and the repo happens to write only
    the first. A reader that recognised just the house style would let the other
    five through without failing — a boundary check with five undocumented ways
    around it is worse than none, because it reports a boundary that is not there.
    """
    assert "store" in _imports_in(source)


def test_the_tier_sets_do_not_overlap() -> None:
    assert not FRAMEWORK & PROTOCOL_SERVER
    assert not (FRAMEWORK | PROTOCOL_SERVER) & SHARED


@pytest.mark.parametrize("module", sorted(FRAMEWORK))
def test_a_framework_module_does_not_import_the_protocol_server(module: str) -> None:
    """The boundary, in the direction that matters.

    The framework must not know how the protocol server stores anything; the
    test below holds the server to the same rule in the other direction.
    """
    crossings = {
        imported
        for imported in _internal_imports(module)
        if imported in PROTOCOL_SERVER and (module, imported) not in ALLOWED_CROSSINGS
    }

    assert not crossings, (
        f"`rakaia.{module}` (framework) imports "
        f"{sorted(f'rakaia.{c}' for c in crossings)} (protocol server). If the "
        "framework needs a capability, name the *protocol* it needs from "
        "`rakaia.protocols` — `WritableStore`, `ReadableStore`, "
        "`ProjectionReader` — rather than one implementation of it. If the "
        "crossing is genuinely intended, add it to ALLOWED_CROSSINGS with the "
        "reason, and know that a package split would have to resolve it."
    )


def test_the_shared_vocabulary_depends_on_neither_tier() -> None:
    """What both halves import cannot import either half back.

    `types`, `protocols`, `json_mode` and `offsets` are the whole of what a split
    would have to duplicate, move, or extract into a third package. Keeping them
    dependency-free in both directions is what makes that a real option; a shared
    module that reached into either tier would quietly make the two inseparable.
    """
    for module in sorted(SHARED):
        reached = _internal_imports(module) & (FRAMEWORK | PROTOCOL_SERVER)
        assert not reached, (
            f"`rakaia.{module}` is shared vocabulary but imports "
            f"{sorted(reached)}. Shared code that depends on a tier is not "
            "shared — it is that tier's code with a misleading home."
        )


@pytest.mark.parametrize("module", sorted(PROTOCOL_SERVER))
def test_a_protocol_server_module_does_not_import_the_framework(module: str) -> None:
    """The boundary in the other direction.

    The server serves streams; it must not need handlers, effects or replay to
    do it. Anything both halves need belongs in the shared vocabulary.
    """
    crossings = {
        imported
        for imported in _internal_imports(module)
        if imported in FRAMEWORK
        and (module, imported) not in ALLOWED_SERVER_TO_FRAMEWORK
    }

    assert not crossings, (
        f"`rakaia.{module}` (protocol server) imports "
        f"{sorted(f'rakaia.{c}' for c in crossings)} (framework). If both halves "
        "need it, move it into the shared vocabulary (SHARED). If the crossing is "
        "genuinely intended, add it to ALLOWED_SERVER_TO_FRAMEWORK with the reason."
    )


@pytest.mark.parametrize(
    ("allowed", "source_tier", "target_tier"),
    [
        (ALLOWED_CROSSINGS, FRAMEWORK, PROTOCOL_SERVER),
        (ALLOWED_SERVER_TO_FRAMEWORK, PROTOCOL_SERVER, FRAMEWORK),
    ],
    ids=["framework-to-server", "server-to-framework"],
)
def test_every_allowed_crossing_is_still_made(
    allowed: set[tuple[str, str]], source_tier: set[str], target_tier: set[str]
) -> None:
    """An exception outlives its import only by mistake, so a stale one fails.

    Without this, the import an entry excuses can be removed and the entry left
    behind, ready to excuse the next crossing between the same two modules.
    """
    stale = {
        (module, imported)
        for module, imported in allowed
        if module not in source_tier
        or imported not in target_tier
        or imported not in _internal_imports(module)
    }

    assert not stale, f"no longer crossed, delete from the allowlist: {sorted(stale)}"


def _exports() -> dict[str, str]:
    """`rakaia._EXPORTS`, read from the source so the test imports nothing."""
    tree = ast.parse((SRC / "__init__.py").read_text())
    for node in tree.body:
        if (
            isinstance(node, ast.AnnAssign)
            and getattr(node.target, "id", "") == "_EXPORTS"
        ):
            exports = ast.literal_eval(node.value)
            exports["app"] = "rakaia.protocol_server"  # built by `__getattr__`
            return exports
    raise AssertionError("rakaia/__init__.py no longer defines _EXPORTS")


def _rakaia_imports_in(source: str) -> set[str]:
    """The `rakaia` modules a module outside the package imports.

    `from rakaia import StreamStore` names a public name, not a module, so it is
    resolved through `_EXPORTS` to the module that defines it; a name that is not
    exported is a submodule (`from rakaia import stream_rules`). After a bare
    `import rakaia` (or `as r`), an attribute such as `rakaia.StreamStore` is
    resolved the same way.
    Dynamic imports (`importlib`) are not seen.
    """
    exports = _exports()
    found: set[str] = set()
    tree = ast.parse(source)
    # `import rakaia [as r]` binds the package, and so does `import rakaia.store`
    # without `as` (it binds `rakaia`); those are the only two ways.
    package_names = {
        alias.asname or "rakaia"
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
        if alias.name == "rakaia"
        or (alias.asname is None and alias.name.startswith("rakaia."))
    }
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Attribute)
            and isinstance(node.value, ast.Name)
            and node.value.id in package_names
        ):
            found.add(exports.get(node.attr, f"rakaia.{node.attr}").split(".")[1])
        if isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            if node.module == "rakaia":
                for alias in node.names:
                    found.add(
                        exports.get(alias.name, f"rakaia.{alias.name}").split(".")[1]
                    )
            elif node.module.startswith("rakaia."):
                found.add(node.module.split(".")[1])
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.startswith("rakaia."):
                    found.add(alias.name.split(".")[1])
    return found


def _django_modules() -> dict[str, pathlib.Path]:
    return {
        ".".join(path.relative_to(DJANGO_SRC).with_suffix("").parts): path
        for path in sorted(DJANGO_SRC.rglob("*.py"))
        if "migrations" not in path.parts
    }


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("from rakaia import StreamStore", "store"),
        ("from rakaia import stream_rules", "stream_rules"),
        ("from rakaia import app", "protocol_server"),
        ("from rakaia.store import StreamStore", "store"),
        ("import rakaia.store", "store"),
        ("if TYPE_CHECKING:\n    from rakaia.store import StreamStore", "store"),
        ("import rakaia\nrakaia.StreamStore", "store"),
        ("import rakaia as r\nr.create_app()", "protocol_server"),
        ("import rakaia.types\nrakaia.create_app()", "protocol_server"),
    ],
)
def test_the_django_reader_resolves_public_names(source: str, expected: str) -> None:
    """Django imports public names from the package root, so they must resolve.

    Read as module names, `StreamStore` and `create_app` would match no tier and
    the crossings they make would pass unseen.
    """
    assert expected in _rakaia_imports_in(source)


@pytest.mark.parametrize("module", sorted(_django_modules()))
def test_a_django_module_imports_the_protocol_server_only_if_listed(
    module: str,
) -> None:
    reached = {
        imported
        for imported in _rakaia_imports_in(_django_modules()[module].read_text())
        if imported in PROTOCOL_SERVER
        and (module, imported) not in DJANGO_SERVER_IMPORTS
    }

    assert not reached, (
        f"`django_rakaia.{module}` imports {sorted(f'rakaia.{m}' for m in reached)} "
        "(protocol server). Import the protocol it needs from `rakaia.protocols`, "
        "or add the pair to DJANGO_SERVER_IMPORTS with the reason."
    )


def test_every_listed_django_import_is_still_made() -> None:
    modules = _django_modules()
    stale = {
        (module, imported)
        for module, imported in DJANGO_SERVER_IMPORTS
        if module not in modules
        or imported not in PROTOCOL_SERVER
        or imported not in _rakaia_imports_in(modules[module].read_text())
    }

    assert not stale, f"delete from DJANGO_SERVER_IMPORTS: {sorted(stale)}"


def test_rakaia_never_imports_django_rakaia() -> None:
    """The core package has no dependencies, so it cannot know Django exists."""
    offenders = set()
    for path in SRC.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            names = (
                [alias.name for alias in node.names]
                if isinstance(node, ast.Import)
                else [node.module or ""]
                if isinstance(node, ast.ImportFrom) and node.level == 0
                else []
            )
            if any(
                n == "django_rakaia" or n.startswith("django_rakaia.") for n in names
            ):
                offenders.add(str(path.relative_to(SRC)))

    assert not offenders, f"rakaia imports django_rakaia in {sorted(offenders)}"
