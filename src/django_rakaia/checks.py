"""Startup checks for the Rakaia settings a deployment can get quietly wrong.

`django_rakaia.store.get_store` refuses an unknown ``RAKAIA_STORE`` — but it
only runs on the first append, which in a web process is during a request, and
in a worker may be hours in. These checks move the same verdict to
``manage.py check``, so a misconfigured deployment fails before it serves
anything.

The one that matters is `rakaia.E001`: the setting is free-form text, so a
misspelt backend used to select the in-memory store and lose every append on
restart. `rakaia.E002` is the same idea for the file-backed store, which cannot
be built without a root directory and must not be handed a guessed one.
`rakaia.E003` is the same for a dotted path that does not import or is not
callable; the check only imports it, and `get_store` is what verifies the
result is a store.
`rakaia.W001` is softer — a correctly-spelt ``"memory"`` is legitimate for
development but is worth flagging if `DEBUG` is off, because a production
deployment almost never means it. `rakaia.W002` is the same kind of warning
about a real capability gap: the durable store broadcasts every append over
channels as it writes it, and the file-backed store cannot, so a deployment
that switches to it and has live consumers would find them quietly going
silent.

`rakaia.E004`, `rakaia.E005` and `rakaia.W004` are about `RAKAIA_WAKE_CONSUMERS`,
where a bad entry is quiet: it goes wrong in a worker, far from the append.
"""

from __future__ import annotations

from collections.abc import Mapping
from importlib import import_module
from inspect import iscoroutinefunction
from typing import Any

from django.conf import settings

# `Warning` shadows the builtin, but it is Django's own check class and this
# module's whole job is returning them; aliasing it would obscure that.
from django.core.checks import Error, Warning, register  # noqa: A004
from django.core.exceptions import ImproperlyConfigured
from django.utils.module_loading import import_string

from .store import BACKENDS, DEFAULT_BACKEND, import_store_factory


def _channels_is_installed() -> bool:
    """Whether this deployment has channels, and so might expect a broadcast."""
    from django.apps import apps

    return apps.is_installed("channels")


@register()
def check_store_backend(app_configs: Any, **kwargs: Any) -> list[Any]:  # noqa: ARG001
    """Verify ``RAKAIA_STORE`` names a real backend, and flag in-memory in prod."""
    backend = getattr(settings, "RAKAIA_STORE", DEFAULT_BACKEND)

    if isinstance(backend, str) and "." in backend:
        # Import only: building a user's store may open connections or touch
        # files, and a wrong path is already reported by the import.
        try:
            import_store_factory(backend)
        except ImproperlyConfigured as exc:
            return [
                Error(
                    str(exc),
                    hint=(
                        "Until this is fixed every append raises ImproperlyConfigured."
                    ),
                    id="rakaia.E003",
                )
            ]
        return []

    if backend not in BACKENDS:
        return [
            Error(
                f"RAKAIA_STORE={backend!r} is not a known store backend.",
                hint=(
                    f"Set it to one of {', '.join(repr(b) for b in BACKENDS)}, "
                    "or the dotted import path of a store. "
                    "Until this is fixed every append raises "
                    "ImproperlyConfigured."
                ),
                id="rakaia.E001",
            )
        ]

    if backend == "jsonl" and not getattr(settings, "RAKAIA_JSONL_ROOT", None):
        return [
            Error(
                "RAKAIA_STORE is 'jsonl' but RAKAIA_JSONL_ROOT is not set.",
                hint=(
                    "Set RAKAIA_JSONL_ROOT to the directory the stream logs "
                    "should live in. There is no default: until this is fixed "
                    "every append raises ImproperlyConfigured."
                ),
                id="rakaia.E002",
            )
        ]

    if backend == "jsonl" and _channels_is_installed():
        return [
            Warning(
                "RAKAIA_STORE is 'jsonl' and channels is installed, but the "
                "file-backed store does not publish appends to live "
                "subscribers.",
                hint=(
                    "The durable store broadcasts each append over channels as "
                    "it writes it; the file-backed store cannot, because it "
                    "lives in the framework-independent package and has no way "
                    "to reach Django. Live consumers must poll the stream "
                    "instead — the protocol server's long-poll and SSE reads "
                    "work normally. Silence this with SILENCED_SYSTEM_CHECKS "
                    "if nothing depends on the broadcast."
                ),
                id="rakaia.W002",
            )
        ]

    if backend == "memory" and not settings.DEBUG:
        return [
            Warning(
                "RAKAIA_STORE is 'memory' with DEBUG off — the event log is "
                "held in process memory and is lost on every restart.",
                hint=(
                    "Set RAKAIA_STORE = 'durable' and run "
                    "`manage.py migrate django_rakaia` to persist the log. "
                    "Silence this with SILENCED_SYSTEM_CHECKS if in-memory is "
                    "deliberate here."
                ),
                id="rakaia.W001",
            )
        ]

    return []


@register()
def check_stream_model_store(app_configs: Any, **kwargs: Any) -> list[Any]:  # noqa: ARG001
    """Warn when `@stream_model` events would go to the in-memory store.

    A model save appends through the configured store, and the default is
    ``"memory"``, so a project that decorates a model and never set
    ``RAKAIA_STORE`` loses those events on every restart (#341).
    """
    from .decorators import streamed_models

    backend = getattr(settings, "RAKAIA_STORE", DEFAULT_BACKEND)
    if backend != "memory" or not streamed_models:
        return []
    names = ", ".join(sorted(m.__name__ for m in streamed_models))
    return [
        Warning(
            f"@stream_model is used on {names}, but RAKAIA_STORE is 'memory': "
            "their events will not survive a restart.",
            hint=(
                "Set RAKAIA_STORE = 'durable' and run `manage.py migrate "
                "django_rakaia`. Silence this with SILENCED_SYSTEM_CHECKS if "
                "in-memory is deliberate here."
            ),
            id="rakaia.W003",
        )
    ]


def _runner_problem(runner: Any) -> str | None:
    """Why `runner` cannot be woken, or None when it can."""
    if not isinstance(runner, str):
        return "is not a dotted path"
    try:
        function = import_string(runner)
    except (ImportError, ValueError, TypeError) as exc:
        return f"could not be imported: {exc}"
    if not callable(function):
        return "is not callable"
    if iscoroutinefunction(function):
        return "is an async function, which would be called and never awaited"
    return None


@register()
def check_wake_consumers(app_configs: Any, **kwargs: Any) -> list[Any]:  # noqa: ARG001
    """Verify `RAKAIA_WAKE_CONSUMERS` names functions that a task can run."""
    configured = getattr(settings, "RAKAIA_WAKE_CONSUMERS", None)
    if not configured:
        return []
    shape_hint = (
        "Map each stream path to a list of dotted paths, such as "
        '{"orders": ["billing.consumers.run_invoices"]}.'
    )
    if not isinstance(configured, Mapping):
        return [
            Error(
                "RAKAIA_WAKE_CONSUMERS is not a dictionary.",
                hint=shape_hint,
                id="rakaia.E004",
            )
        ]
    problems: list[Any] = []
    for path, runners in configured.items():
        if not isinstance(path, str):
            problems.append(
                Error(
                    f"RAKAIA_WAKE_CONSUMERS has the key {path!r}, which is not a "
                    "stream path.",
                    hint=shape_hint,
                    id="rakaia.E004",
                )
            )
        if not isinstance(runners, list | tuple):
            problems.append(
                Error(
                    f"RAKAIA_WAKE_CONSUMERS[{path!r}] is not a list.",
                    hint=shape_hint,
                    id="rakaia.E004",
                )
            )
            continue
        for runner in runners:
            problem = _runner_problem(runner)
            if problem is not None:
                problems.append(
                    Error(
                        f"RAKAIA_WAKE_CONSUMERS[{path!r}]: {runner!r} {problem}.",
                        hint=(
                            "Name a function that takes no arguments and runs the "
                            "consumer. Until this is fixed the consumer is not woken."
                        ),
                        id="rakaia.E004",
                    )
                )
    try:
        import_module("django_rakaia.wake_consumers")
    except Exception as exc:
        # Broad: with no tasks framework this is `ImproperlyConfigured`, but a
        # `TASKS` setting that cannot take the task raises the framework's own
        # errors, whose classes differ between Django and the backport.
        problems.append(
            Error(
                f"RAKAIA_WAKE_CONSUMERS is set but its task cannot be queued: {exc}",
                hint="Until this is fixed, appends to the streams it names raise.",
                id="rakaia.E005",
            )
        )
    backend = getattr(settings, "RAKAIA_STORE", DEFAULT_BACKEND)
    if backend in ("memory", "jsonl"):
        problems.append(
            Warning(
                f"RAKAIA_WAKE_CONSUMERS is set but RAKAIA_STORE is {backend!r}, "
                "which wakes nothing.",
                hint=(
                    "Only the durable store queues wake-ups. Set RAKAIA_STORE = "
                    "'durable', or silence this with SILENCED_SYSTEM_CHECKS if "
                    "you build a DjangoStreamStore yourself."
                ),
                id="rakaia.W004",
            )
        )
    return problems
