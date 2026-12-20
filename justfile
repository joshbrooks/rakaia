# Rakaia justfile — convenience recipes for development and a
# production-style local run with Redis + multiple worker processes.
#
# Install just:    https://github.com/casey/just
#   Fedora:        sudo dnf install just
#   macOS:         brew install just
#   Arch:          pacman -S just
#   cargo:         cargo install just
#
# Then list available recipes with:
#   just            # or `just --list`

set dotenv-load := true

# ---------------------------------------------------------------------------
# Configuration (override on the command line: `just serve workers=8`)
# ---------------------------------------------------------------------------

REDIS_CONTAINER := env_var_or_default("REDIS_CONTAINER", "rakaia-redis")
REDIS_IMAGE     := env_var_or_default("REDIS_IMAGE", "docker.io/redis:7-alpine")
REDIS_PORT      := env_var_or_default("REDIS_PORT", "6379")
REDIS_URL       := env_var_or_default("REDIS_URL", "redis://localhost:" + REDIS_PORT + "/0")

# Throwaway Postgres for `just test-pg`. Pinned to the same major as the
# `test-postgres` CI job so a local pass means the same thing as a CI pass.
PG_CONTAINER    := env_var_or_default("PG_CONTAINER", "rakaia-test-pg")
PG_IMAGE        := env_var_or_default("PG_IMAGE", "docker.io/library/postgres:16-alpine")
PG_PORT         := env_var_or_default("PG_PORT", "55432")

# Where the chat sample lives. The justfile recipes change into this dir
# so manage.py / hypercorn / chat_project.* imports all resolve.
CHAT_DIR        := "examples/chat"
POLYGLOT_DIR    := "examples/polyglot"
ORDERS_DIR      := "examples/orders"
FORMKIT_DIR     := "examples/formkit_submissions"
HISTORY_DIR     := "examples/partisipa_history"
PARTISIPA_DIR   := "examples/partisipa_staged"
COOKBOOK_DIR    := "examples/projection_cookbook"
CLOSE_DIR       := "examples/partisipa_close"
MERGE_DIR       := "examples/partisipa_merge"
REPEATERS_DIR   := "examples/partisipa_repeaters"
INTAKE_DIR      := "examples/partisipa_intake"
PIPELINE_DIR    := "examples/partisipa_pipeline"
COVERAGE_DIR    := "examples/stream_coverage"
CONSUMER_REBUILD_DIR := "examples/consumer_rebuild"
TWO_WORKERS_DIR := "examples/two_workers"

# Note: we deliberately do NOT export DJANGO_SETTINGS_MODULE at the top
# level. Doing so leaks into `just test`, overriding the value pytest
# reads from pyproject.toml. Recipes that need a specific settings
# module set it inline.

# ---------------------------------------------------------------------------
# Help
# ---------------------------------------------------------------------------

default:
    @just --list

# ---------------------------------------------------------------------------
# Setup
# ---------------------------------------------------------------------------

# Install all dependency groups (dev + django + docs + prod)
install:
    uv sync --extra dev --extra django --extra docs --extra prod

# ---------------------------------------------------------------------------
# Guided feature tour
# ---------------------------------------------------------------------------

# Run the scripted feature demos end-to-end with narration (see docs/whats-new.md)
demo:
    @echo "==========================================================="
    @echo "  Rakaia feature tour  —  docs/whats-new.md"
    @echo "==========================================================="
    @echo ""
    @echo ">> 1/2  Versioned handlers, upcasters, replay & dry-run   (examples/orders)"
    @echo ""
    @just orders-demo
    @echo ""
    @echo ">> 2/2  Projections, fan-out & migration parity   (examples/formkit_submissions)"
    @echo ""
    @just formkit-demo
    @echo ""
    @echo "==========================================================="
    @echo "  Live SSE demos (web) — run either in a separate terminal:"
    @echo "    just dev           # chat      -> http://localhost:8000"
    @echo "    just polyglot-dev  # polyglot  -> http://localhost:8001"
    @echo "==========================================================="

# Run EVERY demo and fail on the first one that breaks.
#
# `just demo` is the narrated two-part tour for a human reader. This is the
# regression gate: every demo, no narration budget, non-zero exit on the
# first failure. CI runs it, which is what makes the examples a tested surface
# rather than a directory of prose that happened to compile.
#
# Each demo asserts its own claims and raises CommandError when one does not
# hold, so "it ran" and "it was right" are the same outcome.
demos:
    @echo ">> protocol layer (no Django)"
    @just protocol-demo
    @echo ">> walkie-talkie — create_app served by uvicorn, no Django, files on disk"
    @just walkie-talkie-demo
    @echo ">> effect primitives (no Django)"
    @just multi-owner-demo
    @echo ">> sqlite replay — a real database, no Django"
    @just sqlite-replay-demo
    @echo ">> orders — versioned handlers, upcasters, replay"
    @just orders-demo
    @echo ">> orders (hermeticity) — impure handlers refused, closure vs partial drift"
    @just hermeticity-demo
    @echo ">> orders (tea shop) — append and project, fold a batch, rebuild with the database locked"
    @just shop-demo
    @echo ">> formkit — projections, fan-out, migration parity"
    @just formkit-demo
    @echo ">> formkit stream — append log as source of truth"
    @just formkit-stream-demo
    @echo ">> projection cookbook — staged replay + verification"
    @just cookbook-demo
    @echo ">> partisipa history — pghistory retirement"
    @just partisipa-history-demo
    @echo ">> partisipa staged — late-arriving cross-form links"
    @just partisipa-demo
    @echo ">> partisipa close — guarded transition"
    @just partisipa-close-demo
    @echo ">> partisipa merge — multi-stream deterministic replay"
    @just partisipa-merge-demo
    @echo ">> partisipa repeaters — tree reconcile, no orphans"
    @just partisipa-tree-demo
    @echo ">> partisipa intake — consuming loop, durable position and records"
    @just intake-demo
    @echo ">> partisipa pipeline — one suku's forms, step by step, then rebuilt and compared"
    @just pipeline-demo
    @echo ">> stream coverage — a stream that fell behind its table, found and repaired"
    @just coverage-demo
    @echo ">> consumer rebuild — replaced stream, transient error, crash mid-pass"
    @just consumer-rebuild-demo
    @echo ">> migrate consumer — a copy keeps a consumer's position, or stops it"
    @just migrate-consumer-demo
    @echo ">> two workers — the cursor row lock, forward-only commits, resuming"
    @just two-workers-demo
    @echo ">> formkit emission — the real formkit-ninja seam"
    @just formkit-emission-demo
    @echo ">> notebook — every cell of the teaching notebook runs"
    @just notebook-demo
    @echo ""
    @echo "All demos passed."

# ---------------------------------------------------------------------------
# Redis (podman)
# ---------------------------------------------------------------------------

# Start Redis in a podman container (idempotent — reuses an existing one)
redis-up:
    @podman start {{REDIS_CONTAINER}} 2>/dev/null \
        || podman run -d --name {{REDIS_CONTAINER}} \
                      -p {{REDIS_PORT}}:6379 \
                      {{REDIS_IMAGE}}
    @podman ps --filter name={{REDIS_CONTAINER}}

# Stop the Redis container
redis-down:
    -podman stop {{REDIS_CONTAINER}}

# Stop and remove the Redis container
redis-destroy: redis-down
    -podman rm {{REDIS_CONTAINER}}

# Tail Redis container logs
redis-logs:
    podman logs -f {{REDIS_CONTAINER}}

# Open a redis-cli session against the running container
redis-cli:
    podman exec -it {{REDIS_CONTAINER}} redis-cli

# ---------------------------------------------------------------------------
# Django management commands (chat sample)
# ---------------------------------------------------------------------------

# Run database migrations against the chat sample
migrate:
    cd {{CHAT_DIR}} && uv run python manage.py migrate

# Collect static files into chat's STATIC_ROOT (needed by WhiteNoise in prod)
collectstatic:
    cd {{CHAT_DIR}} && \
        DJANGO_SETTINGS_MODULE=chat_project.settings_prod \
        uv run python manage.py collectstatic --noinput

# Create a Django superuser interactively
createsuperuser:
    cd {{CHAT_DIR}} && uv run python manage.py createsuperuser

# Defaults to dev settings. For the prod path:
#   just demo-user chat_project.settings_prod
#
# Create or reset the chat sample's demo superuser (admin / admin) — idempotent
demo-user settings="chat_project.settings":
    @cd {{CHAT_DIR}} && DJANGO_SETTINGS_MODULE={{settings}} uv run python manage.py shell -c "from django.contrib.auth import get_user_model as _G; _u, _c = _G().objects.get_or_create(username='admin', defaults={'email': 'admin@example.com'}); _u.is_staff = True; _u.is_superuser = True; _u.set_password('admin'); _u.save(); print(('created' if _c else 'updated') + ' demo superuser: admin / admin')"

# Drop into the Django shell with the chat models loaded
shell:
    cd {{CHAT_DIR}} && uv run python manage.py shell

# ---------------------------------------------------------------------------
# Servers
# ---------------------------------------------------------------------------

# Single-worker dev server (in-memory channel layer, autoreload)
dev: migrate
    cd {{CHAT_DIR}} && uv run python manage.py runserver

# Defaults to 4 workers on 0.0.0.0:8000. Recipe parameters are
# positional, so override like:
#   just serve 8                       # 8 workers
#   just serve 2 127.0.0.1 9000        # 2 workers, custom host/port
#
# Production-style multi-worker run (hypercorn + Redis channel layer)
serve workers="4" host="0.0.0.0" port="8000": redis-up
    @echo "Starting hypercorn with {{workers}} worker(s) on http://{{host}}:{{port}}"
    @echo "Settings: chat_project.settings_prod | Redis: {{REDIS_URL}}"
    cd {{CHAT_DIR}} && \
        DJANGO_SETTINGS_MODULE=chat_project.settings_prod \
        REDIS_URL={{REDIS_URL}} \
        uv run python manage.py migrate --noinput
    cd {{CHAT_DIR}} && \
        DJANGO_SETTINGS_MODULE=chat_project.settings_prod \
        REDIS_URL={{REDIS_URL}} \
        uv run python manage.py collectstatic --noinput
    cd {{CHAT_DIR}} && \
        DJANGO_SETTINGS_MODULE=chat_project.settings_prod \
        REDIS_URL={{REDIS_URL}} \
        uv run hypercorn \
            --bind {{host}}:{{port}} \
            --workers {{workers}} \
            --access-logfile - \
            chat_project.asgi:application

# Smoke-test a running prod server (requires `curl`)
smoke host="http://localhost:8000":
    @curl -fsS {{host}}/ > /dev/null && echo "OK: {{host}}/"

# ---------------------------------------------------------------------------
# Polyglot sample (live-editable translations demo)
# ---------------------------------------------------------------------------

# Single-worker dev server for the polyglot sample
polyglot-dev:
    cd {{POLYGLOT_DIR}} && uv run python manage.py migrate
    cd {{POLYGLOT_DIR}} && uv run python manage.py runserver 0.0.0.0:8001

# Multi-worker hypercorn run for the polyglot sample.
# No broker: the workers share one file-backed log, so there is no `redis-up`
# dependency here. Writers coordinate with `flock` on the stream directory and
# readers tail the files.
polyglot-serve workers="4" host="0.0.0.0" port="8001":
    @echo "Starting polyglot on http://{{host}}:{{port}} ({{workers}} worker(s))"
    cd {{POLYGLOT_DIR}} && \
        DJANGO_SETTINGS_MODULE=polyglot_project.settings_prod \
        uv run python manage.py migrate --noinput
    cd {{POLYGLOT_DIR}} && \
        DJANGO_SETTINGS_MODULE=polyglot_project.settings_prod \
        uv run python manage.py collectstatic --noinput
    cd {{POLYGLOT_DIR}} && \
        DJANGO_SETTINGS_MODULE=polyglot_project.settings_prod \
        uv run hypercorn \
            --bind {{host}}:{{port}} \
            --workers {{workers}} \
            --access-logfile - \
            polyglot_project.asgi:application

# ---------------------------------------------------------------------------
# Orders sample (versioned handlers / replay demo)
# ---------------------------------------------------------------------------

# Seed the orders stream and replay it through versioned handlers
orders-demo:
    cd {{ORDERS_DIR}} && uv run python manage.py migrate
    cd {{ORDERS_DIR}} && uv run python manage.py demo_orders --twice

# Which handlers the drift fingerprint can and cannot see into: the impure
# warning, the strict setting that turns it into an error, and the closure that
# hides an edit a `functools.partial` would catch.
hermeticity-demo:
    cd {{ORDERS_DIR}} && uv run python manage.py migrate
    cd {{ORDERS_DIR}} && uv run python manage.py demo_hermeticity

# The tea shop's four stations, every claim checked: `append_and_project` (the
# till), `fold_events` (a bunch of customers all at once), `deny_database_access`
# (the vault) and the read-only admin (the ledger), plus the page's buttons. `just shop` serves the same stations as a page.
shop-demo:
    cd {{ORDERS_DIR}} && uv run python manage.py migrate
    cd {{ORDERS_DIR}} && uv run python manage.py demo_shop

# The tea shop page: ring up orders, serve a crowd at once, lock the vault.
shop:
    cd {{ORDERS_DIR}} && uv run python manage.py migrate
    @echo "Open http://localhost:8004/shop/ (this machine only: the page prints an admin login)"
    cd {{ORDERS_DIR}} && uv run python manage.py runserver 127.0.0.1:8004

# Projection cookbook: staged replay + reader + executor + diff verification
cookbook-demo:
    cd {{COOKBOOK_DIR}} && uv run python manage.py migrate
    cd {{COOKBOOK_DIR}} && uv run python manage.py demo_cookbook

# Dev server showing the materialized orders projection
orders-dev:
    cd {{ORDERS_DIR}} && uv run python manage.py migrate
    cd {{ORDERS_DIR}} && uv run python manage.py runserver 0.0.0.0:8002

# Live stream demo: random orders pushed ~1/s + a submit form (open /live/)
orders-live:
    cd {{ORDERS_DIR}} && uv run python manage.py migrate
    @echo "Open http://localhost:8002/live/ — orders stream in live via op=\"update\""
    cd {{ORDERS_DIR}} && uv run python manage.py runserver 0.0.0.0:8002

# ---------------------------------------------------------------------------
# FormKit-submissions prototype (adoption spike for formkit-ninja)
# ---------------------------------------------------------------------------

# Seed submissions, replay, and assert replay == direct to_model()
formkit-demo:
    cd {{FORMKIT_DIR}} && uv run python manage.py migrate
    cd {{FORMKIT_DIR}} && uv run python manage.py demo_submissions --twice

# Arrow-flip: SubmissionEvent (append log = source of truth) -> Submission projection
formkit-stream-demo:
    cd {{FORMKIT_DIR}} && uv run python manage.py migrate
    cd {{FORMKIT_DIR}} && uv run python manage.py demo_submission_stream

# Dev server showing the materialized submission projection
formkit-dev:
    cd {{FORMKIT_DIR}} && uv run python manage.py migrate
    cd {{FORMKIT_DIR}} && uv run python manage.py runserver 0.0.0.0:8003

# ---------------------------------------------------------------------------
# pghistory-retirement spike (reproduce audit + recovery from a stream)
# ---------------------------------------------------------------------------

# Assert a stream w/ event envelope reproduces pghistory's audit + recovery
partisipa-history-demo:
    cd {{HISTORY_DIR}} && uv run python manage.py migrate
    cd {{HISTORY_DIR}} && uv run python manage.py demo_history
# Staged-replay spike (late-arriving cross-form links — issue #7)
# ---------------------------------------------------------------------------

# Reproduce the unlinked bug, then resolve it with staged replay + self-heal
partisipa-demo:
    cd {{PARTISIPA_DIR}} && uv run python manage.py migrate
    cd {{PARTISIPA_DIR}} && uv run python manage.py demo_staged

# ---------------------------------------------------------------------------
# Close-precondition state machine spike (guarded transition — issue #7)
# ---------------------------------------------------------------------------

# Decide a POM_1 cycle close from cross-form preconditions; reject then self-heal
partisipa-close-demo:
    cd {{CLOSE_DIR}} && uv run python manage.py migrate
    cd {{CLOSE_DIR}} && uv run python manage.py demo_close

# ---------------------------------------------------------------------------
# Multi-stream merge spike (replay N form pipelines as one — issue #7)
# ---------------------------------------------------------------------------

# Merge three form streams into one deterministic replay; assert parity + ties
partisipa-merge-demo:
    cd {{MERGE_DIR}} && uv run python manage.py migrate
    cd {{MERGE_DIR}} && uv run python manage.py demo_merge

# ---------------------------------------------------------------------------
# Tree-reconcile spike (unbounded nested repeaters, no orphans — issue #7)
# ---------------------------------------------------------------------------

# Resubmit a pruned repeater tree; assert no deep orphans, no double-count
partisipa-tree-demo:
    cd {{REPEATERS_DIR}} && uv run python manage.py migrate
    cd {{REPEATERS_DIR}} && uv run python manage.py demo_repeaters

# ---------------------------------------------------------------------------
# Consuming loop (durable position + outcome records — issue #254)
# ---------------------------------------------------------------------------

# Consume a stream: refuse, fail, skip; halt below a failure vs skip past it
intake-demo:
    cd {{INTAKE_DIR}} && uv run python manage.py migrate
    cd {{INTAKE_DIR}} && uv run python manage.py demo_intake

# One suku's forms through the whole pipeline, step by step, then a rebuild
# compared with live (examples/partisipa_pipeline; docs/explainers/). Pass
# `--until <step>` to stop after one step. The command migrates both of its
# databases itself, since the rebuild's is in memory.
pipeline-demo *ARGS:
    cd {{PIPELINE_DIR}} && uv run python manage.py demo_pipeline {{ARGS}}

# Stream coverage — open a gap between a table and its stream, find it with
# check_stream_coverage, and repair it (examples/stream_coverage). The demo
# flushes its own database first, so every run starts from nothing.
coverage-demo:
    cd {{COVERAGE_DIR}} && uv run python manage.py migrate
    cd {{COVERAGE_DIR}} && uv run python manage.py demo_coverage

# Consumer failure paths — a stream replaced under the reader, a transient
# apply error, and a process that dies mid-pass (examples/consumer_rebuild).
consumer-rebuild-demo:
    cd {{CONSUMER_REBUILD_DIR}} && uv run python manage.py migrate
    cd {{CONSUMER_REBUILD_DIR}} && uv run python manage.py demo_consumer_rebuild

# Move a stream under a live consumer (examples/polyglot): one copy keeps the
# offsets and stamp so it resumes, one renumbers so it stops as `replaced`.
migrate-consumer-demo:
    cd {{POLYGLOT_DIR}} && uv run python manage.py migrate
    cd {{POLYGLOT_DIR}} && uv run python manage.py demo_migrate_consumer

# ---------------------------------------------------------------------------
# Two workers under one consumer name (the cursor row lock — issue #359)
# ---------------------------------------------------------------------------

# Two processes, one consumer name: the second waits, both finish, the cursor
# only moves forward, and resuming reads the delta.
#
# On SQLite `select_for_update()` compiles to a plain SELECT, so the demo prints
# "skipped: SQLite has no row locks" for the contention check and runs the
# forward-only and resume checks, which are real on both backends.
two-workers-demo:
    cd {{TWO_WORKERS_DIR}} && uv run python manage.py migrate
    cd {{TWO_WORKERS_DIR}} && uv run python manage.py demo_two_workers

# The same demo against Postgres, where the cursor row lock actually exists.
# Needs a server first: `just pg-up` locally, or the `test-postgres` CI job's
# service container, which sets the PG* variables itself.
two-workers-demo-pg:
    cd {{TWO_WORKERS_DIR}} && \
        export RAKAIA_TEST_DB=postgres \
               PGHOST=${PGHOST:-127.0.0.1} \
               PGPORT=${PGPORT:-{{PG_PORT}}} \
               PGUSER=${PGUSER:-postgres} \
               PGPASSWORD=${PGPASSWORD:-postgres} \
               PGDATABASE=${PGDATABASE:-postgres} && \
        uv run python manage.py migrate && \
        uv run python manage.py demo_two_workers

# ---------------------------------------------------------------------------
# Standalone Rakaia protocol server (no Django)
# ---------------------------------------------------------------------------

# Run the zero-dep ASGI rakaia app under uvicorn
rakaia port="4437":
    uv run uvicorn rakaia:app --host 0.0.0.0 --port {{port}}

# Protocol layer (no Django): append/read, producer fencing, close, poll cursors
protocol-demo:
    uv run python examples/protocol_streams/demo.py

# `create_app` without Django (a real uvicorn server, files on disk): live SSE,
# resuming from an offset, a producer retry, an access check, a restart.
walkie-talkie-demo:
    uv run python examples/walkie_talkie/demo.py

# The walkie-talkie page: open it in two tabs and talk.
walkie-talkie:
    @echo "Open http://localhost:8005/ in two tabs"
    uv run uvicorn app:app --app-dir examples/walkie_talkie --host 127.0.0.1 --port 8005 --lifespan off

# Effect primitives (no Django): Ref, reconcile_aggregate(owns=), reconcile_by_key
multi-owner-demo:
    cd examples/multi_owner && uv run python demo.py

# Replay into a SQLite file with the standard library only (no Django)
sqlite-replay-demo:
    uv run python examples/sqlite_replay/demo.py

# formkit-ninja's real decomposition into a rakaia log (no Django, no database).
#
# `--with` rather than an extra in `pyproject.toml`, and that is not a
# convenience. formkit-ninja pins `Django==4.*`; this project tests against
# Django 6, and uv resolves every extra together, so declaring it as an extra
# silently drags the whole environment down to Django 4.2 — CI included. It was
# tried, and it turned five unrelated tests red (an out-of-range integer raises
# `OverflowError` on 4.2 where 6.0 binds it). `--with` resolves in an overlay
# that touches neither `.venv` nor `uv.lock`. The cap is here because `emit` is
# Tier 1 upstream: a break arrives with a major bump, and this demo should be
# what notices.
formkit-emission-demo:
    uv run --with 'formkit-ninja>=6.1,<7' python examples/formkit_emission/demo.py

# Run every cell of the teaching notebook headless; a cell that raises exits
# non-zero. marimo and the chart libraries come in through `--with`, pinned to
# the notebook's own header, so they never enter `.venv` or `uv.lock`.
notebook-demo:
    uv run --with marimo==0.25.1 --with altair==5.5.0 --with httpx==0.28.1 python notebooks/how_rakaia_works.py

# ---------------------------------------------------------------------------
# Durable Streams conformance suite
# ---------------------------------------------------------------------------

# Start rakaia, run the upstream conformance suite against it, tear it down.
# Requires node/npm. See conformance/README.md.
conformance port="4437":
    ./conformance/run.sh {{port}}

# Regenerate conformance/expected-failures.txt from a fresh run. Use when the
# accepted protocol gap changes (fork lands, or the suite version bumps); review
# the diff before committing.
conformance-baseline port="4437":
    ./conformance/run.sh {{port}}
    node conformance/check-regressions.mjs --write-baseline

# ---------------------------------------------------------------------------
# Quality gates
# ---------------------------------------------------------------------------

# Run the test suite
test:
    uv run pytest

# Start a throwaway Postgres for `just test-pg` (idempotent)
pg-up:
    @podman start {{PG_CONTAINER}} 2>/dev/null \
        || podman run -d --name {{PG_CONTAINER}} \
                      -e POSTGRES_USER=postgres \
                      -e POSTGRES_PASSWORD=postgres \
                      -e POSTGRES_DB=postgres \
                      -p {{PG_PORT}}:5432 \
                      {{PG_IMAGE}}
    @podman ps --filter name={{PG_CONTAINER}}

# Stop and remove the test Postgres
pg-down:
    -podman stop {{PG_CONTAINER}}
    -podman rm {{PG_CONTAINER}}

# Run the test suite against Postgres instead of SQLite.
#
# This is the run that makes select_for_update() do anything: Django emits
# FOR UPDATE only when the backend reports has_select_for_update, and SQLite
# does not, so on the default `just test` every row lock in django_rakaia is
# silently skipped. Mirrors the `test-postgres` CI job.
test-pg *ARGS: pg-up
    RAKAIA_TEST_DB=postgres PGHOST=127.0.0.1 PGPORT={{PG_PORT}} \
    PGUSER=postgres PGPASSWORD=postgres PGDATABASE=postgres \
    uv run pytest {{ARGS}}

# The same run on Django 5.2, the oldest supported, as the other `test-postgres` CI
# leg does. It keeps its own environment, so `.venv` stays on the locked Django.
test-pg-52 *ARGS: pg-up
    UV_PROJECT_ENVIRONMENT=.venv-django-5.2 uv sync --quiet --extra dev --extra django --extra postgres --extra tasks
    uv pip install --quiet --python .venv-django-5.2 "django~=5.2.0"
    RAKAIA_TEST_DB=postgres PGHOST=127.0.0.1 PGPORT={{PG_PORT}} \
    PGUSER=postgres PGPASSWORD=postgres PGDATABASE=postgres \
    .venv-django-5.2/bin/python -m pytest {{ARGS}}

# Run the test suite with coverage
test-cov:
    uv run pytest --cov=src/rakaia --cov=src/django_rakaia --cov-report=term-missing

# Lint
#
# No path arguments, here or in CI: what gets linted is decided by
# `[tool.ruff]` in pyproject.toml, so the two cannot disagree. They did —
# this recipe checked `src/ tests/` while CI checked `src/ tests/ examples/`,
# so `just check` went green on a diff that turned CI red, and neither of them
# ever looked at `manage.py` or `runserver.py`.
lint:
    uv run ruff check

# Format check (no writes)
fmt-check:
    uv run ruff format --check

# Format in place
fmt:
    uv run ruff format

# Type check
#
# `PYRIGHT_PYTHON_FORCE_VERSION` is set to the version the lockfile pins, not to
# `latest`. pyright-python nags when a newer release exists and suggests
# `latest`, which silently typechecks against a different pyright than CI — the
# one thing a gate must not do. Bump this with the `pyright` pin in pyproject.
# `PYRIGHT_PYTHON_IGNORE_WARNINGS` silences that nag, which prints after the
# results and pushes real errors out of a `| tail`; it changes nothing that runs.
typecheck:
    PYRIGHT_PYTHON_IGNORE_WARNINGS=1 PYRIGHT_PYTHON_FORCE_VERSION=1.1.414 uv run pyright src/

# Rewrite `__all__` and the TYPE_CHECKING imports in both packages from `_EXPORTS`.
# Run it after adding or removing an export, then commit the result.
exports:
    uv run python scripts/gen_exports.py

# Fail if `__all__` or the TYPE_CHECKING imports do not match `_EXPORTS`.
exports-check:
    uv run python scripts/gen_exports.py --check

# Regenerate docs/api-reference.md from what the packages actually export.
# Commit the result; `api-reference-check` fails if it drifts.
api-reference:
    uv run python scripts/gen_api_reference.py

# Fail if the committed API reference is out of date with the code.
api-reference-check:
    #!/usr/bin/env bash
    set -euo pipefail
    uv run python scripts/gen_api_reference.py
    if ! git diff --quiet -- docs/api-reference.md; then
        echo "docs/api-reference.md is out of date. Run 'just api-reference' and commit." >&2
        git --no-pager diff -- docs/api-reference.md >&2
        exit 1
    fi

# Build the documentation site.
#
# Depends on `install` because `uv sync --extra X` *replaces* the extras in the
# venv rather than adding to them: the `uv sync --extra dev --extra django` that
# CLAUDE.md tells you to run before pytest silently removes zensical, and this
# recipe then dies with `error: Failed to spawn: zensical`. `install` syncs the
# full set, so it is idempotent and leaves the venv able to run the tests too.
docs: install
    uv run zensical build

# Serve the documentation locally on http://localhost:8000 (redirects to the
# /rakaia/ prefix, which is the GitHub Pages path in `site_url`).
docs-serve: install
    uv run zensical serve

# Run the full quality gate, mirroring CI.
# `typecheck` was excluded here while pyright still surfaced pre-existing
# Django ORM dynamism warnings. That stopped being true in #143 — pyright is a
# hard gate at zero errors in CI — so it belongs in the local gate too.
check: lint fmt-check typecheck test exports-check api-reference-check docs

# ---------------------------------------------------------------------------
# Release / publishing (dist name: rakaia-streams)
# ---------------------------------------------------------------------------

# Build the sdist + wheel into dist/ (clears stale artifacts first)
build:
    rm -rf dist/
    uv build
    uvx twine check dist/*

# Tag the current pyproject version and push it — this triggers .github/workflows/publish.yml
release: check build
    #!/usr/bin/env bash
    set -euo pipefail
    version="$(uv run --no-project python -c \
        'import tomllib,pathlib; print(tomllib.loads(pathlib.Path("pyproject.toml").read_text())["project"]["version"])')"
    if [ -n "$(git status --porcelain)" ]; then
        echo "Working tree is dirty — commit before releasing." >&2
        exit 1
    fi
    echo "Tagging v${version} and pushing (CI publishes to PyPI)."
    git tag "v${version}"
    git push origin "v${version}"

# Upload dist/ to TestPyPI by hand (needs a TestPyPI token; CI is the normal path)
publish-test: build
    uvx twine upload --repository testpypi dist/*

# ---------------------------------------------------------------------------
# Cleanup
# ---------------------------------------------------------------------------

# Remove Python caches, the chat sample's SQLite DB, and collected statics
clean:
    -find . -type d -name __pycache__ -prune -exec rm -rf {} +
    -find . -type d -name .pytest_cache -prune -exec rm -rf {} +
    -find . -type f -name "*.pyc" -delete
    -rm -f {{CHAT_DIR}}/db.sqlite3
    -rm -rf {{CHAT_DIR}}/staticfiles/
    -rm -f {{POLYGLOT_DIR}}/db.sqlite3
    -rm -rf {{POLYGLOT_DIR}}/staticfiles/
    -rm -rf site/

# Tear down everything: stop Redis container and clean caches
nuke: redis-destroy clean
