# Releasing rakaia

Read before preparing or tagging a release, or when a change adds a setting, a management
command or a public name. These rules exist because the five files below drifted apart
across `0.3.0`/`0.3.1` and again in `0.7.0`.

## A release updates five files, and a PR updates the first of them

- `CHANGELOG.md` — for anything a consumer of the library could notice, under
  `[Unreleased]`, in the PR that makes the change. Repo tooling is out of scope
  by long precedent: the uv pin, the lint config and the CI matrix have never
  been changelogged, because the file documents the library, not the workshop.
  Never leave `[Unreleased]` absent: the release-prep PR renames it and
  immediately adds an empty one back. Reconstructing a release from the git log
  at tag time is how `whats-new.md` got skipped for two releases.
- `UPGRADING.md` — if anything breaks, *or* if something works differently in a
  way that fails quietly. A trap that raises nothing (changing `RAKAIA_STORE`
  moves no data) belongs here even though it breaks no signature.
- `docs/whats-new.md` — if a headline capability landed. It is a **cumulative**
  tour: append a numbered section, never rewrite the earlier ones. Every
  section owes the reader a problem, a snippet, and a one-command demo — and
  when no example covers the capability yet, name the tests that prove it
  instead of inventing a command, the way section 18 does.
- `docs/examples.md` — if an example changed, and always check *Known gaps*.
  A new public API with no example is a gap; say so there rather than letting
  the matrix imply coverage that does not exist.
- `okf/` — the machine-readable bundle. A new name, setting or command goes in
  the concept page that owns it, and every such edit gets a dated entry in
  `okf/log.md`. *Examples* are gated (`test_docs_names_resolve.py` fails
  when an `examples/` directory has no bundle page), and so are every `RAKAIA_*`
  setting and management command (`test_okf_covers_settings_and_commands.py`);
  a new exported name is not, so that one is on whoever writes the PR.

## A new setting or management command is a feature, not plumbing

The tour's *headline capability* test reads as an invitation to skip anything that sounds
internal, and that is how `0.7.0` shipped: paged catch-up reads, the event
stamp that can no longer contradict an event's position, and
`RAKAIA_PERMANENT_STREAMS` with `manage.py prune_orphan_events` all reached
`CHANGELOG.md` and none of them reached `docs/whats-new.md` or `okf/` until
after the tag. If a consumer would change a setting, run a command, or get a
different answer from the same call, it belongs in the tour and the bundle.
Nothing checks `docs/whats-new.md`, and `okf/` only for settings, commands and examples, so this is on whoever writes the PR;
the repair costs an afternoon of reading eleven commits back, which is what it
cost here.

## Tag a release `v<version>`, with the `v`

`publish.yml` triggers on `v*`
(plus a manual `workflow_dispatch`), so a tag named `0.4.0` publishes nothing — no failure, no output,
just an absent release that looks like a slow PyPI. Worth stating because the
sibling repos disagree: `formkit-ninja` tags `4.1.0` without a prefix, and
moving between the two in one sitting is how the wrong one gets typed.
