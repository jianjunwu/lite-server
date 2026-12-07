# Agent Note: Facades directory for publishable workspace crates

Status: implemented

## Problem

The 0.9.0 workspace extraction (see
[phased workspace extraction](2026-11-11-phased-workspace-extraction.md))
put every crate under `crates/`, mixing two kinds of members with different
audiences: short-named internal crates (`engine`, `transport-http`, `ids`)
that stay `publish = false`, and the public `lite-server-*` compatibility
facades that Rust worker authors depend on and that must stay publishable.
The single flat directory hides that distinction: nothing in the layout says
which crates are a supported public API and which are internal implementation,
and the long facade names sit awkwardly next to the short internal names the
extraction deliberately chose.

## Decision

Workspace members are split by audience, with both public facades' package
and lib names unchanged:

- `crates/` holds the internal, short-named, `publish = false` crates.
- `facades/` (top level, next to `crates/`) holds the non-root publishable
  `lite-server-*` compatibility facades: `lite-server-worker` and
  `lite-server-worker-protocol` live there. The root `lite-server` package
  stays at the repository root and is unaffected.
- The dev-only contract-test harness, formerly `crates/lite-server-testkit`,
  is renamed to `crates/testkit`; it is not a public facade, so it joins the
  internal crates under a short name. It is the only crate whose package and
  lib name changed.

The facade moves changed no `Cargo.toml` `name` or `[lib]` name, so
downstream manifests, `use` paths, and the semver gate are untouched.

The gates are facade-aware: `tools/check_architecture.py` discovers
workspace members under both `crates/` and `facades/` with unchanged
module-graph semantics and name keys, `tools/check_file_size.py` scans both
crate containers with the same per-crate roots, and
`tools/check_comment_language.py` derives baseline owners from
`facades/<name>` the same way it does for `crates/<name>`.
`tools/check_workspace.py` pins the placement: a publishable `lite-server-*`
member outside `facades/` is rejected, and an internal crate under `facades/`
is rejected.

## Alternatives considered

- **Keep everything under `crates/` and mark facades by naming convention
  alone.** The `lite-server-` prefix already signals public API, but a
  convention enforced by nothing drifts; a directory boundary is visible in
  every path, diff, and glob, and lets tooling (architecture graph, file-size
  ratchet, ownership) treat the two audiences uniformly by location.
- **Move the facades into the internal crates as re-export modules.** This
  collapses the facade crates the extraction created on purpose: the public
  compatibility surface needs its own publishable crate with its own version
  and semver contract, separate from the internal implementation crate.
- **Rename public packages to match short internal names.** Rejected by the
  extraction note: the `lite-server-` prefix is the published compatibility
  promise, and renaming published crates breaks downstream users for no
  internal benefit.

## Consequences

The layout now states the audience contract: a path under `facades/` is a
supported public API, a path under `crates/` is internal implementation, and
the placement rule keeps that unambiguous. The cost is giving up a single
flat crate directory — navigating the workspace requires knowing the
internal/public split — and every piece of tooling that hard-codes `crates/`
had to become container-aware; the move was verified by grepping for
`crates/lite-server-` across the repository and reviewing the remaining hits.

Public facade package and lib names are unchanged, so downstream users and
the semver gate see no difference; only the internal testkit rename touched
a package name, and it is dev-only.
