# Agent Note: Facades directory for publishable workspace crates

Status: proposed

## Problem

The 0.9.0 workspace extraction (see
[phased workspace extraction](../../implemented/process/2026-11-11-phased-workspace-extraction.md))
put every crate under `crates/`, mixing two kinds of members with different
audiences: short-named internal crates (`engine`, `transport-http`, `ids`)
that stay `publish = false`, and the public `lite-server-*` compatibility
facades that Rust worker authors depend on and that must stay publishable.
The single flat directory hides that distinction: nothing in the layout says
which crates are a supported public API and which are internal implementation,
and the long facade names sit awkwardly next to the short internal names the
extraction deliberately chose.

## Proposal

Split the workspace members by audience while keeping both public facades'
package and lib names unchanged:

- `crates/` holds the internal, short-named, `publish = false` crates.
- `facades/` (top level, next to `crates/`) holds the non-root publishable
  `lite-server-*` compatibility facades: `lite-server-worker` and
  `lite-server-worker-protocol` move there first. The root `lite-server`
  package stays at the repository root and is unaffected.
- `crates/lite-server-testkit` is renamed to `crates/testkit`; it is a
  dev-only harness, not a public facade, so it joins the internal crates
  under its short name.

The facade moves change no `Cargo.toml` `name` or `[lib]` name, so downstream
manifests, `use` paths, and the semver gate are untouched. Only the internal
testkit changes its package and lib name.

The move lands in stages. The first stage (this note's companion change)
makes the tooling facade-aware without moving anything:
`tools/check_architecture.py` discovers workspace members under both
`crates/` and `facades/`, `tools/check_file_size.py` scans both crate
containers, and `tools/check_comment_language.py` derives baseline owners
from `facades/<name>` the same way it does for `crates/<name>`. Later stages
move the directories, update the workspace manifest, and add a
`check_workspace.py` rule that pins public facades to `facades/` — that
enforcement must land with the moves so every intermediate commit stays
green.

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

## Acceptance criteria

- `workspace_crates`/`collect_edges` in `tools/check_architecture.py` cover a
  `facades/<name>/src` crate exactly like a `crates/<name>/src` crate, with
  unchanged module-graph semantics and name keys; the checked-in
  `module-graph.json` does not change in the tooling stage.
- `tools/check_file_size.py` measures Rust sources under `facades/` with the
  same per-crate scan roots as `crates/`.
- `tools/check_comment_language.py` derives `facades/<name>` as the baseline
  owner for paths under a facade.
- All existing gates stay green before and after each stage; the facade moves
  change no package name, lib name, or public API.
- When the moves land, `check_workspace.py` rejects a publishable
  `lite-server-*` member outside `facades/` (added in that stage, not before).

## Risks

- Tooling that hard-codes `crates/` outside the three gates updated here
  (scripts, CI snippets, editor tasks) could miss the moved crates; the move
  stage must grep for `crates/lite-server-` across the repository.
- During the staged rollout the repository briefly has tooling that accepts
  `facades/` before any crate lives there; that is harmless but means the
  directory contract is only enforced once the placement rule lands with the
  moves.
- The change knowingly gives up a single flat crate directory; navigating the
  workspace now requires knowing the internal/public split, which the
  placement rule and this note must keep unambiguous.
