# Agent Note: Durable design decisions use Agent Notes under .agents/notes/

Status: implemented

## Problem

Substantial design work for lite-server accumulated in chat, local plan files,
and PR descriptions. `.claude/` is gitignored in this repository, so a plan
written there is invisible to other machines and agents; `docs/` is user-facing
and mirrors `docs/zh/`, so it is the wrong home for developer decision
rationale. Without a durable record of the alternatives and trade-offs, later
agents re-propose rejected designs and cannot tell which mechanism owns a
decision.

## Decision

Durable design rationale lives in `.agents/notes/` as Agent Notes, with the
lifecycle, class, and skeletons defined in [README.md](../../README.md):

- `proposed/{class}/yyyy-mm-dd-topic.md` for work under review;
- `implemented/{class}/yyyy-mm-dd-topic.md` for shipped decisions;
- `rejected/{class}/yyyy-mm-dd-topic.md` for declined proposals, with a one-line
  reason;
- `archived/{class}/yyyy-mm-dd-topic.md` for frozen historical records.

`tools/verify_agent_notes.py` is the structural gate; the `agent-notes` job in
`.github/workflows/checks.yml` runs it. The gate checks paths, headers, required
sections, relative links, and the archive's SHA-256 manifest; it does not review
prose. `tools/new_agent_note.py` scaffolds a proposed or implemented note.

Notes are English-only in v1. Archived notes are sealed through
`archived/manifest.json`; the CI baseline ref makes the manifest append-only.

## Alternatives considered

**ADRs under `docs/adr/`.** A standard location with broad tooling support, but
it mixes developer decision records into the user-facing documentation tree
whose `docs/zh/` mirror is a contract. Rejected: the two audiences and
lifecycle rules differ.

**Local plans under `.claude/`.** Lowest friction and already in use, but
`.claude/` is gitignored here, so the plan disappears from every other checkout
and from CI. Rejected: it cannot carry a decision across sessions or
contributors.

**Free-form prose in PR descriptions or `docs/`.** Rejected: no status, no
supersession discipline, and no way to mechanically find an open proposal or a
rejected alternative.

**The full upstream `deepseek-harness` variant (bilingual twins, i18n sidecars,
semantic archive skill).** Rejected for v1: the corpus starts at zero, so the
bilingual pairing gate and semantic archive tooling cost more than they return.
The lifecycle, skeletons, alternatives requirement, and frozen archive were
kept; translation and semantic pruning can be added when the corpus is large
enough to need them.

## Consequences

A proposal now has a durable home and a status that is visible in the path.
Implemented notes must be updated in the same change that moves code, which adds
a small maintenance cost to refactors that rename paths or defaults. The archive
manifest must be resealed with `--seal-archive` whenever a note is archived, and
CI compares it with the PR base so an existing seal cannot be rewritten.

The corpus starts empty; seeding is limited to decisions whose rationale is
reconstructible from the repository, so no history is invented. The gate
deliberately checks structure only, so prose quality remains a review concern.

## Verification

- `python tools/verify_agent_notes.py`
- `python/tests/test_agent_notes.py`
- CI job `agent-notes` in `.github/workflows/checks.yml`
