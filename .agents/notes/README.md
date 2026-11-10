# Agent Notes

Agent Notes are durable design records: the **why** and **what we gave up** for
decisions that affect this codebase, written so a future agent can act without
re-litigating them. They are not user documentation — user-facing behavior lives
in `docs/`.

An Agent Note has two axes, both encoded in its **path**:
`{lifecycle}/{class}/yyyy-mm-dd-topic-title.md`.

This system is adapted from the `deepseek-harness` `.agents/notes` workflow. It
keeps the lifecycle, the fixed skeletons, and the archive discipline, but uses a
single language (English) and a small Python gate instead of the upstream
bilingual/toolchain-heavy implementation.

## Layout and naming

```
.agents/notes/
  README.md                     # these rules (authoritative)
  AGENTS.md                     # short pointer for agents
  TEMPLATE.proposed.md
  TEMPLATE.implemented.md
  proposed/{class}/yyyy-mm-dd-topic.md
  implemented/{class}/yyyy-mm-dd-topic.md
  rejected/{class}/yyyy-mm-dd-topic.md
  archived/{class}/yyyy-mm-dd-topic.md
  archived/AGENTS.md
  archived/manifest.json        # append-only seal of archived files
```

- `{lifecycle}` is one of `proposed`, `implemented`, `rejected`, or `archived`.
- `{class}` is one of the closed set below. A class directory is created on
  demand; it does not need to exist when unused.
- The date is when the topic was **first proposed**, not when it shipped. It
  does not change when the note moves between lifecycles.
- Cross-references use relative Markdown links, never bare prose or numbers.
- Do not add a centralized `INDEX.md`: the path is the index. Browse the
  lifecycle/class folders or search the repository.

## Lifecycles

- **`proposed/`** — a proposal reviewed before implementation; not built yet, or
  only partly built. May use future tense, plans, migration steps, and open
  questions.
- **`implemented/`** — the decision shipped. The file records what was decided
  and what was rejected, and is kept current with what actually shipped: when
  code later moves a file, renames a package, or changes a key/default, update
  the note in the same change (facts only — paths, names, structure — not the
  decision).
- **`rejected/`** — the proposal was considered and declined. The verdict lives
  on the `Status:` line. Keep a rejected note only while its rationale prevents
  a tempting, meaningful mistake; otherwise delete it.
- **`archived/`** — an implemented note that is complete, unlikely to guide
  future work, but still has historical decision value. Archived notes are
  frozen; see [Archive](#archive).

## Classification

| Class | What it covers |
|---|---|
| `feature` | A new user- or model-facing capability. |
| `bug-fix` | Corrects a defect or closes a gap a postmortem surfaced. |
| `simplification` | Removes code, behavior, or surface area without adding a capability. |
| `architecture` | A structural decision about the shipped source — how components relate, what the runtime vocabulary is. |
| `process` | Tooling, policy, or workflow around the code — gates, package management, vendoring — not runtime behavior. |
| `testing` | Test infrastructure and strategy. |

`architecture` is about the source we ship; `process` is about the surrounding
tooling and workflow. There is deliberately no `refactor` class: it overlaps
`simplification`, whose discriminator ("does observable behavior change?")
already covers it.

## When to write one

Add or update an Agent Note in the same PR only for **lasting decision rationale
that code, tests, and existing documentation do not explain**.

Write one for:

- a new capability whose shape involved a real trade-off;
- a bug fix whose root cause was non-obvious or whose fix required a structural
  choice;
- a removal or simplification that deletes behavior or surface area;
- an architecture decision (module boundary, ownership, wire/durable semantics,
  security rule);
- a process decision (CI gate, tooling, dependency policy, release workflow);
- a testing strategy or test-infrastructure decision.

Do **not** write one for:

- typos, formatting, or mechanical renames;
- local UI presentation or interaction tweaks;
- a change whose "why" is already fully carried by code, tests, or `docs/`;
- a decision already owned by an existing note — update that note instead.

An Agent Note is never edited into a *different decision*. Supersede it with a
new note and cross-link both, or consolidate the old note into its owner under
the rules below.

### From plan mode

When an approved plan is substantial enough to be a note, save it as a
`proposed/` note. The mapping is direct: plan problem/background → `## Problem`,
plan steps → `## Proposal`, rejected options → `## Alternatives considered`,
acceptance checks → `## Acceptance criteria`, risks → `## Risks`. When the work
ships, move the file to `implemented/` and rewrite it per the transition rules
below.

## File format

Every active note starts with exactly:

```markdown
# Agent Note: <title>

Status: <status>
```

followed by a blank line. The `Status:` value must agree with the folder:

- `Status: proposed`
- `Status: implemented`
- `Status: rejected — <why, in one line>`

The status carries no dates and no parentheticals. The rejection reason is the
one status with content, because the verdict is what readers come for.

Every active note opens its body with `## Problem`, written so it stands without
the solution. Recurring sections use the canonical names below; genuinely
bespoke technical sections may sit between the required ones.

### `proposed/`

```markdown
## Problem
## Proposal
...bespoke sections...
## Alternatives considered
## Acceptance criteria
## Risks
```

`## Proposal` is the intended change and may speak in the future tense.
`## Acceptance criteria` says what observable state means done. `## Risks`
covers both what could go wrong and what the change knowingly gives up.

### `implemented/`

```markdown
## Problem
## Decision
...bespoke sections...
## Alternatives considered
## Consequences
```

`## Decision` describes shipped reality in the present tense. `## Consequences`
records what the trade-off cost **and** bought. A `## Testing`, `## Verification`,
`## Deferred`, or `## Related` section is fine where it states present-tense
fact.

A proposal-era heading is rejected in an implemented note: `## Proposal`,
`## Plan`, `## Migration plan`, and `## Acceptance criteria` must be folded into
`## Decision`, `## Consequences`, or `## Verification` when the note moves.

### `rejected/`

A rejected note is the proposal, frozen: keep whatever proposal-time sections it
had, including `## Plan` or `## Acceptance criteria`. The verdict lives on the
`Status:` line. Only the header block, the `## Problem` opener, a `## Proposal`
section, and `## Alternatives considered` are mandatory.

### Alternatives considered — mandatory

Every active note carries `## Alternatives considered`: each genuine alternative
and why it lost — one bold-led paragraph per alternative, or a
`### Why not <X>?` subsection per contested one. A decision recorded without
what it beat invites re-litigation, which is the failure Agent Notes exist to
prevent.

Alternatives are recorded, never invented. If a pre-existing note's alternatives
cannot be reconstructed, leave the section out and record that gap in the PR
description rather than fabricating history.

Markdown headings inside fenced code blocks are ignored by the gate, so examples
may show the skeletons above.

### Relative links

Active notes are checked for relative Markdown links. Inline links
`[text](target)` and reference definitions `[id]: target` must resolve on disk,
relative to the note's directory. Fragments (`#...`) and queries (`?...`) are
stripped before the check, and percent-escapes are decoded.

The gate ignores images, absolute URLs, `mailto:`/other schemes, root-relative
(`/...`) and protocol-relative (`//...`) targets, and anything inside fenced
code blocks or inline code spans. Archived notes are not checked, so frozen
history is never rewritten; active notes may link into `archived/`.

A broken link fails with `link: <note>:<line> — broken relative link: <target>`.

## Moving between lifecycles

Moving a file means updating its `Status:` line and satisfying the destination
skeleton in the same change; the gate fails otherwise.

- **`proposed/` → `implemented/`**: rewrite `## Proposal` into a present-tense
  `## Decision`; fold `## Acceptance criteria` and `## Risks` into
  `## Consequences` (or a present-tense `## Verification` section); drop plans
  in favor of what shipped.
- **`proposed/` → `rejected/`**: add the one-line reason to `Status:` and freeze
  the file.
- **`implemented/` → `archived/`**: see [Archive](#archive).

## Supersession check

Every new note triggers a scoped search for older notes covering the same
decision, mechanism, or rejected alternative:

```sh
rg -l 'topic-or-symbol' .agents/notes
rg '^Status: (proposed|implemented)' .agents/notes
```

Then choose one outcome:

- **Partial supersession** — keep both notes, cross-link them, and update every
  fact that remains current.
- **Full supersession** — consolidate the old note into the new owner (preserve
  every unique rationale, alternative, consequence, verification, and named
  coverage gap), repair inbound links, and delete the old file in the same PR.
- **Obsolete proposal** — move it to `rejected/` with an honest reason.
- **Rejected note that no longer prevents a plausible mistake** — delete it.

Do not defer a known match to a later cleanup.

## Archive

Only `implemented/` notes can be archived. Archive a note when its decision is
complete, its rationale is unlikely to guide future work, but the record still
has historical value. Do not archive a note that should be deleted instead
(small UI adjustments or purely mechanical changes). Never archive a proposed
note: reject an obsolete proposal.

To archive:

1. Move `implemented/{class}/yyyy-mm-dd-topic.md` to
   `archived/{class}/yyyy-mm-dd-topic.md` — `implemented` is deliberately absent
   from the archive path.
2. Insert `Archived: yyyy-mm-dd` immediately below `Status: implemented`, using
   the archival date.
3. Run `python tools/verify_agent_notes.py --seal-archive`. This verifies every
   existing seal and appends the new file's SHA-256 to
   `archived/manifest.json`.
4. Repair or remove inbound links from active notes. An active note may link to
   an archived note only when it intentionally cites history.

Once sealed, an archived note is **frozen**: never edit, rename, reformat,
translate, or delete it, and never treat it as current authority. The manifest
is append-only. CI compares it with the PR base commit so a PR cannot rewrite an
existing seal.

Archive/deletion is semantic, not word-count- or age-based. Keep a note active
while its alternatives, ownership boundary, negative guarantee, durable/wire
semantics, security rule, or reintroduction condition still guides work.

## Commands

```sh
# Scaffold a note (proposed or implemented)
python tools/new_agent_note.py proposed architecture my-topic
python tools/new_agent_note.py implemented architecture my-topic --title "My topic"

# Verify structure, format, and archive seals
python tools/verify_agent_notes.py

# Seal newly archived notes into the manifest
python tools/verify_agent_notes.py --seal-archive

# Find open proposals / related notes
rg '^Status: proposed' .agents/notes
rg -l 'symbol-or-topic' .agents/notes
```

`rejected/` notes are created by moving a proposed note and editing its
`Status:` line; there is no separate generator.

## CI

The `agent-notes` job in `.github/workflows/checks.yml` runs
`python tools/verify_agent_notes.py`. It checks structure, relative links, and
archive seals, not prose quality. The verifier's own tests live in
`python/tests/test_agent_notes.py` and run with the normal pytest suite.
