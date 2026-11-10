# Agent Note: Relative links in active Agent Notes are validated

Status: implemented

## Problem

Agent Notes cross-reference each other and source files. When a note moves
between lifecycles, or a source path is renamed, relative links such as
`[topic](../../implemented/architecture/2026-08-09-single-rustls-ring-only.md)`
can rot silently. The structure gate checks note paths and sections but never
resolved link targets, so a moved note could leave a broken trail that only a
reader discovered.

## Decision

`tools/verify_agent_notes.py` checks relative links in every active note:

- inline links `[text](target)` and reference definitions `[id]: target` are
  resolved against the note's directory;
- fragments (`#...`) and queries (`?...`) are stripped, and percent-escapes are
  decoded before the existence check;
- images, absolute URLs, `mailto:` and other schemes, root-relative (`/...`) and
  protocol-relative (`//...`) targets are ignored;
- links inside fenced code blocks and inline code spans are ignored, because
  they are examples rather than live references;
- archived notes are not checked, so frozen history is never rewritten; active
  notes may link into `archived/`;
- a broken target fails with
  `link: <note>:<line> — broken relative link: <target>`.

The check runs inside the existing `agent-notes` CI job; no separate gate or
dependency was added.

## Alternatives considered

**Use `lychee` or another external link checker.** Rejected: it adds a
binary/network dependency and checks external URLs, neither of which the
structural gate needs. The broken links we care about are relative and local.

**Add a Node-based Markdown lint tool.** Rejected: this repository's docs
tooling is Python, and a Node dependency for one rule violates the "small gate"
constraint.

**Do nothing and rely on review.** Rejected: link rot is exactly the kind of
mechanical failure a gate handles better than a reviewer, and the verifier
already walks every active note.

## Consequences

Link rot now fails CI instead of surfacing to a reader. The parser is
intentionally conservative: it handles inline links and reference definitions,
and ignores constructs it cannot parse unambiguously (nested parentheses,
multiline definitions) rather than reporting false positives. Links to paths
outside the repository must still resolve on disk in CI, and links to generated
or gitignored files should be written as prose.

## Verification

- `python tools/verify_agent_notes.py`
- `python/tests/test_agent_notes.py` covers broken inline links, broken
  reference definitions, valid links with fragments and queries, external URLs,
  anchors, images, fenced code, inline code, and links into `archived/`.
