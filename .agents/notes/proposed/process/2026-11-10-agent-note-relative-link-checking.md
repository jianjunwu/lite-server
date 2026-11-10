# Agent Note: Validate relative links in active Agent Notes

Status: proposed

## Problem

Agent Notes cross-reference each other and source files. When a note moves
between lifecycles, or a source path is renamed, relative links such as
`[topic](../../implemented/architecture/2026-08-09-single-rustls-ring-only.md)`
can rot silently. The structure gate checks note paths and sections but never
resolves link targets, so a moved note can leave a broken trail that only a
reader discovers.

## Proposal

Extend `tools/verify_agent_notes.py` to extract Markdown links from active notes
and verify that every relative link target exists:

- Parse inline links `[text](target)` and reference definitions; ignore images,
  absolute URLs, `mailto:`, and pure anchors (`#...`).
- Resolve relative targets against the note's directory, strip `#fragment` and
  `?query`, and require the file to exist.
- Ignore links inside fenced code blocks and inline code spans (`...`), since
  both are examples rather than live references.
- Skip archived notes: they are frozen and intentionally may cite history.
  Active notes may link into `archived/`.
- Report `file:line — broken relative link: target`.

Links to paths outside the repository (for example `../third-party/...`) remain
valid only if they resolve on disk; the gate never fetches external URLs.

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

## Acceptance criteria

- A broken relative link in an active note makes
  `python tools/verify_agent_notes.py` exit non-zero with the note path and line
  number.
- Valid relative links, external URLs, anchors, and links inside fenced code
  blocks pass.
- A note linking to an archived note passes when the archived file exists.
- `python/tests/test_agent_notes.py` covers the broken-link and ignored-link
  cases.

## Risks

Markdown parsing can produce false positives for unusual constructs; the gate
should ignore anything it cannot parse unambiguously rather than fail. Links to
generated or gitignored files would fail the on-disk check; those should be
written as prose, not links. The rule applies to active notes only, so archived
history is never rewritten.
