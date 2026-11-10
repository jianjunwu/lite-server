# AGENTS.md — Agent Notes

Agent Notes are durable design records (RFC/ADR-style). Read the rules in
[README.md](README.md) before creating or moving one.

- Write a note only for lasting decision rationale that code, tests, and
  `docs/` do not explain. Mechanical and local UI edits are exempt.
- Every new note triggers a supersession search: update the existing owner,
  cross-link a partial supersession, or consolidate a fully superseded note.
- Keep `implemented/` notes current with shipped facts (paths, names, defaults)
  in the same change that moves them. Never rewrite the decision itself.
- Relative links in active notes must resolve on disk; the gate checks inline
  links and reference definitions and ignores code examples and external URLs.
- Archived notes are frozen: never edit, move, translate, or delete them, and
  never treat them as current authority.

Run `python tools/verify_agent_notes.py` before opening a PR.
