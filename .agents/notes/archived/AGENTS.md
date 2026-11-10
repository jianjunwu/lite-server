# AGENTS.md — Archived Agent Notes

Archived notes are frozen historical snapshots, not current authority. Never
edit, reformat, translate, rename, move, or delete a sealed artifact.

The only permitted archival change is: move an implemented note into
`archived/{class}/`, insert the identical `Archived: yyyy-mm-dd` line below
`Status: implemented`, repair or remove inbound links, and run
`python tools/verify_agent_notes.py --seal-archive`.

`manifest.json` is append-only. The verifier rejects missing, changed, or
unsealed artifacts and compares the manifest with the PR base commit in CI.
