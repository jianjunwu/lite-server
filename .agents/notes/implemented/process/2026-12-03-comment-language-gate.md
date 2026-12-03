# Agent Note: Comment/doc language gate with a shrinking baseline

Status: implemented

## Problem

`CLAUDE.md` requires English code, comments and docstrings, with Chinese
confined to `docs/zh/`, but nothing enforced it. A tree scan at 0.9.0 found
2206 CJK comment/doc lines across 133 tracked files — 159 in
`tests/integration_test.rs`, 135 in `crates/engine/src/metrics/prometheus.rs`,
and debt in manifests and workflow comments as well. Review-time policing does
not scale, and a cold English-only CI gate would have blocked every change.

## Decision

`tools/check_comment_language.py` scans every tracked file and flags CJK text
in comment/docstring position only:

- Rust line/doc/block comments (nested blocks, literals skipped);
- Python `#` comments plus module/class/function docstrings (`tokenize` and
  `ast`, not regex);
- Markdown/HTML prose (fenced code blocks skipped);
- TOML/YAML/shell `#` comments and proto/JS/TS comments.

String literals are never scanned: user-facing Chinese messages and test
fixtures stay legal. The judgement covers Hangul Jamo, CJK radicals through
unified ideographs (which includes Hiragana and Katakana), Hangul syllables,
compatibility ideographs, fullwidth forms and supplementary ideographic planes.

`docs/zh/`, `*_zh.md`, generated protobuf modules and the WebUI static build
are exempt. A Markdown line that links to a `zh/` or `_zh.md` target (the
language-switcher line) is exempt, and `comment-language: allow` exempts the
line below it or itself when a comment genuinely must quote CJK text.

The initial migration froze 2206 legacy lines in a per-file ratchet baseline
with an owner and an expiry, mirroring the file-size ratchet. The 0.9.0 cleanup
brought every entry to zero, so the baseline was deleted and the gate is now
absolute: any CJK in a tracked comment or docstring fails. `--write-baseline`
remains for a future migration, but it still refuses to baseline a new
violation. The gate runs as its own `comment-language` job in `checks.yml`;
[self-tests](../../../../tools/tests/test_check_comment_language.py) cover
extraction, exemptions and ratchet semantics.

## Alternatives considered

**Diff-only check of added lines.** This avoids the baseline but needs a
base-ref per CI event, breaks on force-push and renames, and lets untouched
files drift. The whole-tree scan is deterministic and runs identically on a
developer machine.

**Cold absolute gate with a mass cleanup first.** Rejected: 2206 lines across
133 files would block every open change for a mechanical rewrite, and the
cleanup is safer done incrementally with ownership.

**Regex extraction for every language.** Rejected for Python, where `#` inside
strings and docstrings need tokenizer/AST handling; kept as hand-written
character scanners elsewhere because the alternatives either miss comments
inside literals or false-positive on them.

**Also shipping the rule-family gate now.** LoomOffice pairs its language gate
with a path-scoped regex rule gate (forbidden phases, required safety comments).
Deferred until the language baseline is empty; stacking two new gates would
make one change responsible for too much.

## Consequences

New CJK in a comment or doc fails immediately, including in code a contributor
did not otherwise touch. During the migration, fixing a file required a
same-change baseline edit, visible in review; with the baseline gone there is no
longer an exemption path. The baseline was a count, not a line fingerprint, so
during the migration swapping one Chinese comment for another at the same count
passed — the ratchet governed volume, not identity. The scanner is heuristic:
JS regex literals and
indented Markdown code blocks are not special-cased, and fullwidth punctuation
inside an English comment counts as CJK. Those false positives are rare and
fixable by rewording or the allow marker.

## Verification

`python tools/check_comment_language.py` reports zero findings with the baseline
removed; `python -m unittest discover -s tools/tests -p 'test_*.py'` covers the
18 tool self-tests, including shrink/grow/expiry and string-literal immunity.
