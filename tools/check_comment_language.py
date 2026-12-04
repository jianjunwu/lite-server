#!/usr/bin/env python3
"""Enforce English-only comments, docstrings and documentation prose.

The scope is *comment text*, never string literals, so user-facing Chinese
messages and test fixtures are unaffected. The gate scans every tracked file
and reports CJK characters found in:

* Rust line, doc and block comments (nested block comments included);
* Python ``#`` comments and module/class/function docstrings;
* Markdown/HTML prose (fenced code blocks and language-switcher links skipped);
* TOML/YAML/shell ``#`` comments and proto/JS/TS comments.

``docs/zh/`` and ``*_zh.md`` are exempt because the repository mirrors its
core docs in Chinese. Generated protobuf modules are exempt because they must
not be hand-edited.

The gate is absolute: any tracked CJK comment/docstring outside the exemptions
fails. A transitional ratchet baseline (``tools/comment-language-baseline.json``)
can freeze legacy debt during a migration — a file may not grow past its count,
must lower it in the same change when it shrinks, and the file is deleted once
empty. This repository's baseline was cleared and removed.

Usage:
    python tools/check_comment_language.py
    python tools/check_comment_language.py --write-baseline
    python tools/check_comment_language.py --report
"""

from __future__ import annotations

import argparse
import ast
import io
import json
import re
import subprocess
import sys
import tokenize
from dataclasses import dataclass
from pathlib import Path

DEFAULT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_BASELINE = Path("tools/comment-language-baseline.json")
DEFAULT_EXPIRY = "0.10.0"

# CJK blocks: Hangul Jamo, CJK radicals through unified ideographs (this span
# also covers Hiragana, Katakana and Bopomofo), Hangul syllables, compatibility
# ideographs, fullwidth forms, and the supplementary ideographic planes.
CJK_RANGES = (
    (0x1100, 0x11FF),
    (0x2E80, 0x9FFF),
    (0xAC00, 0xD7FF),
    (0xF900, 0xFAFF),
    (0xFF00, 0xFFEF),
    (0x20000, 0x2FA1F),
)

EXEMPT_PREFIXES = (
    "docs/zh/",
    "python/lite_server/webui/static/",
)
EXEMPT_SUFFIXES = ("_zh.md",)
GENERATED_PATTERNS = (re.compile(r"^python/lite_server/proto/.*_pb2.*\.py$"),)

LANG_SWITCHER = re.compile(r"\[[^\]]*\]\([^)]*(?:_zh\.md|/zh/|\bzh/)")
ALLOW_MARKER = re.compile(r"comment-language:\s*allow\b")

C_FAMILY = {".rs": "rust", ".proto": "c", ".js": "js", ".mjs": "js", ".cjs": "js"}
C_FAMILY.update({".ts": "js", ".tsx": "js"})
HASH_FAMILY = {".py": "python", ".toml": "hash", ".yaml": "hash", ".yml": "hash", ".sh": "hash"}
DOC_FAMILY = {".md": "doc", ".html": "doc", ".htm": "doc"}

RUST_RAW_START = re.compile(r'(?:b|c)?r(#*)"')
CHAR_LITERAL = re.compile(r"'(?:\\.|[^\\'\n])'")


@dataclass(frozen=True)
class Finding:
    path: str
    line: int
    text: str


def kind_for(path: str) -> str | None:
    suffix = Path(path).suffix
    return C_FAMILY.get(suffix) or HASH_FAMILY.get(suffix) or DOC_FAMILY.get(suffix)


def has_cjk(text: str) -> bool:
    for char in text:
        codepoint = ord(char)
        for low, high in CJK_RANGES:
            if low <= codepoint <= high:
                return True
    return False


def _split_segment(segments: list[tuple[int, str]], start_line: int, text: str) -> None:
    for offset, part in enumerate(text.split("\n")):
        if part.strip():
            segments.append((start_line + offset, part))


def extract_c_family(source: str, *, rust: bool, js: bool) -> list[tuple[int, str]]:
    """Return comment segments as ``(line, text)`` while skipping literals."""
    segments: list[tuple[int, str]] = []
    length = len(source)
    index = 0
    line = 1

    while index < length:
        char = source[index]

        if char == "\n":
            line += 1
            index += 1
            continue

        if source.startswith("//", index):
            end = source.find("\n", index)
            end = length if end == -1 else end
            _split_segment(segments, line, source[index + 2 : end])
            index = end
            continue

        if source.startswith("/*", index):
            start_line = line
            depth = 1
            position = index + 2
            while position < length and depth > 0:
                if source.startswith("/*", position):
                    depth += 1
                    position += 2
                elif source.startswith("*/", position):
                    depth -= 1
                    position += 2
                else:
                    if source[position] == "\n":
                        line += 1
                    position += 1
            end = position - 2 if depth == 0 else position
            _split_segment(segments, start_line, source[index + 2 : end])
            index = position
            continue

        if rust and char in "bc":
            raw = RUST_RAW_START.match(source, index)
            if raw is not None and (index == 0 or not (source[index - 1].isalnum() or source[index - 1] == "_")):
                terminator = '"' + raw.group(1)
                end = source.find(terminator, raw.end())
                end = length if end == -1 else end + len(terminator)
                line += source.count("\n", index, end)
                index = end
                continue

        if char == '"' or (not rust and char == "'"):
            quote = char
            position = index + 1
            while position < length:
                if source[position] == "\\":
                    position += 2
                    continue
                if source[position] == quote:
                    position += 1
                    break
                if not rust and source[position] == "\n":
                    break
                position += 1
            position = min(position, length)
            line += source.count("\n", index, position)
            index = position
            continue

        if js and char == "`":
            position = index + 1
            while position < length:
                if source[position] == "\\":
                    position += 2
                    continue
                if source[position] == "`":
                    position += 1
                    break
                position += 1
            position = min(position, length)
            line += source.count("\n", index, position)
            index = position
            continue

        if rust and char == "'":
            literal = CHAR_LITERAL.match(source, index)
            index = literal.end() if literal is not None else index + 1
            continue

        index += 1

    return segments


def extract_hash(source: str) -> list[tuple[int, str]]:
    """Return ``#`` comments while honoring quoted strings on the same line."""
    segments: list[tuple[int, str]] = []
    for line_number, line in enumerate(source.splitlines(), start=1):
        quote: str | None = None
        position = 0
        while position < len(line):
            char = line[position]
            if quote is not None:
                if char == "\\":
                    position += 2
                    continue
                if char == quote:
                    quote = None
            elif char in "\"'":
                quote = char
            elif char == "#":
                segments.append((line_number, line[position:]))
                break
            position += 1
    return segments


def extract_python(source: str) -> list[tuple[int, str]]:
    segments: list[tuple[int, str]] = []
    try:
        tokens = list(tokenize.generate_tokens(io.StringIO(source).readline))
    except (tokenize.TokenError, SyntaxError, IndentationError):
        tokens = []
    for token in tokens:
        if token.type == tokenize.COMMENT:
            segments.append((token.start[0], token.string))
    segments.extend(_python_docstrings(source))
    return segments


def _python_docstrings(source: str) -> list[tuple[int, str]]:
    try:
        tree = ast.parse(source)
    except (SyntaxError, ValueError):
        return []
    segments: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        body = getattr(node, "body", [])
        if not body:
            continue
        first = body[0]
        if not (isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant)):
            continue
        if not isinstance(first.value.value, str):
            continue
        segment = ast.get_source_segment(source, first.value)
        if segment is not None:
            _split_segment(segments, first.value.lineno, segment)
    return segments


def extract_doc(source: str) -> list[tuple[int, str]]:
    segments: list[tuple[int, str]] = []
    fence: str | None = None
    for line_number, line in enumerate(source.splitlines(), start=1):
        stripped = line.lstrip()
        if stripped.startswith("```") or stripped.startswith("~~~"):
            marker = stripped[:3]
            if fence is None:
                fence = marker
            elif fence == marker:
                fence = None
            continue
        if fence is None:
            segments.append((line_number, line))
    return segments


EXTRACTORS = {
    "rust": lambda source: extract_c_family(source, rust=True, js=False),
    "c": lambda source: extract_c_family(source, rust=False, js=False),
    "js": lambda source: extract_c_family(source, rust=False, js=True),
    "hash": extract_hash,
    "python": extract_python,
    "doc": extract_doc,
}


def is_exempt(path: str) -> bool:
    if path.startswith(EXEMPT_PREFIXES) or path.endswith(EXEMPT_SUFFIXES):
        return True
    return any(pattern.match(path) for pattern in GENERATED_PATTERNS)


def _marked_allow(raw_lines: list[str], line_number: int) -> bool:
    for offset in (-1, 0, 1):
        index = line_number - 1 + offset
        if 0 <= index < len(raw_lines) and ALLOW_MARKER.search(raw_lines[index]):
            return True
    return False


def find_in_file(root: Path, relative: str) -> list[Finding]:
    kind = kind_for(relative)
    if kind is None or is_exempt(relative):
        return []
    path = root / relative
    if not path.is_file():
        return []
    try:
        source = path.read_bytes().decode("utf-8", errors="replace")
    except OSError:
        return []
    raw_lines = source.splitlines()
    findings: list[Finding] = []
    for line_number, text in EXTRACTORS[kind](source):
        if not has_cjk(text):
            continue
        if kind == "doc" and LANG_SWITCHER.search(raw_lines[line_number - 1]):
            continue
        if _marked_allow(raw_lines, line_number):
            continue
        findings.append(Finding(relative, line_number, text.strip()))
    return findings


def git_files(root: Path) -> list[str]:
    result = subprocess.run(
        ["git", "-C", str(root), "ls-files", "-z"],
        capture_output=True,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(result.stderr.decode("utf-8", errors="replace").strip())
    return sorted(part.decode("utf-8", errors="replace") for part in result.stdout.split(b"\0") if part)


def collect(root: Path, files: list[str] | None = None) -> dict[str, list[Finding]]:
    found: dict[str, list[Finding]] = {}
    for relative in files if files is not None else git_files(root):
        findings = find_in_file(root, relative)
        if findings:
            found[relative] = findings
    return found


def load_baseline(path: Path) -> dict:
    if not path.is_file():
        return {"version": 1, "files": {}}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"{path}: {exc}") from exc
    if not isinstance(data, dict) or data.get("version") != 1:
        raise ValueError(f"{path}: `version` must be 1")
    if not isinstance(data.get("files"), dict):
        raise ValueError(f"{path}: `files` must be an object")
    return data


def derive_owner(path: str) -> str:
    parts = path.split("/")
    if parts[0] in ("crates", "facades", "python") and len(parts) > 1:
        return f"{parts[0]}/{parts[1]}"
    if len(parts) > 1:
        return parts[0]
    return "root"


def workspace_version(root: Path) -> str:
    text = (root / "Cargo.toml").read_text(encoding="utf-8")
    in_section = False
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("["):
            in_section = stripped == "[workspace.package]"
        elif in_section:
            match = re.match(r'version\s*=\s*"([^"]+)"', stripped)
            if match is not None:
                return match.group(1)
    raise ValueError("Cargo.toml: [workspace.package] version not found")


def version_tuple(text: str) -> tuple[int, int, int]:
    match = re.match(r"^(\d+)\.(\d+)\.(\d+)", text.strip())
    if match is None:
        raise ValueError(f"not a version: {text!r}")
    return (int(match.group(1)), int(match.group(2)), int(match.group(3)))


def check(root: Path, baseline_path: Path, files: list[str] | None = None) -> list[str]:
    try:
        baseline = load_baseline(baseline_path)
    except ValueError as exc:
        return [str(exc)]
    current_version = version_tuple(workspace_version(root))
    entries = baseline["files"]
    found = collect(root, files)
    errors: list[str] = []

    for path, findings in sorted(found.items()):
        entry = entries.get(path)
        if entry is None:
            errors.append(
                f"{path}: {len(findings)} CJK comment/doc line(s); rewrite them "
                "in English or move the text into a string literal"
            )
            errors.extend(f"  {item.path}:{item.line}: {item.text}" for item in findings[:5])
            continue
        count = entry.get("count")
        if not isinstance(count, int) or count <= 0:
            errors.append(f"{path}: baseline `count` must be a positive integer")
            continue
        if len(findings) > count:
            errors.append(
                f"{path}: grew from {count} to {len(findings)} CJK line(s); the "
                "ratchet only moves down"
            )
            errors.extend(f"  {item.path}:{item.line}: {item.text}" for item in findings[:5])
        elif len(findings) < count:
            errors.append(
                f"{path}: shrank to {len(findings)} CJK line(s); lower the "
                f"baseline from {count} in the same change (--write-baseline)"
            )
        owner = entry.get("owner")
        expires = entry.get("expires")
        if not isinstance(owner, str) or not owner.strip():
            errors.append(f"{path}: baseline entry is missing `owner`")
        if not isinstance(expires, str) or not expires.strip():
            errors.append(f"{path}: baseline entry is missing `expires`")
            continue
        try:
            expired = version_tuple(expires) <= current_version
        except ValueError as exc:
            errors.append(f"{path}: baseline expiry: {exc}")
            continue
        if expired:
            errors.append(
                f"{path}: baseline expired at {expires} (current "
                f"{workspace_version(root)}); fix the file or extend the expiry"
            )

    for path in sorted(set(entries) - set(found)):
        if (root / path).is_file():
            errors.append(
                f"{path}: shrank to 0 CJK line(s); remove the baseline entry "
                "(--write-baseline)"
            )
        else:
            errors.append(f"{path}: stale baseline entry (file is missing); remove it")

    return errors


def write_baseline(root: Path, baseline_path: Path, files: list[str] | None = None) -> int:
    found = collect(root, files)
    counts = {path: len(findings) for path, findings in found.items()}
    initial = not baseline_path.is_file()
    existing = {} if initial else load_baseline(baseline_path)["files"]

    if not initial:
        refused = []
        for path, count in counts.items():
            previous = existing.get(path)
            if previous is None:
                refused.append(f"{path}: new violation ({count}); fix it instead of baselining")
            elif count > int(previous.get("count", 0)):
                refused.append(
                    f"{path}: grew from {previous.get('count')} to {count}; the ratchet only moves down"
                )
        if refused:
            print("check-comment-language: refusing to write the baseline:", file=sys.stderr)
            for item in refused:
                print(f"  {item}", file=sys.stderr)
            return 1

    files_out: dict[str, dict] = {}
    for path, count in sorted(counts.items()):
        previous = existing.get(path, {})
        files_out[path] = {
            "count": count,
            "owner": previous.get("owner", derive_owner(path)),
            "expires": previous.get("expires", DEFAULT_EXPIRY),
        }
    baseline_path.parent.mkdir(parents=True, exist_ok=True)
    baseline_path.write_text(
        json.dumps({"version": 1, "files": files_out}, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    print(f"check-comment-language: wrote {len(files_out)} baseline entr(ies) to {baseline_path}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=DEFAULT_ROOT, help="repository root")
    parser.add_argument("--baseline", type=Path, default=None, help="baseline path")
    parser.add_argument(
        "--write-baseline",
        action="store_true",
        help="lower/remove baseline entries from the current tree and exit",
    )
    parser.add_argument("--report", action="store_true", help="print per-file counts and exit")
    args = parser.parse_args(argv)
    root = args.root.resolve()
    baseline_path = args.baseline or (root / DEFAULT_BASELINE)

    try:
        if args.write_baseline:
            return write_baseline(root, baseline_path)

        if args.report:
            found = collect(root)
            for path, findings in sorted(found.items()):
                print(f"{len(findings):5d}  {path}")
            print(f"total: {sum(len(items) for items in found.values())}")
            return 0

        errors = check(root, baseline_path)
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"check-comment-language: {exc}", file=sys.stderr)
        return 1
    if errors:
        print("check-comment-language: violations found:", file=sys.stderr)
        for error in errors:
            print(f"  {error}", file=sys.stderr)
        print(
            "Comments and docstrings must be English-only outside docs/zh/ and "
            "*_zh.md. Move CJK text into string literals (user-facing text) or "
            "rewrite it in English.",
            file=sys.stderr,
        )
        return 1
    print("check-comment-language: comments and docs are English-only.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
