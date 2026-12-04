#!/usr/bin/env python3
"""Enforce the Rust file-size ratchet.

Every Rust file stays at or below 1000 non-comment, non-blank lines. Files that
already exceed the limit are recorded in ``tools/file-size-baseline.json`` with
an owner and an expiry version. A baseline value may only decrease, and the
entry must be removed once the file reaches the limit.

Production and inline ``#[cfg(test)]`` lines are reported separately for
planning, but the limit applies to the whole file. Sibling ``tests.rs`` files
are subject to the same limit.

Usage:
    python tools/check_file_size.py
    python tools/check_file_size.py --write-baseline
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path

try:  # Python 3.11+
    import tomllib
except ModuleNotFoundError:  # pragma: no cover - Python 3.10 (CI)
    import tomli as tomllib  # type: ignore[no-redef]

DEFAULT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_BASELINE = Path("tools/file-size-baseline.json")
LIMIT = 1000
SCAN_ROOTS = ("src", "tests", "benches", "examples", "benchmarks")
CRATE_SCAN_ROOTS = ("src", "tests", "benches", "examples")
# Internal crates live in crates/, publishable facades in facades/.
CRATE_CONTAINER_ROOTS = ("crates", "facades")

RAW_STRING_RE = re.compile(r'(?:b?r)(?P<hashes>#*)"')
CHAR_LITERAL_RE = re.compile(r"'(?:\\.|[^\\'\n])'")
CFG_TEST_RE = re.compile(r"#\[cfg\([^\n]*\btest\b[^\n]*\)\]")
TEST_MOD_RE = re.compile(r"\s*mod\s+[A-Za-z_][A-Za-z0-9_]*\s*\{")


@dataclass(frozen=True)
class FileSize:
    path: str
    total: int
    production: int

    @property
    def tests(self) -> int:
        return self.total - self.production


def strip_comments(source: str) -> str:
    """Blank comments while preserving strings and newlines."""
    out = list(source)
    length = len(source)
    index = 0
    while index < length:
        if source.startswith("//", index):
            end = source.find("\n", index)
            end = length if end == -1 else end
            for position in range(index, end):
                out[position] = " "
            index = end
            continue

        if source.startswith("/*", index):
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
                    position += 1
            for offset in range(index, position):
                if source[offset] != "\n":
                    out[offset] = " "
            index = position
            continue

        char = source[index]
        if char in ("b", "r") or source.startswith("br", index):
            raw = RAW_STRING_RE.match(source, index)
            if raw is not None:
                terminator = '"' + raw.group("hashes")
                end = source.find(terminator, raw.end())
                end = length if end == -1 else end + len(terminator)
                index = min(end, length)
                continue

        if char == '"':
            position = index + 1
            while position < length:
                if source[position] == "\\":
                    position += 2
                    continue
                if source[position] == '"':
                    position += 1
                    break
                position += 1
            index = min(position, length)
            continue

        if char == "'":
            literal = CHAR_LITERAL_RE.match(source, index)
            if literal is not None:
                index = literal.end()
                continue

        index += 1

    return "".join(out)


def blank_test_modules(source: str) -> str:
    """Blank inline ``#[cfg(test)] mod ... { ... }`` blocks.

    The input must already have comments stripped so braces are structural.
    """
    out = list(source)
    for match in CFG_TEST_RE.finditer(source):
        if re.search(r"\bnot\s*\(\s*test\s*\)", match.group(0)):
            continue
        module = TEST_MOD_RE.match(source, match.end())
        if module is None:
            continue
        brace = source.index("{", module.start())
        depth = 0
        position = brace
        while position < len(source):
            if source[position] == "{":
                depth += 1
            elif source[position] == "}":
                depth -= 1
                if depth == 0:
                    position += 1
                    break
            position += 1
        for offset in range(match.start(), position):
            if source[offset] != "\n":
                out[offset] = " "
    return "".join(out)


def count_non_blank(text: str) -> int:
    return sum(1 for line in text.splitlines() if line.strip())


def measure(path: Path, relative: str) -> FileSize:
    source = path.read_text(encoding="utf-8")
    without_comments = strip_comments(source)
    production = count_non_blank(blank_test_modules(without_comments))
    return FileSize(relative, count_non_blank(without_comments), production)


def scan(root: Path, relative: str) -> list[FileSize]:
    sizes: list[FileSize] = []
    base = root / relative
    if not base.exists():
        return sizes
    for path in sorted(base.rglob("*.rs")):
        sizes.append(measure(path, path.relative_to(root).as_posix()))
    return sizes


def scan_roots(root: Path) -> list[FileSize]:
    sizes: list[FileSize] = []
    for relative in SCAN_ROOTS:
        sizes.extend(scan(root, relative))
    for container in CRATE_CONTAINER_ROOTS:
        container_dir = root / container
        if not container_dir.is_dir():
            continue
        for crate_dir in sorted(path for path in container_dir.iterdir() if path.is_dir()):
            for relative in CRATE_SCAN_ROOTS:
                sizes.extend(scan(root, f"{container}/{crate_dir.name}/{relative}"))
    return sorted(sizes, key=lambda size: size.path)


def load_baseline(path: Path) -> dict:
    if not path.is_file():
        return {"version": 1, "limit": LIMIT, "files": {}}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"{path}: {exc}") from exc
    if not isinstance(data, dict) or data.get("version") != 1:
        raise ValueError(f"{path}: `version` must be 1")
    if not isinstance(data.get("files"), dict):
        raise ValueError(f"{path}: `files` must be an object")
    return data


def version_tuple(text: str) -> tuple[int, int, int]:
    match = re.match(r"^(\d+)\.(\d+)\.(\d+)", text.strip())
    if match is None:
        raise ValueError(f"not a version: {text!r}")
    return tuple(int(part) for part in match.groups())  # type: ignore[return-value]


def workspace_version(root: Path) -> str:
    manifest_path = root / "Cargo.toml"
    manifest = tomllib.loads(manifest_path.read_text(encoding="utf-8"))
    return manifest["workspace"]["package"]["version"]


def check(root: Path, baseline_path: Path) -> list[str]:
    errors: list[str] = []
    try:
        baseline = load_baseline(baseline_path)
    except ValueError as exc:
        return [str(exc)]
    current_version = version_tuple(workspace_version(root))
    entries = baseline["files"]

    sizes = scan_roots(root)
    by_path = {size.path: size for size in sizes}

    for size in sizes:
        entry = entries.get(size.path)
        if entry is None:
            if size.total > LIMIT:
                errors.append(
                    f"{size.path}: {size.total} non-comment lines exceeds the "
                    f"{LIMIT}-line limit; split it or add a baseline entry "
                    "with an owner and expiry"
                )
            continue
        baseline_lines = entry.get("lines")
        if not isinstance(baseline_lines, int) or baseline_lines <= LIMIT:
            errors.append(
                f"{size.path}: baseline must be an integer above {LIMIT} "
                "(remove the entry once the file fits)"
            )
            continue
        if size.total > baseline_lines:
            errors.append(
                f"{size.path}: grew from {baseline_lines} to {size.total} "
                "non-comment lines; the ratchet only moves down"
            )
        elif size.total < baseline_lines:
            errors.append(
                f"{size.path}: shrank to {size.total} lines; lower the baseline "
                f"from {baseline_lines} in the same change"
            )
        owner = entry.get("owner")
        expires = entry.get("expires")
        if not isinstance(owner, str) or not owner.strip():
            errors.append(f"{size.path}: baseline entry is missing `owner`")
        if not isinstance(expires, str) or not expires.strip():
            errors.append(f"{size.path}: baseline entry is missing `expires`")
            continue
        try:
            expired = version_tuple(expires) <= current_version
        except ValueError as exc:
            errors.append(f"{size.path}: baseline expiry: {exc}")
            continue
        if expired:
            errors.append(
                f"{size.path}: baseline expired at {expires} (current "
                f"{workspace_version(root)}); split the file or extend with "
                "a documented reason"
            )

    for path in sorted(set(entries) - set(by_path)):
        errors.append(
            f"{path}: stale baseline entry (file is missing); remove it"
        )

    return errors


def write_baseline(root: Path, baseline_path: Path) -> None:
    existing = load_baseline(baseline_path)["files"]
    files: dict[str, dict] = {}
    for size in scan_roots(root):
        if size.total <= LIMIT:
            continue
        previous = existing.get(size.path, {})
        files[size.path] = {
            "lines": size.total,
            "owner": previous.get("owner", "unassigned"),
            "expires": previous.get("expires", "0.10.0"),
        }
    baseline_path.parent.mkdir(parents=True, exist_ok=True)
    baseline_path.write_text(
        json.dumps(
            {"version": 1, "limit": LIMIT, "files": files},
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    print(f"check-file-size: wrote {len(files)} baseline entr(ies) to {baseline_path}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        default=DEFAULT_ROOT,
        help="repository root (default: repository root)",
    )
    parser.add_argument(
        "--baseline",
        type=Path,
        default=None,
        help=f"baseline path (default: <root>/{DEFAULT_BASELINE})",
    )
    parser.add_argument(
        "--write-baseline",
        action="store_true",
        help="rewrite the baseline from the current tree and exit",
    )
    parser.add_argument(
        "--report",
        action="store_true",
        help="print per-file production/test counts and exit",
    )
    args = parser.parse_args(argv)
    root = args.root.resolve()
    baseline_path = args.baseline or (root / DEFAULT_BASELINE)

    if args.write_baseline:
        write_baseline(root, baseline_path)
        return 0

    if args.report:
        for size in scan_roots(root):
            print(
                f"{size.total:5d} total {size.production:5d} production "
                f"{size.tests:5d} tests  {size.path}"
            )
        return 0

    errors = check(root, baseline_path)
    if errors:
        print("check-file-size: violations found:", file=sys.stderr)
        for error in errors:
            print(f"  {error}", file=sys.stderr)
        return 1
    print(
        f"check-file-size: every file is within the {LIMIT}-line ratchet."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
