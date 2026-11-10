#!/usr/bin/env python3
"""Verify the Agent Note tree and the frozen archive.

This gate checks structure, headers, required sections, relative links, and
archive hashes. It does not judge prose. The rules are authoritative in
``.agents/notes/README.md``.

Usage:
    python tools/verify_agent_notes.py [--root PATH]
    python tools/verify_agent_notes.py [--root PATH] --seal-archive

``--seal-archive`` verifies every existing seal and appends hashes for newly
archived notes. It never changes or removes an existing entry.
"""

from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import os
import re
import subprocess
import sys
import urllib.parse
from pathlib import Path

LIFECYCLES = ("proposed", "implemented", "rejected")
CLASSES = (
    "feature",
    "bug-fix",
    "simplification",
    "architecture",
    "process",
    "testing",
)
ARCHIVED = "archived"
MANIFEST_NAME = "manifest.json"
ARCHIVE_AGENTS = "AGENTS.md"

DEFAULT_ROOT = Path(__file__).resolve().parents[1] / ".agents" / "notes"

ROOT_FILES = {
    "README.md",
    "AGENTS.md",
    "TEMPLATE.proposed.md",
    "TEMPLATE.implemented.md",
}

FILENAME_RE = re.compile(
    r"^(?P<year>\d{4})-(?P<month>\d{2})-(?P<day>\d{2})-"
    r"(?P<slug>[a-z0-9]+(?:-[a-z0-9]+)*)\.md$"
)
HASH_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
ARCHIVE_DATE_RE = re.compile(r"^Archived: (?P<date>\d{4}-\d{2}-\d{2})$")
TITLE_RE = re.compile(r"^# Agent Note: \S")

STATUS = {
    "proposed": re.compile(r"^Status: proposed$"),
    "implemented": re.compile(r"^Status: implemented$"),
    "rejected": re.compile(r"^Status: rejected — .+$"),
}

REQUIRED = {
    "proposed": (
        "## Proposal",
        "## Alternatives considered",
        "## Acceptance criteria",
        "## Risks",
    ),
    "implemented": (
        "## Decision",
        "## Alternatives considered",
        "## Consequences",
    ),
    "rejected": (
        "## Proposal",
        "## Alternatives considered",
    ),
}

BANNED_IMPLEMENTED = re.compile(
    r"^##\s+(?:proposal|plan|migration plan|acceptance criteria)\b",
    re.IGNORECASE,
)

INLINE_LINK_RE = re.compile(
    r"(?<!!)\[[^\]\n]*\]\(\s*(<[^>\n]*>|[^)\s]+)"
    r"(?:\s+(?:\"[^\"\n]*\"|'[^'\n]*'))?\s*\)"
)
REF_DEF_RE = re.compile(r"^\s{0,3}\[([^\]\n]+)\]:\s*(<[^>\n]*>|\S+)")
EXTERNAL_SCHEME_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*:")


def _line(lines: list[str], index: int) -> str:
    return lines[index] if index < len(lines) else ""


def _iter_prose_numbered(lines: list[str]):
    """Yield (1-based line number, line) outside fenced code blocks."""
    in_fence = False
    for index, line in enumerate(lines, start=1):
        stripped = line.lstrip()
        if stripped.startswith("```") or stripped.startswith("~~~"):
            in_fence = not in_fence
            continue
        if not in_fence:
            yield index, line


def _prose_lines(lines: list[str]) -> list[str]:
    """Return lines outside fenced code blocks."""
    return [line for _, line in _iter_prose_numbered(lines)]


def _strip_inline_code(line: str) -> str:
    """Replace `code spans` with a space so examples are not mistaken for links."""
    result: list[str] = []
    index = 0
    length = len(line)
    while index < length:
        character = line[index]
        if character != "`" or (index > 0 and line[index - 1] == "\\"):
            result.append(character)
            index += 1
            continue
        run_end = index
        while run_end < length and line[run_end] == "`":
            run_end += 1
        ticks = line[index:run_end]
        close = line.find(ticks, run_end)
        if close == -1:
            # An unmatched backtick makes the rest of the line ambiguous;
            # dropping it is safer than reporting a false broken link.
            break
        result.append(" ")
        index = close + len(ticks)
    return "".join(result)


def _clean_link_target(raw: str) -> str:
    target = raw.strip()
    if target.startswith("<") and target.endswith(">"):
        target = target[1:-1].strip()
    return target


def _checkable_target(target: str) -> bool:
    if not target or target.startswith("#"):
        return False
    # Root-relative, protocol-relative, and external URLs are not local files.
    if target.startswith("/") or target.startswith("//"):
        return False
    if EXTERNAL_SCHEME_RE.match(target):
        return False
    return True


def _check_link_target(
    note_path: Path, rel: str, line_number: int, target: str, errors: list[str]
) -> None:
    path_part = target.split("#", 1)[0].split("?", 1)[0]
    path_part = urllib.parse.unquote(path_part)
    if not path_part:
        return
    if not (note_path.parent / path_part).resolve().exists():
        errors.append(
            f"link: {rel}:{line_number} — broken relative link: {target}"
        )


def _check_links(path: Path, rel: str, errors: list[str]) -> None:
    """Check inline links and reference definitions in one active note."""
    lines = path.read_text(encoding="utf-8").splitlines()
    numbered = list(_iter_prose_numbered(lines))

    # Reference definitions are verified where they are declared.
    for line_number, line in numbered:
        stripped = _strip_inline_code(line)
        for match in REF_DEF_RE.finditer(stripped):
            target = _clean_link_target(match.group(2))
            if _checkable_target(target):
                _check_link_target(path, rel, line_number, target, errors)

    # Inline links, including image syntax? Images are excluded by the ``!``
    # lookbehind in INLINE_LINK_RE.
    for line_number, line in numbered:
        stripped = _strip_inline_code(line)
        for match in INLINE_LINK_RE.finditer(stripped):
            target = _clean_link_target(match.group(1))
            if _checkable_target(target):
                _check_link_target(path, rel, line_number, target, errors)


def _h2s(lines: list[str]) -> list[str]:
    return [
        line.rstrip()
        for line in _prose_lines(lines)
        if line.startswith("## ")
    ]


def _valid_date(year: int, month: int, day: int) -> bool:
    try:
        datetime.date(year, month, day)
    except ValueError:
        return False
    return True


def _filename_error(name: str) -> str | None:
    match = FILENAME_RE.fullmatch(name)
    if match is None:
        return "filename must be yyyy-mm-dd-topic.md (lowercase, hyphenated topic)"
    if not _valid_date(
        int(match.group("year")), int(match.group("month")), int(match.group("day"))
    ):
        return "filename date is not a real calendar date"
    return None


def _check_header(
    lines: list[str], lifecycle: str, rel: str, errors: list[str], *, archived: bool
) -> None:
    def fail(message: str) -> None:
        errors.append(f"format: {rel} — {message}")

    if TITLE_RE.match(_line(lines, 0)) is None:
        fail("line 1 must be `# Agent Note: <title>`")
    if _line(lines, 1) != "":
        fail("line 2 must be blank")
    if STATUS[lifecycle].fullmatch(_line(lines, 2)) is None:
        fail(
            f"line 3 must match the {lifecycle} status grammar "
            f"({STATUS[lifecycle].pattern})"
        )

    if archived:
        archive_match = ARCHIVE_DATE_RE.fullmatch(_line(lines, 3))
        if archive_match is None:
            fail("line 4 must be `Archived: yyyy-mm-dd`")
        else:
            date_text = archive_match.group("date")
            year, month, day = (int(part) for part in date_text.split("-"))
            if not _valid_date(year, month, day):
                fail("the `Archived:` date is not a real calendar date")
        if _line(lines, 4) != "":
            fail("line 5 must be blank")
    elif _line(lines, 3) != "":
        fail("line 4 must be blank")

    prose = _prose_lines(lines)
    status_lines = [line for line in prose if line.startswith("Status:")]
    if len(status_lines) != 1:
        fail("the `Status:` line must appear exactly once")
    if archived:
        archived_lines = [line for line in prose if line.startswith("Archived:")]
        if len(archived_lines) != 1:
            fail("the `Archived:` line must appear exactly once")


def _check_active_note(path: Path, lifecycle: str, rel: str, errors: list[str]) -> None:
    lines = path.read_text(encoding="utf-8").splitlines()
    _check_header(lines, lifecycle, rel, errors, archived=False)

    headings = _h2s(lines)
    if not headings or headings[0] != "## Problem":
        errors.append(
            f"format: {rel} — the first section must be `## Problem` "
            f"(got {headings[0] if headings else '<none>'!r})"
        )
    for required in REQUIRED[lifecycle]:
        if required not in headings:
            errors.append(f"format: {rel} — missing the required `{required}` section")

    if lifecycle == "implemented":
        for heading in headings:
            if BANNED_IMPLEMENTED.match(heading):
                errors.append(
                    f"format: {rel} — `{heading}` is a proposal-era heading; "
                    "an implemented note states what is "
                    "(fold it into Decision/Consequences/Verification)"
                )

    _check_links(path, rel, errors)


def _check_archived_note(path: Path, rel: str, errors: list[str]) -> None:
    lines = path.read_text(encoding="utf-8").splitlines()
    _check_header(lines, "implemented", rel, errors, archived=True)


def _walk_active(root: Path, errors: list[str]) -> list[str]:
    notes: list[str] = []
    if not root.is_dir():
        errors.append(f"structure: {root} is not a directory")
        return notes

    for entry in sorted(root.iterdir()):
        if entry.is_dir():
            if entry.name != ARCHIVED and entry.name not in LIFECYCLES:
                errors.append(
                    f"structure: {entry.name}/ — unknown lifecycle folder "
                    f"(allowed: {', '.join(LIFECYCLES)}, plus {ARCHIVED})"
                )
        elif entry.name == "INDEX.md":
            errors.append(
                "structure: INDEX.md — centralized indexes are forbidden; "
                "browse the lifecycle/class tree or search the repository"
            )
        elif entry.name not in ROOT_FILES:
            errors.append(f"structure: {entry.name} — unexpected file at the notes root")

    for index in sorted(root.rglob("INDEX.md")):
        if index.is_file():
            rel = index.relative_to(root).as_posix()
            errors.append(
                f"structure: {rel} — centralized indexes are forbidden; "
                "browse the lifecycle/class tree or search the repository"
            )

    for lifecycle in LIFECYCLES:
        lifecycle_dir = root / lifecycle
        if not lifecycle_dir.is_dir():
            continue
        for path in sorted(lifecycle_dir.rglob("*.md")):
            rel = path.relative_to(root).as_posix()
            parts = rel.split("/")
            if len(parts) != 3:
                errors.append(
                    f"structure: {rel} — expected {{lifecycle}}/{{class}}/file.md "
                    f"(got depth {len(parts)})"
                )
                continue
            note_class = parts[1]
            if note_class not in CLASSES:
                errors.append(
                    f"structure: {rel} — unknown class folder {note_class!r} "
                    f"(allowed: {', '.join(CLASSES)})"
                )
                continue
            filename_error = _filename_error(path.name)
            if filename_error is not None:
                errors.append(f"structure: {rel} — {filename_error}")
                continue
            _check_active_note(path, lifecycle, rel, errors)
            notes.append(rel)
    return notes


def _sha256(path: Path) -> str:
    return "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()


def _walk_archive(root: Path, errors: list[str]) -> dict[str, str]:
    archive = root / ARCHIVED
    artifacts: dict[str, str] = {}
    if not archive.is_dir():
        errors.append("structure: archived/ is missing")
        return artifacts

    for entry in sorted(archive.iterdir()):
        if entry.is_file():
            if entry.name not in {ARCHIVE_AGENTS, MANIFEST_NAME}:
                errors.append(f"structure: archived/{entry.name} — unexpected root file")
            continue
        if not entry.is_dir():
            errors.append(f"structure: archived/{entry.name} — unsupported entry type")
            continue
        if entry.name not in CLASSES:
            errors.append(
                f"structure: archived/{entry.name}/ — unknown class folder "
                f"(allowed: {', '.join(CLASSES)})"
            )
            continue
        for child in sorted(entry.iterdir()):
            rel = f"{entry.name}/{child.name}"
            if not child.is_file():
                errors.append(
                    f"structure: archived/{rel} — class folders contain regular files only"
                )
                continue
            if child.suffix != ".md":
                errors.append(f"structure: archived/{rel} — archived artifacts must be .md")
                continue
            filename_error = _filename_error(child.name)
            if filename_error is not None:
                errors.append(f"structure: archived/{rel} — {filename_error}")
                continue
            artifacts[rel] = _sha256(child)
            _check_archived_note(child, f"archived/{rel}", errors)

    if not (archive / ARCHIVE_AGENTS).is_file():
        errors.append("structure: archived/AGENTS.md is required")
    return artifacts


def _parse_manifest(text: str) -> dict[str, str]:
    data = json.loads(text)
    if not isinstance(data, dict):
        raise ValueError("must be a JSON object")
    if data.get("version") != 1:
        raise ValueError("`version` must be 1")
    files = data.get("files")
    if not isinstance(files, dict):
        raise ValueError("`files` must be an object")
    parsed: dict[str, str] = {}
    for rel, digest in files.items():
        if not isinstance(rel, str) or not isinstance(digest, str):
            raise ValueError("`files` entries must map strings to strings")
        if HASH_RE.fullmatch(digest) is None:
            raise ValueError(f"invalid hash for {rel!r}: expected sha256:<64 hex>")
        parsed[rel] = digest
    return parsed


def _load_manifest(path: Path, errors: list[str]) -> dict[str, str] | None:
    if not path.is_file():
        errors.append(
            f"archive: archived/{MANIFEST_NAME} is required; "
            "run `python tools/verify_agent_notes.py --seal-archive`"
        )
        return None
    try:
        return _parse_manifest(path.read_text(encoding="utf-8"))
    except (ValueError, json.JSONDecodeError) as exc:
        errors.append(f"archive: archived/{MANIFEST_NAME}: {exc}")
        return None


def _git(args: list[str], repo_root: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(repo_root), *args],
        check=False,
        capture_output=True,
        text=True,
    )


def _baseline_manifest(root: Path, errors: list[str]) -> dict[str, str] | None:
    """Read the manifest at the PR base commit, when CI supplies one."""
    ref = os.environ.get("AGENT_NOTES_ARCHIVE_BASE_REF", "").strip()
    if not ref or set(ref) == {"0"}:
        return None

    repo_root = root.parent.parent
    try:
        resolved = _git(["cat-file", "-e", f"{ref}^{{commit}}"], repo_root)
    except FileNotFoundError:
        errors.append("archive: git is unavailable for the baseline seal check")
        return None
    if resolved.returncode != 0:
        errors.append(f"archive: cannot resolve baseline ref {ref!r}")
        return None

    shown = _git(
        ["show", f"{ref}:.agents/notes/archived/{MANIFEST_NAME}"], repo_root
    )
    if shown.returncode != 0:
        # No manifest at the baseline: this PR introduces the archive.
        return {}
    try:
        return _parse_manifest(shown.stdout)
    except (ValueError, json.JSONDecodeError) as exc:
        errors.append(f"archive: baseline manifest {ref}: {exc}")
        return None


def _render_manifest(files: dict[str, str]) -> str:
    return (
        json.dumps(
            {"version": 1, "files": dict(sorted(files.items()))},
            indent=2,
            ensure_ascii=True,
        )
        + "\n"
    )


def _check_archive(
    root: Path, *, seal: bool, errors: list[str]
) -> tuple[int, int, str | None]:
    artifacts = _walk_archive(root, errors)
    manifest_path = root / ARCHIVED / MANIFEST_NAME
    manifest = _load_manifest(manifest_path, errors)
    if manifest is None:
        # The missing-manifest error is enough; skip per-artifact noise and
        # never recreate a deleted manifest from the current files.
        return len(artifacts), 0, None

    baseline = _baseline_manifest(root, errors)
    if baseline is not None:
        for rel, digest in baseline.items():
            if rel not in manifest:
                errors.append(f"archive: {rel} — sealed artifact was removed from the manifest")
            elif manifest[rel] != digest:
                errors.append(f"archive: {rel} — sealed artifact was resealed")

    new_count = 0
    for rel, digest in artifacts.items():
        if rel not in manifest:
            if seal:
                manifest[rel] = digest
                new_count += 1
            else:
                errors.append(
                    f"archive: {rel} — artifact is not sealed; "
                    "run `python tools/verify_agent_notes.py --seal-archive`"
                )
        elif manifest[rel] != digest:
            errors.append(
                f"archive: {rel} — sealed artifact changed (hash mismatch); "
                "archived notes are frozen"
            )

    for rel in manifest:
        if rel not in artifacts:
            errors.append(f"archive: {rel} — manifest lists a missing artifact")

    return len(artifacts), new_count, _render_manifest(manifest) if seal else None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        default=DEFAULT_ROOT,
        help="Agent Note tree root (default: .agents/notes)",
    )
    parser.add_argument(
        "--seal-archive",
        action="store_true",
        help="verify existing seals and append hashes for newly archived notes",
    )
    args = parser.parse_args(argv)

    errors: list[str] = []
    active_notes = _walk_active(args.root, errors)
    archived_count, new_count, rendered = _check_archive(
        args.root, seal=args.seal_archive, errors=errors
    )

    if errors:
        print("verify-agent-notes: violations found:", file=sys.stderr)
        for error in errors:
            print(f"  {error}", file=sys.stderr)
        return 1

    if args.seal_archive and rendered is not None:
        manifest_path = args.root / ARCHIVED / MANIFEST_NAME
        if not manifest_path.is_file() or manifest_path.read_text(encoding="utf-8") != rendered:
            manifest_path.write_text(rendered, encoding="utf-8")
        print(
            f"verify-agent-notes: {len(active_notes)} active note(s) checked; "
            f"sealed {new_count} new archived artifact(s)."
        )
    else:
        print(
            f"verify-agent-notes: {len(active_notes)} active note(s) and "
            f"{archived_count} archived artifact(s) checked."
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
