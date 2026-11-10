#!/usr/bin/env python3
"""Scaffold a proposed or implemented Agent Note.

Usage:
    python tools/new_agent_note.py proposed architecture my-topic
    python tools/new_agent_note.py implemented architecture my-topic --title "My topic"

Rejected notes are created by moving a proposed note and editing its `Status:`
line; see .agents/notes/README.md.
"""

from __future__ import annotations

import argparse
import datetime
import re
from pathlib import Path

DEFAULT_ROOT = Path(__file__).resolve().parents[1] / ".agents" / "notes"
LIFECYCLES = ("proposed", "implemented")
CLASSES = (
    "feature",
    "bug-fix",
    "simplification",
    "architecture",
    "process",
    "testing",
)
SLUG_RE = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lifecycle", choices=LIFECYCLES)
    parser.add_argument("note_class", choices=CLASSES)
    parser.add_argument("slug", help="lowercase, hyphenated topic title")
    parser.add_argument("--title", help="note title (default: derived from the slug)")
    parser.add_argument(
        "--date",
        default=None,
        help="first-proposed date, yyyy-mm-dd (default: today)",
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=DEFAULT_ROOT,
        help="Agent Note tree root (default: .agents/notes)",
    )
    args = parser.parse_args(argv)

    if SLUG_RE.fullmatch(args.slug) is None:
        parser.error("slug must be lowercase, hyphenated (a-z, 0-9, -)")

    date_text = args.date or datetime.date.today().isoformat()
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", date_text) is None:
        parser.error(f"--date must be yyyy-mm-dd, got {date_text!r}")
    try:
        datetime.date.fromisoformat(date_text)
    except ValueError:
        parser.error(f"--date must be a real yyyy-mm-dd date, got {date_text!r}")

    template_path = args.root / f"TEMPLATE.{args.lifecycle}.md"
    if not template_path.is_file():
        parser.error(f"template not found: {template_path}")

    title = args.title or args.slug.replace("-", " ").capitalize()
    text = template_path.read_text(encoding="utf-8").replace("<title>", title, 1)

    note_path = (
        args.root
        / args.lifecycle
        / args.note_class
        / f"{date_text}-{args.slug}.md"
    )
    if note_path.exists():
        parser.error(f"note already exists: {note_path}")

    note_path.parent.mkdir(parents=True, exist_ok=True)
    note_path.write_text(text, encoding="utf-8")
    print(note_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
