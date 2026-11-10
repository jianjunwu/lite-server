#!/usr/bin/env python3
"""Validate the worker parity matrix and its fixtures.

The matrix (``tests/parity/worker-parity.toml``) is the single source of truth
for the Rust/Python worker parity release gate. This script checks that it is
well-formed, that every fixture exists and is referenced, that the exception
set is closed, that capability rows cover the reference surface, and that
worker-surface tests do not carry an unregistered skip.

Usage:
    python tools/check_worker_parity.py            # validate
    python tools/check_worker_parity.py --write    # validate + write the docs table

Run the self-tests with:
    python -m unittest discover -s tools/tests -p 'test_*.py'
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MATRIX_PATH = ROOT / "tests" / "parity" / "worker-parity.toml"
FIXTURE_DIR = ROOT / "tests" / "parity" / "fixtures"
DOCS_PATH = ROOT / "docs" / "worker-parity.md"

REQUIRED_FIELDS = ("id", "python", "rust", "flag", "fixtures", "levels", "exceptions")
LEVELS = {"C0", "C1", "C2", "C3", "C4"}
FLAGS = {
    "UNARY",
    "BATCH",
    "STREAM",
    "BIDI",
    "DECOUPLED",
    "CONTINUOUS_BATCHING",
    "CUSTOM_ROUTES",
    "CALLBACKS",
    "CUSTOM_METRICS",
    "ACCELERATOR_METRICS",
    "FILE_CHANGED",
    "PROTOCOLS.NATIVE",
    "PROTOCOLS.KSERVE",
    "PROTOCOLS.OPENAI",
    "OPENAI.CHAT",
    "OPENAI.STREAM",
    "OPENAI.TOOLS",
    "OPENAI.STRUCTURED_OUTPUTS",
    "OPENAI.LOGPROBS",
    "OPENAI.COMPLETIONS",
    "OPENAI.EMBEDDINGS",
    "NONE",
}
CLOSED_EXCEPTIONS = {
    "file_changed_source_reload",
    "runtime_dynamic_python_code",
    "model_py_compat",
    "analyze_tooling",
}
FIXTURE_KINDS = {
    "http",
    "stream",
    "bidi",
    "worker",
    "lifecycle",
    "metrics",
    "route",
    "callback",
}
# The Python reference surface that must have a matrix row.
REFERENCE_CAPABILITIES = {
    "unary",
    "batch",
    "stream",
    "bidi",
    "decoupled",
    "continuous_batching",
    "custom_routes",
    "callbacks",
    "custom_metrics",
    "accelerator_metrics",
    "file_changed",
    "protocol_native",
    "protocol_kserve",
    "protocol_openai",
    "openai_chat",
    "openai_stream",
    "openai_tools",
    "openai_structured_outputs",
    "openai_logprobs",
    "openai_completions",
    "openai_embeddings",
    "error_status",
    "lifecycle",
    "sequence_tracing",
}
# Test files that must not carry an unregistered skip.
SKIP_SCAN_GLOBS = (
    "tests/parity/**/*.rs",
    "tests/*worker*.rs",
    "crates/lite-server-worker/**/*.rs",
    "python/tests/test_worker.py",
    "python/tests/test_chat_api.py",
)
SKIP_MARKERS = ("#[ignore", "@pytest.mark.skip", "pytest.mark.skipif")
PARITY_EXCEPTION_MARKER = "parity-exception:"


def load_matrix(path: Path = MATRIX_PATH) -> dict:
    try:  # Python 3.11+
        import tomllib
    except ModuleNotFoundError:  # pragma: no cover - Python 3.10 (CI)
        import tomli as tomllib  # type: ignore[no-redef]
    with path.open("rb") as handle:
        return tomllib.load(handle)


def load_fixtures(directory: Path = FIXTURE_DIR) -> dict[str, dict]:
    fixtures: dict[str, dict] = {}
    for path in sorted(directory.glob("*.json")):
        with path.open(encoding="utf-8") as handle:
            fixtures[path.stem] = json.load(handle)
    return fixtures


def validate(matrix: dict, fixtures: dict[str, dict]) -> list[str]:
    errors: list[str] = []
    rows = matrix.get("capability")
    if not isinstance(rows, list) or not rows:
        return ["matrix has no [[capability]] rows"]

    ids: set[str] = set()
    referenced: set[str] = set()
    exception_count = 0
    for index, row in enumerate(rows):
        where = f"row {index} ({row.get('id', '<missing>')})"
        if not isinstance(row, dict):
            errors.append(f"{where}: row is not a table")
            continue
        for field in REQUIRED_FIELDS:
            if field not in row:
                errors.append(f"{where}: missing field {field!r}")
        row_id = row.get("id")
        if not isinstance(row_id, str) or not row_id:
            errors.append(f"{where}: id must be a non-empty string")
        elif row_id in ids:
            errors.append(f"{where}: duplicate id")
        else:
            ids.add(row_id)

        flag = row.get("flag")
        if isinstance(flag, str) and flag not in FLAGS:
            errors.append(f"{where}: unknown flag {flag!r}")

        levels = row.get("levels")
        if not isinstance(levels, list) or not levels:
            errors.append(f"{where}: levels must be a non-empty list")
        else:
            unknown = set(levels) - LEVELS
            if unknown:
                errors.append(f"{where}: unknown levels {sorted(unknown)}")

        exceptions = row.get("exceptions")
        if not isinstance(exceptions, list):
            errors.append(f"{where}: exceptions must be a list")
            exceptions = []
        for exception in exceptions:
            exception_count += 1
            if exception not in CLOSED_EXCEPTIONS:
                errors.append(f"{where}: exception {exception!r} is not in the closed table")

        fixture_ids = row.get("fixtures")
        if not isinstance(fixture_ids, list) or not fixture_ids:
            errors.append(f"{where}: fixtures must be a non-empty list")
            fixture_ids = []
        for fixture_id in fixture_ids:
            referenced.add(fixture_id)
            if fixture_id not in fixtures:
                errors.append(f"{where}: fixture {fixture_id!r} does not exist")

    for fixture_id, fixture in fixtures.items():
        if fixture_id not in referenced:
            errors.append(f"fixture {fixture_id!r} is not referenced by any row")
        if fixture.get("id") != fixture_id:
            errors.append(
                f"fixture {fixture_id!r}: id field is {fixture.get('id')!r}, "
                "must match the file name"
            )
        kind = fixture.get("kind")
        if kind not in FIXTURE_KINDS:
            errors.append(f"fixture {fixture_id!r}: unknown kind {kind!r}")
        capability = fixture.get("capability")
        if capability not in FLAGS and capability not in ids:
            errors.append(
                f"fixture {fixture_id!r}: capability {capability!r} is neither a "
                "matrix capability id nor a declared flag"
            )

    missing = REFERENCE_CAPABILITIES - ids
    if missing:
        errors.append(f"matrix misses reference capabilities: {sorted(missing)}")

    if exception_count == 0:
        errors.append(
            "matrix declares no exceptions; file_changed_source_reload is an "
            "accepted behavioral exception and must be recorded"
        )

    errors.extend(scan_unregistered_skips())
    return errors


def scan_unregistered_skips(root: Path = ROOT) -> list[str]:
    errors: list[str] = []
    for pattern in SKIP_SCAN_GLOBS:
        for path in sorted(root.glob(pattern)):
            if not path.is_file():
                continue
            lines = path.read_text(encoding="utf-8").splitlines()
            for number, line in enumerate(lines, start=1):
                if not any(marker in line for marker in SKIP_MARKERS):
                    continue
                context = "\n".join(lines[max(0, number - 3) : number + 1])
                if PARITY_EXCEPTION_MARKER not in context:
                    relative = path.relative_to(root)
                    errors.append(
                        f"{relative}:{number}: skip/ignore without a "
                        f"{PARITY_EXCEPTION_MARKER} note on the same or preceding lines"
                    )
    return errors


def render_docs(matrix: dict) -> str:
    rows = sorted(matrix.get("capability", []), key=lambda row: row["id"])
    lines = [
        "# Worker Parity Matrix",
        "",
        "Generated from `tests/parity/worker-parity.toml` by",
        "`python tools/check_worker_parity.py --write`. Do not edit by hand.",
        "",
        "| Capability | Python | Rust | Flag | Levels | Exceptions |",
        "|---|---|---|---|---|---|",
    ]
    for row in rows:
        levels = ", ".join(row["levels"])
        exceptions = ", ".join(row["exceptions"]) or "-"
        lines.append(
            f"| `{row['id']}` | {row['python']} | {row['rust']} | "
            f"`{row['flag']}` | {levels} | {exceptions} |"
        )
    lines.append("")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--write",
        action="store_true",
        help="rewrite docs/worker-parity.md after a successful validation",
    )
    args = parser.parse_args(argv)

    matrix = load_matrix()
    fixtures = load_fixtures()
    errors = validate(matrix, fixtures)
    if errors:
        for error in errors:
            print(f"check-worker-parity: {error}", file=sys.stderr)
        return 1

    table = render_docs(matrix)
    if args.write:
        DOCS_PATH.write_text(table, encoding="utf-8")
        print(f"check-worker-parity: wrote {DOCS_PATH.relative_to(ROOT)}")
        return 0

    if not DOCS_PATH.exists():
        print(
            f"check-worker-parity: {DOCS_PATH.relative_to(ROOT)} is missing; "
            "run with --write",
            file=sys.stderr,
        )
        return 1
    if DOCS_PATH.read_text(encoding="utf-8") != table:
        print(
            "check-worker-parity: docs/worker-parity.md is stale; "
            "run `python tools/check_worker_parity.py --write`",
            file=sys.stderr,
        )
        return 1

    print(
        f"check-worker-parity: {len(matrix['capability'])} capabilities, "
        f"{len(fixtures)} fixtures, matrix and docs fresh"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
