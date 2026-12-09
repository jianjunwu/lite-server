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
ERROR_MAPPING_PATH = ROOT / "tests" / "parity" / "error-mapping.json"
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
    # Hook-level early return is pinned by the early_return capability; the
    # stage-method channel (decode_request/predict returning a response
    # directly) is not ported yet and this exception is removed when it is.
    "early_return_stage_methods",
    # Python skips after_encode_response when encode_response itself returns
    # a Response; Rust keeps the terminal chain so validation and audit
    # cannot be silently bypassed.
    "early_return_encode_response",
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
    "crates/worker-*/**/*.rs",
    "python/tests/test_worker.py",
    "python/tests/test_chat_api.py",
)
SKIP_MARKERS = ("#[ignore", "@pytest.mark.skip", "pytest.mark.skipif")
PARITY_EXCEPTION_MARKER = "parity-exception:"

# The shared error-class table. Rust constructors and Python exception classes
# both read this file; the closed id set here is the vocabulary contract.
ERROR_FIELDS = {
    "id",
    "python_class",
    "rust_constructor",
    "status",
    "error_type",
    "code",
    "grpc_code",
}
ERROR_IDS = {
    "bad_request",
    "unauthorized",
    "forbidden",
    "not_found",
    "internal",
    "unavailable",
    "not_implemented",
    "deadline_exceeded",
    "model_error",
}
# Rows whose host language has no native class of its own.
NULL_PYTHON_CLASS_IDS = {"not_implemented", "deadline_exceeded"}
GRPC_CODES = {
    "invalid_argument",
    "unauthenticated",
    "permission_denied",
    "not_found",
    "internal",
    "unavailable",
    "failed_precondition",
}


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


def load_errors(path: Path = ERROR_MAPPING_PATH) -> dict:
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def validate_errors(document: dict) -> list[str]:
    errors: list[str] = []
    if not isinstance(document, dict):
        return ["error table is not a JSON object"]
    if document.get("version") != 1:
        errors.append("error table version must be 1")
    rows = document.get("errors")
    if not isinstance(rows, list) or not rows:
        return errors + ["error table has no errors"]

    ids: list[str] = []
    by_id: dict[str, dict] = {}
    for index, row in enumerate(rows):
        if not isinstance(row, dict):
            errors.append(f"error row {index}: row is not an object")
            continue
        where = f"error row {index} ({row.get('id', '<missing>')})"

        unknown = set(row) - ERROR_FIELDS
        for field in sorted(unknown):
            errors.append(f"{where}: unknown field {field!r}")
        for field in sorted(ERROR_FIELDS - set(row)):
            errors.append(f"{where}: missing field {field!r}")

        row_id = row.get("id")
        if not isinstance(row_id, str) or not row_id:
            errors.append(f"{where}: id must be a non-empty string")
        elif row_id in ids:
            errors.append(f"{where}: duplicate id")
        else:
            ids.append(row_id)
            by_id[row_id] = row

        python_class = row.get("python_class")
        if row_id in NULL_PYTHON_CLASS_IDS:
            if python_class is not None:
                errors.append(
                    f"{where}: python_class must be null for a host-specific row"
                )
        elif not isinstance(python_class, str) or not python_class:
            errors.append(f"{where}: python_class must be a non-empty string")

        rust_constructor = row.get("rust_constructor")
        if not isinstance(rust_constructor, str) or not rust_constructor:
            errors.append(f"{where}: rust_constructor must be a non-empty string")

        error_type = row.get("error_type")
        if not isinstance(error_type, str) or not error_type:
            errors.append(f"{where}: error_type must be a non-empty string")

        status = row.get("status")
        if row_id == "model_error":
            if status is not None:
                errors.append(f"{where}: status must be null for a caller-supplied row")
        elif not isinstance(status, int) or isinstance(status, bool):
            errors.append(f"{where}: status must be an integer")

        code = row.get("code")
        if code is not None and (not isinstance(code, str) or not code):
            errors.append(f"{where}: code must be null or a non-empty string")

        grpc_code = row.get("grpc_code")
        if grpc_code not in GRPC_CODES:
            errors.append(f"{where}: unknown grpc_code {grpc_code!r}")

    missing = ERROR_IDS - set(ids)
    if missing:
        errors.append(f"error table misses ids: {sorted(missing)}")
    extra = set(ids) - ERROR_IDS
    if extra:
        errors.append(f"error table has unknown ids: {sorted(extra)}")

    # Pinned so a cleanup cannot "unify" the pre-dispatch 504 shape with the
    # mid-stream deadline frame, which uses the bare `deadline_exceeded` type.
    deadline = by_id.get("deadline_exceeded")
    if deadline is not None:
        if deadline.get("error_type") != "server_error":
            errors.append("deadline_exceeded: error_type must remain server_error")
        if deadline.get("code") != "deadline_exceeded":
            errors.append("deadline_exceeded: code must remain deadline_exceeded")

    return errors


def _cell(value) -> str:
    return "-" if value is None else str(value)


def render_docs(matrix: dict, errors: dict | None = None) -> str:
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
    if errors is not None:
        lines.append("")
        lines.append("## Error Classes")
        lines.append("")
        lines.append(
            "Generated from `tests/parity/error-mapping.json`; Python classes "
            "and Rust constructors both read this table."
        )
        lines.append("")
        lines.append(
            "| ID | Python class | Rust constructor | Status | Wire type | Code | gRPC code |"
        )
        lines.append("|---|---|---|---|---|---|---|")
        for row in errors.get("errors", []):
            lines.append(
                f"| `{row['id']}` | {_cell(row.get('python_class'))} | "
                f"`{row['rust_constructor']}` | {_cell(row.get('status'))} | "
                f"`{row['error_type']}` | {_cell(row.get('code'))} | "
                f"`{row['grpc_code']}` |"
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
    error_table = load_errors()
    errors = validate(matrix, fixtures) + validate_errors(error_table)
    if errors:
        for error in errors:
            print(f"check-worker-parity: {error}", file=sys.stderr)
        return 1

    table = render_docs(matrix, error_table)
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
        f"{len(fixtures)} fixtures, {len(error_table['errors'])} error classes, "
        "matrix and docs fresh"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
