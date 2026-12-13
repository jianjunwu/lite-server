"""Parity checks for the shared worker error-class table.

``tests/parity/error-mapping.json`` is the single source of truth for the
Python exception classes and their wire shape. This module checks the Python
half; ``crates/worker-sdk/src/error.rs`` checks the Rust constructors against
the same file.
"""

from __future__ import annotations

import inspect
import json
from pathlib import Path

import pytest

import lite_server
from lite_server import api, exceptions

ERROR_TABLE = (
    Path(__file__).resolve().parents[2] / "tests" / "parity" / "error-mapping.json"
)

EXPECTED_IDS = {
    "bad_request",
    "unauthorized",
    "forbidden",
    "not_found",
    "internal",
    "unexpected_exception",
    "unavailable",
    "not_implemented",
    "deadline_exceeded",
    "cancelled",
    "model_error",
}

# The documented host-specific rows: no native Python class of their own.
# `unexpected_exception` is the Rust SDK's `internal` constructor; Python
# models every non-HTTPException failure with that origin implicitly rather
# than through a named class.
NULL_PYTHON_CLASS_IDS = {"not_implemented", "deadline_exceeded", "unexpected_exception"}

TOP_LEVEL_EXPORTS = {
    "HTTPException",
    "BadRequestError",
    "UnauthorizedError",
    "ForbiddenError",
    "NotFoundError",
    "InternalServerError",
    "ServiceUnavailableError",
    "ResponseSender",
}


def load_rows() -> list[dict]:
    with ERROR_TABLE.open(encoding="utf-8") as handle:
        table = json.load(handle)
    assert table["version"] == 1
    return table["errors"]


def python_errors() -> list[dict]:
    return [row for row in load_rows() if row["python_class"]]


def build_python_error(row: dict):
    """Instantiate the row's Python class.

    ``HTTPException`` takes a caller-supplied status, so the model_error row
    uses 418 to prove the constructor carries it through.
    """
    cls = getattr(exceptions, row["python_class"])
    if cls is exceptions.HTTPException:
        return cls(418, "detail"), 418
    return cls("detail"), row["status"]


def test_rows_cover_the_closed_id_set():
    rows = load_rows()
    assert [row["id"] for row in rows] == list(dict.fromkeys(row["id"] for row in rows))
    assert set(row["id"] for row in rows) == EXPECTED_IDS
    null_rows = {row["id"] for row in rows if row["python_class"] is None}
    assert null_rows == NULL_PYTHON_CLASS_IDS


@pytest.mark.parametrize(
    "row", python_errors(), ids=[row["id"] for row in python_errors()]
)
def test_python_class_matches_the_table(row):
    error, expected_status = build_python_error(row)
    assert error.status_code == expected_status
    assert error.error_type == row["error_type"]
    assert error.code == row["code"]


def test_deadline_row_is_the_documented_special_case():
    rows = {row["id"]: row for row in load_rows()}
    deadline = rows["deadline_exceeded"]
    assert deadline["python_class"] is None
    assert deadline["error_type"] == "server_error"
    assert deadline["code"] == "deadline_exceeded"


def test_every_exception_subclass_has_a_table_row():
    covered = {row["python_class"] for row in python_errors()}
    defined = {
        name
        for name, member in inspect.getmembers(exceptions, inspect.isclass)
        if member is not exceptions.HTTPException
        and issubclass(member, exceptions.HTTPException)
        and member.__module__ == exceptions.__name__
    }
    assert defined <= covered, (
        f"HTTPException subclasses missing from the error table: "
        f"{sorted(defined - covered)}"
    )
    assert covered <= defined | {"HTTPException"}, (
        f"error table names classes not defined in lite_server.exceptions: "
        f"{sorted(covered - defined - {'HTTPException'})}"
    )


def test_top_level_package_exports_the_authoring_surface():
    exported = set(lite_server.__all__)
    for name in TOP_LEVEL_EXPORTS:
        assert name in exported, f"{name} is missing from lite_server.__all__"
        assert getattr(lite_server, name) is not None
    assert lite_server.ResponseSender is api.ResponseSender
