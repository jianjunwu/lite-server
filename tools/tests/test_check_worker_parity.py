"""Self-tests for tools/check_worker_parity.py.

Run with:
    python -m unittest discover -s tools/tests -p 'test_*.py'
"""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import check_worker_parity as parity  # noqa: E402


def fixture(capability: str) -> dict:
    return {"id": capability, "kind": "http", "capability": capability}


def row(capability: str, **overrides) -> dict:
    base = {
        "id": capability,
        "python": f"python {capability}",
        "rust": f"rust {capability}",
        "flag": "NONE",
        "fixtures": [capability],
        "levels": ["C0"],
        "exceptions": [],
    }
    base.update(overrides)
    return base


def valid_matrix() -> dict:
    capabilities = sorted(parity.REFERENCE_CAPABILITIES)
    rows = [row(capability) for capability in capabilities]
    rows[0]["exceptions"] = ["file_changed_source_reload"]
    return {"version": 1, "capability": rows}


def valid_fixtures(matrix: dict) -> dict:
    return {
        capability: fixture(capability)
        for row in matrix["capability"]
        for capability in row["fixtures"]
    }


class ValidateTests(unittest.TestCase):
    def test_valid_matrix_passes(self):
        matrix = valid_matrix()
        self.assertEqual(parity.validate(matrix, valid_fixtures(matrix)), [])

    def test_missing_reference_capability_fails(self):
        matrix = valid_matrix()
        matrix["capability"].pop()
        errors = parity.validate(matrix, valid_fixtures(matrix))
        self.assertTrue(any("misses reference capabilities" in error for error in errors))

    def test_duplicate_id_fails(self):
        matrix = valid_matrix()
        matrix["capability"].append(dict(matrix["capability"][0]))
        errors = parity.validate(matrix, valid_fixtures(matrix))
        self.assertTrue(any("duplicate id" in error for error in errors))

    def test_unknown_level_flag_and_exception_fail(self):
        matrix = valid_matrix()
        matrix["capability"][0]["levels"] = ["C9"]
        matrix["capability"][1]["flag"] = "MADE_UP"
        matrix["capability"][2]["exceptions"] = ["anything_goes"]
        errors = parity.validate(matrix, valid_fixtures(matrix))
        self.assertTrue(any("unknown levels" in error for error in errors))
        self.assertTrue(any("unknown flag" in error for error in errors))
        self.assertTrue(any("not in the closed table" in error for error in errors))

    def test_missing_and_unreferenced_fixtures_fail(self):
        matrix = valid_matrix()
        fixtures = valid_fixtures(matrix)
        matrix["capability"][0]["fixtures"] = ["does_not_exist"]
        fixtures["orphan"] = fixture("orphan")
        fixtures["mismatch"] = fixture("different_id")
        errors = parity.validate(matrix, fixtures)
        self.assertTrue(any("does not exist" in error for error in errors))
        self.assertTrue(any("not referenced" in error for error in errors))
        self.assertTrue(any("must match the file name" in error for error in errors))

    def test_no_exceptions_fails(self):
        matrix = valid_matrix()
        for row in matrix["capability"]:
            row["exceptions"] = []
        errors = parity.validate(matrix, valid_fixtures(matrix))
        self.assertTrue(any("declares no exceptions" in error for error in errors))


def error_row(row_id: str, **overrides) -> dict:
    base = {
        "id": row_id,
        "python_class": None if row_id in parity.NULL_PYTHON_CLASS_IDS else "SomeError",
        "rust_constructor": row_id,
        "status": None if row_id == "model_error" else 400,
        "error_type": "model_error" if row_id == "model_error" else "server_error",
        "code": None,
        "grpc_code": "invalid_argument",
    }
    base.update(overrides)
    return base


def valid_errors() -> dict:
    rows = [error_row(row_id) for row_id in sorted(parity.ERROR_IDS)]
    deadline = next(row for row in rows if row["id"] == "deadline_exceeded")
    deadline["status"] = 504
    deadline["code"] = "deadline_exceeded"
    return {"version": 1, "errors": rows}


class ValidateErrorsTests(unittest.TestCase):
    def test_valid_table_passes(self):
        self.assertEqual(parity.validate_errors(valid_errors()), [])

    def test_missing_and_unknown_ids_fail(self):
        document = valid_errors()
        document["errors"].pop()
        document["errors"][0]["id"] = "made_up"
        errors = parity.validate_errors(document)
        self.assertTrue(any("misses ids" in error for error in errors))
        self.assertTrue(any("unknown ids" in error for error in errors))

    def test_duplicate_and_unknown_field_fail(self):
        document = valid_errors()
        document["errors"].append(dict(document["errors"][0]))
        document["errors"][0]["extra"] = "nope"
        errors = parity.validate_errors(document)
        self.assertTrue(any("duplicate id" in error for error in errors))
        self.assertTrue(any("unknown field" in error for error in errors))

    def test_missing_field_and_empty_names_fail(self):
        document = valid_errors()
        bad_request = next(row for row in document["errors"] if row["id"] == "bad_request")
        forbidden = next(row for row in document["errors"] if row["id"] == "forbidden")
        del bad_request["grpc_code"]
        bad_request["python_class"] = ""
        forbidden["rust_constructor"] = ""
        errors = parity.validate_errors(document)
        self.assertTrue(any("missing field" in error for error in errors))
        self.assertTrue(any("python_class must be a non-empty" in error for error in errors))
        self.assertTrue(any("rust_constructor must be a non-empty" in error for error in errors))

    def test_null_python_class_only_for_host_specific_rows(self):
        document = valid_errors()
        bad_request = next(row for row in document["errors"] if row["id"] == "bad_request")
        bad_request["python_class"] = None
        not_implemented = next(
            row for row in document["errors"] if row["id"] == "not_implemented"
        )
        not_implemented["python_class"] = "NotImplementedError"
        errors = parity.validate_errors(document)
        self.assertTrue(any("python_class must be a non-empty" in error for error in errors))
        self.assertTrue(any("must be null for a host-specific row" in error for error in errors))

    def test_status_rules_follow_the_row_kind(self):
        document = valid_errors()
        model_error = next(row for row in document["errors"] if row["id"] == "model_error")
        model_error["status"] = 418
        bad_request = next(row for row in document["errors"] if row["id"] == "bad_request")
        bad_request["status"] = "400"
        errors = parity.validate_errors(document)
        self.assertTrue(any("status must be null" in error for error in errors))
        self.assertTrue(any("status must be an integer" in error for error in errors))

    def test_grpc_code_must_be_closed(self):
        document = valid_errors()
        document["errors"][0]["grpc_code"] = "teapot"
        errors = parity.validate_errors(document)
        self.assertTrue(any("unknown grpc_code" in error for error in errors))

    def test_deadline_special_case_is_pinned(self):
        document = valid_errors()
        deadline = next(row for row in document["errors"] if row["id"] == "deadline_exceeded")
        deadline["error_type"] = "deadline_exceeded"
        deadline["code"] = None
        errors = parity.validate_errors(document)
        self.assertTrue(any("error_type must remain server_error" in error for error in errors))
        self.assertTrue(any("code must remain deadline_exceeded" in error for error in errors))

    def test_empty_table_is_rejected(self):
        self.assertIn("error table has no errors", parity.validate_errors({"version": 1, "errors": []}))
        self.assertTrue(
            any(
                "version must be 1" in error
                for error in parity.validate_errors({"version": 2, "errors": []})
            )
        )
        self.assertEqual(
            parity.validate_errors([]), ["error table is not a JSON object"]
        )


class RenderTests(unittest.TestCase):
    def test_table_is_sorted_and_deterministic(self):
        matrix = valid_matrix()
        table = parity.render_docs(matrix)
        self.assertIn("| `batch` |", table)
        self.assertIn("Generated from `tests/parity/worker-parity.toml`", table)
        self.assertNotIn("## Error Classes", table)
        self.assertEqual(table, parity.render_docs(matrix))

    def test_error_table_is_appended_when_supplied(self):
        matrix = valid_matrix()
        errors = valid_errors()
        table = parity.render_docs(matrix, errors)
        self.assertIn("## Error Classes", table)
        self.assertIn("Generated from `tests/parity/error-mapping.json`", table)
        self.assertIn("| `deadline_exceeded` |", table)
        self.assertEqual(table, parity.render_docs(matrix, errors))
        # The capability section is unchanged by the error table.
        self.assertTrue(
            table.startswith(parity.render_docs(matrix).rstrip("\n"))
        )


if __name__ == "__main__":
    unittest.main()
