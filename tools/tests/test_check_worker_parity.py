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


class RenderTests(unittest.TestCase):
    def test_table_is_sorted_and_deterministic(self):
        matrix = valid_matrix()
        table = parity.render_docs(matrix)
        self.assertIn("| `batch` |", table)
        self.assertIn("Generated from `tests/parity/worker-parity.toml`", table)
        self.assertEqual(table, parity.render_docs(matrix))


if __name__ == "__main__":
    unittest.main()
