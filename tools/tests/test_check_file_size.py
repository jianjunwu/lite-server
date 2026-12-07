"""Self-tests for tools/check_file_size.py.

Run with:
    python -m unittest discover -s tools/tests -p 'test_*.py'
"""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import check_file_size as sizes  # noqa: E402

MANIFEST = """\
[workspace]
members = []
resolver = "2"

[workspace.package]
version = "0.9.0"
edition = "2021"
license = "Apache-2.0"
rust-version = "1.95"
"""


def code_lines(count: int) -> str:
    return "let x = 1;\n" * count


class CommentStrippingTests(unittest.TestCase):
    def test_comments_do_not_count_but_strings_do(self):
        source = "\n".join(
            [
                "// line comment",
                "let x = 1; // trailing comment",
                'let s = "// not a comment";',
                "/* block",
                "   comment */",
                "let r = r#\"/* raw */\"#;",
            ]
        )
        clean = sizes.strip_comments(source)
        self.assertEqual(sizes.count_non_blank(clean), 3)

    def test_cfg_test_module_is_separated(self):
        source = "\n".join(
            [
                "fn production() {}",
                "#[cfg(test)]",
                "mod tests {",
                "    #[test]",
                "    fn works() {}",
                "}",
            ]
        )
        without_comments = sizes.strip_comments(source)
        production = sizes.count_non_blank(sizes.blank_test_modules(without_comments))
        self.assertEqual(production, 1)
        self.assertEqual(sizes.count_non_blank(without_comments), 6)


class RatchetTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        (self.root / "Cargo.toml").write_text(MANIFEST, encoding="utf-8")
        (self.root / "src").mkdir()
        self.baseline = self.root / "baseline.json"

    def tearDown(self):
        self._tmp.cleanup()

    def write(self, count: int) -> None:
        (self.root / "src" / "big.rs").write_text(
            code_lines(count), encoding="utf-8"
        )

    def baseline_for(self, lines: int, expires: str = "0.10.0") -> None:
        self.baseline.write_text(
            json.dumps(
                {
                    "version": 1,
                    "limit": sizes.LIMIT,
                    "files": {
                        "src/big.rs": {
                            "lines": lines,
                            "owner": "test",
                            "expires": expires,
                        }
                    },
                }
            ),
            encoding="utf-8",
        )

    def errors(self) -> list[str]:
        return sizes.check(self.root, self.baseline)

    def test_new_file_above_the_limit_fails(self):
        self.write(sizes.LIMIT + 1)
        self.assertTrue(any("exceeds" in error for error in self.errors()))

    def test_new_file_at_the_limit_passes(self):
        self.write(sizes.LIMIT)
        self.assertEqual(self.errors(), [])

    def test_baseline_growth_fails(self):
        self.write(sizes.LIMIT + 20)
        self.baseline_for(sizes.LIMIT + 10)
        self.assertTrue(any("grew" in error for error in self.errors()))

    def test_baseline_must_shrink_with_the_file(self):
        self.write(sizes.LIMIT + 10)
        self.baseline_for(sizes.LIMIT + 20)
        self.assertTrue(any("shrank" in error for error in self.errors()))

    def test_expired_baseline_fails(self):
        self.write(sizes.LIMIT + 10)
        self.baseline_for(sizes.LIMIT + 10, expires="0.9.0")
        self.assertTrue(any("expired" in error for error in self.errors()))

    def test_stale_entry_fails(self):
        self.baseline_for(sizes.LIMIT + 10)
        self.assertTrue(any("stale" in error for error in self.errors()))

    def test_baseline_for_a_small_file_fails(self):
        self.write(sizes.LIMIT - 1)
        self.baseline_for(sizes.LIMIT + 10)
        self.assertTrue(any("stale" in error or "baseline" in error for error in self.errors()))


class ScanRootsTests(unittest.TestCase):
    """The ratchet must cover crate sources in both crates/ and facades/."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        (self.root / "Cargo.toml").write_text(MANIFEST, encoding="utf-8")
        self.baseline = self.root / "baseline.json"

    def tearDown(self):
        self._tmp.cleanup()

    def write(self, relative: str, count: int) -> None:
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(code_lines(count), encoding="utf-8")

    def test_crates_sources_are_scanned(self):
        self.write("crates/engine/src/big.rs", sizes.LIMIT + 1)
        errors = sizes.check(self.root, self.baseline)
        self.assertTrue(
            any("crates/engine/src/big.rs" in error for error in errors), errors
        )

    def test_facades_sources_are_scanned(self):
        self.write("facades/lite-server-worker/src/big.rs", sizes.LIMIT + 1)
        errors = sizes.check(self.root, self.baseline)
        self.assertTrue(
            any(
                "facades/lite-server-worker/src/big.rs" in error for error in errors
            ),
            errors,
        )


if __name__ == "__main__":
    unittest.main()
