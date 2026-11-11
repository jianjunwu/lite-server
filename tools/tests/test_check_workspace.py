"""Self-tests for tools/check_workspace.py.

Run with:
    python -m unittest discover -s tools/tests -p 'test_*.py'
"""

from __future__ import annotations

import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import check_workspace as workspace  # noqa: E402

WORKSPACE = """\
[workspace]
members = ["crates/internal"]
resolver = "2"

[workspace.package]
version = "0.1.0"
edition = "2021"
license = "Apache-2.0"
rust-version = "1.85"

[workspace.dependencies]
serde = "1"

[package]
name = "lite-server"
version.workspace = true
edition.workspace = true
license.workspace = true
rust-version.workspace = true
"""


def member(
    *,
    name: str = "internal",
    version: str | None = None,
    publish: str | None = "publish = false",
) -> str:
    lines = [
        "[package]",
        f'name = "{name}"',
        "version.workspace = true" if version is None else f'version = "{version}"',
        "edition.workspace = true",
        "license.workspace = true",
        "rust-version.workspace = true",
    ]
    if publish is not None:
        lines.append(publish)
    return "\n".join(lines) + "\n"


class WorkspaceGateTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        (self.root / "Cargo.toml").write_text(WORKSPACE, encoding="utf-8")
        (self.root / "pyproject.toml").write_text(
            '[project]\nversion = "0.1.0"\n', encoding="utf-8"
        )
        crate = self.root / "crates" / "internal"
        crate.mkdir(parents=True)
        (crate / "Cargo.toml").write_text(member(), encoding="utf-8")

    def tearDown(self):
        self._tmp.cleanup()

    def errors(self) -> list[str]:
        return workspace.validate(self.root)

    def test_valid_workspace(self):
        self.assertEqual(self.errors(), [])

    def test_missing_resolver(self):
        path = self.root / "Cargo.toml"
        path.write_text(
            WORKSPACE.replace('resolver = "2"\n', ""), encoding="utf-8"
        )
        self.assertTrue(any("resolver" in error for error in self.errors()))

    def test_internal_crate_must_not_publish(self):
        crate = self.root / "crates" / "internal" / "Cargo.toml"
        crate.write_text(member(publish=None), encoding="utf-8")
        self.assertTrue(any("publish = false" in error for error in self.errors()))

    def test_member_must_inherit_version(self):
        crate = self.root / "crates" / "internal" / "Cargo.toml"
        crate.write_text(member(version="0.1.0"), encoding="utf-8")
        self.assertTrue(any("version.workspace" in error for error in self.errors()))

    def test_forbidden_crate_name(self):
        crate = self.root / "crates" / "internal" / "Cargo.toml"
        crate.write_text(member(name="http"), encoding="utf-8")
        self.assertTrue(any("forbidden" in error for error in self.errors()))

    def test_version_must_match_pyproject(self):
        (self.root / "pyproject.toml").write_text(
            textwrap.dedent(
                """\
                [project]
                version = "0.2.0"
                """
            ),
            encoding="utf-8",
        )
        self.assertTrue(any("pyproject" in error for error in self.errors()))


if __name__ == "__main__":
    unittest.main()
