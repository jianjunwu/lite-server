"""Self-tests for tools/check_comment_language.py.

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

import check_comment_language as language  # noqa: E402

MANIFEST = """\
[workspace]
members = []
resolver = "2"

[workspace.package]
version = "0.9.0"
edition = "2021"
license = "Apache-2.0"
"""


class CjkDetectionTests(unittest.TestCase):
    def test_cjk_blocks_are_detected(self):
        for text in ("中文", "ひらがな", "カタカナ", "한국어", "Ａ", "𠀀"):
            self.assertTrue(language.has_cjk(text), text)

    def test_typography_and_ascii_are_not_cjk(self):
        for text in ("plain English", "em — dash", "→ arrow", "café"):
            self.assertFalse(language.has_cjk(text), text)


class ExtractorTests(unittest.TestCase):
    def test_rust_comments_skip_literals_and_lifetimes(self):
        source = "\n".join(
            [
                "fn f<'a>(x: &'a str) { // 行注释",
                '    let s = "中文字符串";',
                '    let r = r#"原始中文"#;',
                "    let c = '中';",
                "    /* 块注释",
                "       内层中文 */",
                "}",
            ]
        )
        segments = language.extract_c_family(source, rust=True, js=False)
        text = "\n".join(item for _, item in segments)
        self.assertIn("行注释", text)
        self.assertIn("块注释", text)
        self.assertIn("内层中文", text)
        self.assertNotIn("中文字符串", text)
        self.assertNotIn("原始中文", text)

    def test_rust_nested_block_comment(self):
        source = "/* 外层\n   /* 内层中文 */\n   外层中文 */"
        segments = language.extract_c_family(source, rust=True, js=False)
        lines = {line for line, _ in segments}
        self.assertEqual(lines, {1, 2, 3})

    def test_python_comments_and_docstrings(self):
        source = "\n".join(
            [
                '"""模块文档。"""',
                "",
                "def f():",
                '    """函数文档。"""',
                '    s = "字符串中文"',
                "    # 行注释",
                '    return f"{s}中文"',
            ]
        )
        segments = language.extract_python(source)
        text = "\n".join(item for _, item in segments)
        self.assertIn("模块文档", text)
        self.assertIn("函数文档", text)
        self.assertIn("行注释", text)
        self.assertNotIn("字符串中文", text)
        self.assertNotIn("中文\n", text)

    def test_hash_comments_skip_quoted_hashes(self):
        source = 'key = "值" # 注释\nurl = "http://example.com/#anchor"\n'
        segments = language.extract_hash(source)
        self.assertEqual(len(segments), 1)
        self.assertIn("注释", segments[0][1])

    def test_markdown_fences_are_skipped(self):
        source = "前言\n```\n中文示例\n```\n尾注\n"
        segments = language.extract_doc(source)
        lines = [line for line, _ in segments]
        self.assertEqual(lines, [1, 5])


class FileScanTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        (self.root / "Cargo.toml").write_text(MANIFEST, encoding="utf-8")

    def tearDown(self):
        self._tmp.cleanup()

    def write(self, relative: str, text: str) -> None:
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def test_exempt_paths(self):
        self.write("docs/zh/architecture.md", "中文文档\n")
        self.write("README_zh.md", "中文 README\n")
        self.write("python/lite_server/proto/liteserver_pb2.py", "# 生成文件\n")
        found = language.collect(
            self.root,
            [
                "docs/zh/architecture.md",
                "README_zh.md",
                "python/lite_server/proto/liteserver_pb2.py",
            ],
        )
        self.assertEqual(found, {})

    def test_language_switcher_line_is_exempt_but_prose_is_not(self):
        self.write(
            "docs/guide.md",
            "[中文](zh/guide.md)\n这是一段中文说明。\n",
        )
        found = language.collect(self.root, ["docs/guide.md"])
        self.assertEqual(len(found["docs/guide.md"]), 1)
        self.assertEqual(found["docs/guide.md"][0].line, 2)

    def test_allow_marker_on_adjacent_line(self):
        self.write(
            "src/lib.rs",
            "// comment-language: allow — cites the Chinese error text\n"
            "// 这行被上一行的标记放行\n",
        )
        found = language.collect(self.root, ["src/lib.rs"])
        self.assertNotIn("src/lib.rs", found)


class DeriveOwnerTests(unittest.TestCase):
    def test_two_level_roots_own_their_children(self):
        self.assertEqual(
            language.derive_owner("crates/engine/src/lib.rs"), "crates/engine"
        )
        self.assertEqual(
            language.derive_owner("facades/lite-server-worker/src/lib.rs"),
            "facades/lite-server-worker",
        )
        self.assertEqual(
            language.derive_owner("python/lite_server/worker.py"),
            "python/lite_server",
        )

    def test_other_paths_fall_back_to_the_top_level(self):
        self.assertEqual(language.derive_owner("tools/check_workspace.py"), "tools")
        self.assertEqual(language.derive_owner("README.md"), "root")


class BaselineTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        (self.root / "Cargo.toml").write_text(MANIFEST, encoding="utf-8")
        self.baseline = self.root / "baseline.json"

    def tearDown(self):
        self._tmp.cleanup()

    def write(self, lines: list[str]) -> None:
        (self.root / "src").mkdir(exist_ok=True)
        (self.root / "src" / "lib.rs").write_text("\n".join(lines) + "\n", encoding="utf-8")

    def check(self) -> list[str]:
        return language.check(self.root, self.baseline, ["src/lib.rs"])

    def test_unbaselined_violation_fails(self):
        self.write(["// 中文"])
        errors = self.check()
        self.assertTrue(any("rewrite them in English" in error for error in errors))

    def test_initial_baseline_then_clean(self):
        self.write(["// 中文"])
        code = language.write_baseline(self.root, self.baseline, ["src/lib.rs"])
        self.assertEqual(code, 0)
        data = json.loads(self.baseline.read_text(encoding="utf-8"))
        self.assertEqual(data["files"]["src/lib.rs"]["count"], 1)
        self.assertEqual(data["files"]["src/lib.rs"]["owner"], "src")
        self.assertEqual(data["files"]["src/lib.rs"]["expires"], language.DEFAULT_EXPIRY)
        self.assertEqual(self.check(), [])

    def test_shrink_requires_lowering_the_baseline(self):
        self.write(["// 中文"])
        language.write_baseline(self.root, self.baseline, ["src/lib.rs"])
        self.write(["fn ok() {}"])
        errors = self.check()
        self.assertTrue(any("shrank to 0" in error for error in errors))
        self.assertEqual(language.write_baseline(self.root, self.baseline, ["src/lib.rs"]), 0)
        self.assertNotIn("src/lib.rs", json.loads(self.baseline.read_text(encoding="utf-8"))["files"])
        self.assertEqual(self.check(), [])

    def test_growth_is_refused(self):
        self.write(["// 中文"])
        language.write_baseline(self.root, self.baseline, ["src/lib.rs"])
        self.write(["// 中文", "// 又一条"])
        errors = self.check()
        self.assertTrue(any("grew from 1 to 2" in error for error in errors))
        self.assertEqual(language.write_baseline(self.root, self.baseline, ["src/lib.rs"]), 1)

    def test_new_file_violation_cannot_be_baselined(self):
        self.write(["// 中文"])
        language.write_baseline(self.root, self.baseline, ["src/lib.rs"])
        (self.root / "src" / "other.rs").write_text("// 新增\n", encoding="utf-8")
        errors = language.check(self.root, self.baseline, ["src/lib.rs", "src/other.rs"])
        self.assertTrue(any("src/other.rs: 1 CJK" in error for error in errors))
        self.assertEqual(
            language.write_baseline(self.root, self.baseline, ["src/lib.rs", "src/other.rs"]),
            1,
        )

    def test_stale_entry_is_reported_and_removed(self):
        self.write(["// 中文"])
        (self.root / "src" / "gone.rs").write_text("// 旧\n", encoding="utf-8")
        language.write_baseline(self.root, self.baseline, ["src/lib.rs", "src/gone.rs"])
        (self.root / "src" / "gone.rs").unlink()
        errors = language.check(self.root, self.baseline, ["src/lib.rs"])
        self.assertTrue(any("stale baseline entry (file is missing)" in error for error in errors))

    def test_expiry_fails_the_check(self):
        self.write(["// 中文"])
        language.write_baseline(self.root, self.baseline, ["src/lib.rs"])
        data = json.loads(self.baseline.read_text(encoding="utf-8"))
        data["files"]["src/lib.rs"]["expires"] = "0.9.0"
        self.baseline.write_text(json.dumps(data), encoding="utf-8")
        errors = self.check()
        self.assertTrue(any("baseline expired at 0.9.0" in error for error in errors))

    def test_missing_owner_is_reported(self):
        self.write(["// 中文"])
        language.write_baseline(self.root, self.baseline, ["src/lib.rs"])
        data = json.loads(self.baseline.read_text(encoding="utf-8"))
        del data["files"]["src/lib.rs"]["owner"]
        self.baseline.write_text(json.dumps(data), encoding="utf-8")
        errors = self.check()
        self.assertTrue(any("missing `owner`" in error for error in errors))


if __name__ == "__main__":
    unittest.main()
