"""Self-tests for tools/check_e2e_ports.py.

Run with:
    python -m unittest discover -s tools/tests -p 'test_*.py'
"""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import check_e2e_ports as ports  # noqa: E402


def allocator(start: int, end: int) -> str:
    return (
        "fn next_test_port() -> u16 {\n"
        f"    static NEXT: AtomicU16 = AtomicU16::new({start});\n"
        "    let p = NEXT.fetch_add(1, Ordering::Relaxed);\n"
        f'    assert!(p < {end}, "port range exhausted");\n'
        "    p\n"
        "}\n"
    )


class GateCase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        (self.root / "tests").mkdir()

    def write(self, name: str, source: str) -> None:
        (self.root / "tests" / name).write_text(source, encoding="utf-8")

    def validate(self) -> list[str]:
        return ports.validate(self.root)


class DynamicRangeTests(GateCase):
    def test_disjoint_ranges_pass(self):
        self.write("a_test.rs", allocator(19000, 20000))
        self.write("b_test.rs", allocator(20000, 20100))
        self.assertEqual(self.validate(), [])

    def test_overlapping_ranges_fail_with_both_files(self):
        self.write("a_test.rs", allocator(19000, 20000))
        self.write("b_test.rs", allocator(19900, 20100))
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("a_test.rs", errors[0])
        self.assertIn("b_test.rs", errors[0])
        self.assertIn("19000-19999", errors[0])
        self.assertIn("19900-20099", errors[0])

    def test_touching_ranges_are_disjoint(self):
        self.write("a_test.rs", allocator(20000, 20100))
        self.write("b_test.rs", allocator(20100, 20200))
        self.assertEqual(self.validate(), [])

    def test_allocator_without_bound_fails(self):
        self.write(
            "a_test.rs",
            "fn next_test_port() -> u16 {\n"
            "    static NEXT: AtomicU16 = AtomicU16::new(19000);\n"
            "    NEXT.fetch_add(1, Ordering::Relaxed)\n"
            "}\n",
        )
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("no nearby", errors[0])
        self.assertIn("a_test.rs:2", errors[0])

    def test_bound_must_follow_its_own_allocator(self):
        # The first allocator's window must not borrow the second bound.
        self.write(
            "a_test.rs",
            "static A: AtomicU16 = AtomicU16::new(19000);\n"
            + allocator(20000, 20100),
        )
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("no nearby", errors[0])

    def test_empty_range_fails(self):
        self.write("a_test.rs", allocator(20000, 20000))
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("empty", errors[0])

    def test_range_escaping_port_space_fails(self):
        self.write("a_test.rs", allocator(65000, 70000))
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("port space", errors[0])

    def test_allocator_in_comment_is_ignored(self):
        self.write(
            "a_test.rs",
            "// static NEXT: AtomicU16 = AtomicU16::new(19000);\n"
            "/* AtomicU16::new(19000) */\n",
        )
        self.assertEqual(self.validate(), [])


class FixedPortTests(GateCase):
    def test_same_port_in_two_files_fails(self):
        self.write("a_test.rs", "const SHARED_PORT: u16 = 18010;\n")
        self.write("b_test.rs", "let http_port = 18010u16;\n")
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("18010", errors[0])
        self.assertIn("a_test.rs", errors[0])
        self.assertIn("b_test.rs", errors[0])

    def test_same_port_repeated_in_one_file_passes(self):
        self.write(
            "a_test.rs",
            "const SHARED_PORT: u16 = 18010;\n"
            'let base = "http://127.0.0.1:18010";\n'
            'let yaml = "server:\\n  http_port: 18010\\n";\n',
        )
        self.assertEqual(self.validate(), [])

    def test_port_zero_is_ignored(self):
        self.write("a_test.rs", 'let yaml = "grpc_port: 0\\n";\n')
        self.write("b_test.rs", 'let l = TcpListener::bind("127.0.0.1:0");\n')
        self.assertEqual(self.validate(), [])

    def test_out_of_range_values_are_ignored(self):
        self.write("a_test.rs", "const BAD_PORT: u16 = 70000;\n")
        self.write("b_test.rs", "let port = 70000u16;\n")
        self.assertEqual(self.validate(), [])

    def test_ports_in_comments_are_ignored(self):
        self.write("a_test.rs", "// const X_PORT: u16 = 18010;\n")
        self.write(
            "b_test.rs",
            "/*\nlet http_port = 18010u16;\nhttp_port: 18010\n*/\n",
        )
        self.assertEqual(self.validate(), [])

    def test_comment_stripping_preserves_urls_in_strings(self):
        # The `//` inside a URL is not a comment; the port must survive.
        self.write("a_test.rs", 'let base = "http://127.0.0.1:18090";\n')
        self.write("b_test.rs", 'let yaml = "  http_port: 18090\\n";\n')
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("18090", errors[0])

    def test_non_port_numeric_payloads_are_ignored(self):
        self.write(
            "a_test.rs",
            'let body = json!({"port": 18010, "timeout": 3000, '
            '"shape": [1, 4]});\n'
            "let retries = 5;\n"
            'let yaml = "stream_channel_size: 1024\\n";\n',
        )
        self.write("b_test.rs", 'let other = "admin_endpoint: 18010";\n')
        self.assertEqual(self.validate(), [])

    def test_each_supported_pattern_is_collected(self):
        cases = {
            "const": ("const METRICS_PORT: u16 = 18100;\n", 18100),
            "const_untyped": ("const GRPC_PORT = 18101;\n", 18101),
            "let_suffix": ("let http_port = 18102u16;\n", 18102),
            "let_annotated": ("let grpc_port: u16 = 18103;\n", 18103),
            "yaml": ('let yaml = "server:\\n  metrics_port: 18104\\n";\n', 18104),
            "url": ('let base = "http://localhost:18105/v2";\n', 18105),
            "url_ws": ('let ws = "ws://127.0.0.1:18106";\n', 18106),
            "cli_pair": ('cmd.args(["--port",\n    "18107"]);\n', 18107),
            "cli_inline": ('cmd.arg("--grpc-port=18108");\n', 18108),
            "cli_arg_call": ('cmd.arg("--metrics-port").arg("18109");\n', 18109),
        }
        for name, (source, expected) in cases.items():
            with self.subTest(name=name):
                text = ports.strip_comments(source)
                found = [
                    fixed.port
                    for fixed in ports.parse_fixed_ports("a_test.rs", text)
                ]
                self.assertEqual(found, [expected], source)


class FixedAgainstDynamicTests(GateCase):
    def test_fixed_port_inside_own_dynamic_range_fails(self):
        self.write(
            "a_test.rs",
            allocator(19000, 20000) + "const EXTRA_PORT: u16 = 19500;\n",
        )
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("19500", errors[0])
        self.assertIn("a_test.rs", errors[0])

    def test_fixed_port_inside_other_files_range_fails(self):
        self.write("a_test.rs", allocator(19000, 20000))
        self.write("b_test.rs", 'let base = "http://127.0.0.1:19100";\n')
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("19100", errors[0])
        self.assertIn("b_test.rs", errors[0])
        self.assertIn("a_test.rs", errors[0])

    def test_fixed_port_outside_all_ranges_passes(self):
        self.write("a_test.rs", allocator(19000, 20000))
        self.write("b_test.rs", "let http_port = 18010u16;\n")
        self.assertEqual(self.validate(), [])

    def test_external_collector_endpoint_in_one_file_passes(self):
        # integration_test points telemetry at an external OTLP collector
        # on 4319; repeated references inside one serial file are fine.
        self.write(
            "a_test.rs",
            allocator(19000, 20000)
            + 'let yaml = "otlp_endpoint: \\"http://127.0.0.1:4319\\"";\n'
            + 'let yaml2 = "otlp_endpoint: \\"http://127.0.0.1:4319\\"";\n',
        )
        self.assertEqual(self.validate(), [])


class ImplicitMetricsTests(GateCase):
    """Server YAML without listener config binds default ports 8001/8002."""

    # Metrics implicit (default 8002), gRPC explicitly disabled.
    IMPLICIT = (
        'fn yaml(port: u16) -> String {\n'
        '    format!("server:\\n  http_port: {port}\\n'
        'grpc:\\n  enabled: false\\n")\n'
        '}\n'
    )
    # gRPC implicit (default 8001), metrics explicitly disabled.
    GRPC_IMPLICIT = (
        'fn yaml(port: u16) -> String {\n'
        '    format!("server:\\n  http_port: {port}\\n'
        'metrics:\\n  enabled: false\\n")\n'
        '}\n'
    )
    # Both listeners implicit.
    BOTH_IMPLICIT = (
        'fn yaml(port: u16) -> String {\n'
        '    format!("server:\\n  http_port: {port}\\n")\n'
        '}\n'
    )
    # Both listeners explicitly configured.
    DISABLED = (
        'fn yaml(port: u16) -> String {\n'
        '    format!("server:\\n  http_port: {port}\\n'
        'metrics:\\n  enabled: false\\n'
        'grpc:\\n  enabled: false\\n")\n'
        '}\n'
    )

    def test_two_implicit_configs_conflict(self):
        self.write("a_test.rs", self.IMPLICIT)
        self.write("b_test.rs", self.IMPLICIT)
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("8002", errors[0])
        self.assertIn("a_test.rs", errors[0])
        self.assertIn("b_test.rs", errors[0])

    def test_two_implicit_grpc_configs_conflict(self):
        self.write("a_test.rs", self.GRPC_IMPLICIT)
        self.write("b_test.rs", self.GRPC_IMPLICIT)
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("8001", errors[0])
        self.assertIn("a_test.rs", errors[0])
        self.assertIn("b_test.rs", errors[0])

    def test_grpc_and_metrics_claims_are_independent(self):
        # Both-implicit conflicts with gRPC-implicit on 8001 only; the
        # 8002 claim is unique and must not produce a second error.
        self.write("a_test.rs", self.BOTH_IMPLICIT)
        self.write("b_test.rs", self.GRPC_IMPLICIT)
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("8001", errors[0])
        self.assertNotIn("8002", errors[0])

    def test_metrics_disabled_passes(self):
        self.write("a_test.rs", self.DISABLED)
        self.write("b_test.rs", self.DISABLED)
        self.assertEqual(self.validate(), [])

    def test_grpc_disabled_passes(self):
        self.write("a_test.rs", self.DISABLED)
        self.write("b_test.rs", self.IMPLICIT)
        self.assertEqual(self.validate(), [])

    def test_metrics_port_placeholder_passes(self):
        self.write(
            "a_test.rs",
            'fn yaml(p: u16, m: u16) -> String {\n'
            '    format!("server:\\n  http_port: {p}\\n'
            '  metrics_port: {m}\\n'
            'grpc:\\n  enabled: false\\n")\n'
            '}\n',
        )
        self.write("b_test.rs", self.DISABLED)
        self.assertEqual(self.validate(), [])

    def test_grpc_port_placeholder_passes(self):
        self.write(
            "a_test.rs",
            'fn yaml(p: u16, g: u16) -> String {\n'
            '    format!("server:\\n  http_port: {p}\\n'
            '  grpc_port: {g}\\n'
            'metrics:\\n  enabled: false\\n")\n'
            '}\n',
        )
        self.write("b_test.rs", self.DISABLED)
        self.assertEqual(self.validate(), [])

    def test_metrics_port_literal_passes(self):
        self.write(
            "a_test.rs",
            'let yaml = "server:\\n  http_port: 18090\\n'
            '  metrics_port: 18091\\n'
            'grpc:\\n  enabled: false\\n";\n',
        )
        self.write("b_test.rs", self.DISABLED)
        self.assertEqual(self.validate(), [])

    def test_no_metrics_cli_flag_passes(self):
        self.write(
            "a_test.rs",
            self.IMPLICIT + 'cmd.args(["--port", "18090", "--no-metrics"]);\n',
        )
        self.write("b_test.rs", self.DISABLED)
        self.assertEqual(self.validate(), [])

    def test_no_grpc_cli_flag_passes(self):
        self.write(
            "a_test.rs",
            self.GRPC_IMPLICIT
            + 'cmd.args(["--port", "18090", "--no-grpc"]);\n',
        )
        self.write("b_test.rs", self.DISABLED)
        self.assertEqual(self.validate(), [])

    def test_repeated_implicit_configs_in_one_file_pass(self):
        self.write("a_test.rs", self.BOTH_IMPLICIT + self.BOTH_IMPLICIT)
        self.assertEqual(self.validate(), [])

    def test_chunked_detection_catches_second_config(self):
        # The first config disables metrics; the chunk boundary at the next
        # `server:` must not let it shield the second, implicit config.
        self.write("a_test.rs", self.DISABLED + self.IMPLICIT)
        self.write("b_test.rs", self.IMPLICIT)
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("8002", errors[0])

    def test_implicit_port_inside_dynamic_range_fails(self):
        self.write("a_test.rs", allocator(8000, 8100))
        self.write("b_test.rs", self.GRPC_IMPLICIT)
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("8001", errors[0])
        self.assertIn("a_test.rs", errors[0])

    def test_raw_string_yaml_is_detected(self):
        self.write(
            "a_test.rs",
            'let yaml = format!(r#"\nserver:\n  host: 0.0.0.0\n'
            "  http_port: 18241\nmetrics:\n  enabled: false\n\"#);\n",
        )
        self.write("b_test.rs", self.GRPC_IMPLICIT)
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("8001", errors[0])

    def test_grpc_ownership_placeholders_pass(self):
        # audit_stream_endpoints builds gRPC config through a paired
        # placeholder set: `{grpc_port_line}` expands to a `grpc_port: N`
        # line or nothing, `{grpc_block}` to the matching `grpc:` section
        # (enabled true/false). The pair is explicit ownership; an
        # otherwise identical chunk without the placeholders is implicit.
        with_placeholders = (
            'format!("server:\\n  http_port: {p}\\n'
            '{grpc_port_line}{grpc_block}'
            'metrics:\\n  enabled: false\\n")\n'
        )
        without_placeholders = (
            'format!("server:\\n  http_port: {p}\\n'
            'metrics:\\n  enabled: false\\n")\n'
        )
        claims = ports.find_implicit_default_ports(
            "a.rs", ports.strip_comments(with_placeholders)
        )
        self.assertEqual(claims, [])
        claims = ports.find_implicit_default_ports(
            "a.rs", ports.strip_comments(without_placeholders)
        )
        self.assertEqual([claim.port for claim in claims], [8001])

    def test_grpc_enabled_placeholder_pair_passes(self):
        source = (
            'format!("server:\\n  http_port: {p}\\n'
            '{grpc_port_line}  timeout: 30.0\\n\\n'
            'grpc:\\n  enabled: {grpc_enabled}\\n\\n'
            'metrics:\\n  enabled: false\\n")\n'
        )
        claims = ports.find_implicit_default_ports(
            "a.rs", ports.strip_comments(source)
        )
        self.assertEqual(claims, [])

    def test_generic_extra_placeholder_does_not_suppress_grpc_claim(self):
        self.write(
            "a_test.rs",
            'fn yaml(p: u16, extra: &str) -> String {\n'
            '    format!("server:\\n  http_port: {p}\\n{extra}\\n'
            'metrics:\\n  enabled: false\\n")\n'
            '}\n',
        )
        self.write("b_test.rs", self.GRPC_IMPLICIT)
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("8001", errors[0])

    def test_server_string_without_http_port_is_not_a_config(self):
        self.write(
            "a_test.rs",
            'log("server:\\n  starting up");\n'
            'let other = "server:\\n  no ports here\\n";\n',
        )
        self.write("b_test.rs", self.BOTH_IMPLICIT)
        self.assertEqual(self.validate(), [])


class CliTests(GateCase):
    def test_main_returns_zero_for_valid_tree(self):
        self.write("a_test.rs", allocator(19000, 20000))
        self.assertEqual(ports.main(["--root", str(self.root)]), 0)

    def test_main_returns_one_for_invalid_tree(self):
        self.write("a_test.rs", "static NEXT: AtomicU16 = AtomicU16::new(19000);\n")
        self.assertEqual(ports.main(["--root", str(self.root)]), 1)

    def test_main_returns_one_when_tests_dir_missing(self):
        (self.root / "tests").rmdir()
        self.assertEqual(ports.main(["--root", str(self.root)]), 1)

    def test_nested_directories_are_not_scanned(self):
        nested = self.root / "tests" / "parity"
        nested.mkdir()
        (nested / "nested_test.rs").write_text(
            "static NEXT: AtomicU16 = AtomicU16::new(19000);\n",
            encoding="utf-8",
        )
        self.assertEqual(self.validate(), [])


if __name__ == "__main__":
    unittest.main()
