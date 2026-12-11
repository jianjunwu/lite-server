"""Self-tests for tools/check_e2e_isolation.py.

Run with:
    python -m unittest discover -s tools/tests -p 'test_*.py'
"""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import check_e2e_isolation as isolation  # noqa: E402


class GateCase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        (self.root / "tests").mkdir()

    def write(self, name: str, source: str) -> None:
        (self.root / "tests" / name).write_text(source, encoding="utf-8")

    def validate(self) -> list[str]:
        return isolation.validate(self.root)


class PortAllocatorTests(GateCase):
    def test_atomic_u16_allocator_fails(self):
        self.write(
            "a_test.rs",
            "fn next_test_port() -> u16 {\n"
            "    static NEXT: AtomicU16 = AtomicU16::new(19000);\n"
            "    NEXT.fetch_add(1, Ordering::Relaxed)\n"
            "}\n",
        )
        errors = self.validate()
        self.assertTrue(any("AtomicU16" in error for error in errors))
        self.assertTrue(any("a_test.rs:2" in error for error in errors))
        self.assertTrue(any("next_test_port" in error for error in errors))

    def test_renamed_atomic_port_counter_fails(self):
        self.write(
            "a_test.rs",
            "static PORT_CURSOR: AtomicUsize = AtomicUsize::new(20000);\n",
        )
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("PORT_CURSOR", errors[0])

    def test_next_test_port_function_fails(self):
        self.write(
            "a_test.rs",
            "fn next_test_port() -> u16 {\n"
            '    TcpListener::bind("127.0.0.1:0")\n'
            "        .unwrap().local_addr().unwrap().port()\n"
            "}\n",
        )
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("next_test_port", errors[0])

    def test_fixed_port_const_fails(self):
        self.write("a_test.rs", "const HTTP_PORT: u16 = 18010;\n")
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("18010", errors[0])

    def test_non_port_atomic_and_constants_pass(self):
        self.write(
            "a_test.rs",
            "static REQUESTS: AtomicUsize = AtomicUsize::new(0);\n"
            "static SMALL_ID: AtomicU16 = AtomicU16::new(1);\n"
            "const TIMEOUT_MS: u64 = 18010;\n",
        )
        self.assertEqual(self.validate(), [])

    def test_allocator_in_comments_is_ignored(self):
        self.write(
            "a_test.rs",
            "// static NEXT: AtomicU16 = AtomicU16::new(19000);\n"
            "/* fn next_test_port() {}\n"
            "   const HTTP_PORT: u16 = 18010; */\n",
        )
        self.assertEqual(self.validate(), [])


class ServerYamlPortTests(GateCase):
    def test_nonzero_escaped_yaml_ports_fail(self):
        self.write(
            "a_test.rs",
            'let yaml = "server:\\n  http_port: 8000\\n'
            '  grpc_port: 8001\\n  metrics_port: 8002\\n";\n',
        )
        errors = self.validate()
        self.assertEqual(len(errors), 3)
        self.assertTrue(any("http_port: 8000" in error for error in errors))
        self.assertTrue(any("grpc_port: 8001" in error for error in errors))
        self.assertTrue(any("metrics_port: 8002" in error for error in errors))

    def test_nonzero_raw_yaml_port_reports_exact_line(self):
        self.write(
            "a_test.rs",
            "fn cfg() -> String {\n"
            '    format!(r#"\nserver:\n  host: 127.0.0.1\n'
            '  http_port: 18090\ngrpc:\n  enabled: false\n"#)\n'
            "}\n",
        )
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("a_test.rs:5", errors[0])
        self.assertIn("18090", errors[0])

    def test_port_zero_yaml_passes(self):
        self.write(
            "a_test.rs",
            'let a = "server:\\n  http_port: 0\\n  grpc_port: 0\\n";\n'
            'let b = r#"server:\n  metrics_port: 0\n"#;\n',
        )
        self.assertEqual(self.validate(), [])

    def test_structural_template_replace_to_zero_passes(self):
        self.write(
            "a_test.rs",
            "let generated = read_template();\n"
            "let patched = generated\n"
            '    .replace("http_port: 8000", "http_port: 0")\n'
            '    .replace("grpc_port: 8001", "grpc_port: 0");\n',
        )
        self.assertEqual(self.validate(), [])

    def test_template_replace_to_another_fixed_port_fails(self):
        self.write(
            "a_test.rs",
            'let patched = generated.replace("http_port: 8000", "http_port: 9000");\n',
        )
        errors = self.validate()
        self.assertEqual(len(errors), 2)
        self.assertTrue(any("8000" in error for error in errors))
        self.assertTrue(any("9000" in error for error in errors))

    def test_template_replace_zero_to_fixed_port_fails(self):
        self.write(
            "a_test.rs",
            'let patched = generated.replace("http_port: 0", "http_port: 8000");\n',
        )
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("8000", errors[0])

    def test_template_contains_and_assertions_pass(self):
        self.write(
            "a_test.rs",
            "let patched = patch_template();\n"
            'assert!(!patched.contains("http_port: 8000"), "patch missed");\n'
            'assert_eq!(rendered, "http_port: 8000");\n'
            'assert_ne!(rendered, "server:\\n  grpc_port: 8001\\n");\n',
        )
        self.assertEqual(self.validate(), [])

    def test_dynamic_port_from_held_listener_passes(self):
        self.write(
            "a_test.rs",
            "#[tokio::test]\n"
            "async fn conflict_test() {\n"
            '    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();\n'
            "    let grpc_port = held.local_addr().unwrap().port();\n"
            '    let yaml = format!("server:\\n  http_port: 0\\n'
            '  grpc_port: {grpc_port}\\n");\n'
            "    let server = ServerConfig::new(&repo).grpc_port(grpc_port);\n"
            "}\n",
        )
        self.assertEqual(self.validate(), [])

    def test_non_yaml_builder_call_passes(self):
        self.write(
            "a_test.rs",
            "let built = lite_server::config::ServerConfig::builder()\n"
            "    .http_port(9100)\n"
            "    .build()\n"
            "    .unwrap();\n"
            "assert_eq!(built.http_port, 9100);\n",
        )
        self.assertEqual(self.validate(), [])

    def test_yaml_port_in_comment_is_ignored(self):
        self.write(
            "a_test.rs",
            '// let yaml = "server:\\n  http_port: 8000\\n";\n'
            '/* r#"server:\n  grpc_port: 8001\n"# */\n',
        )
        self.assertEqual(self.validate(), [])


class ProcessCleanupTests(GateCase):
    def test_kill_stale_on_port_fails(self):
        self.write("a_test.rs", "fn boot() { kill_stale_on_port(18010); }\n")
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("kill_stale_on_port", errors[0])

    def test_generic_pkill_and_killall_fail(self):
        self.write(
            "a_test.rs",
            'Command::new("pkill").args(["-f", "lite-server"]);\n'
            'Command::new("sh").arg("-c").arg("pkill -f echo-worker");\n'
            'Command::new("killall").arg("lite-server-core");\n',
        )
        errors = self.validate()
        self.assertEqual(len(errors), 3)

    def test_lsof_port_lookup_fails(self):
        self.write(
            "a_test.rs",
            'let pids = Command::new("lsof")\n'
            '    .args(["-ti", &format!("tcp:{port}")])\n'
            '    .output();\n',
        )
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("lsof", errors[0])

    def test_lsof_shell_port_lookup_fails(self):
        self.write(
            "a_test.rs",
            'let out = Command::new("sh").arg("-c")\n'
            '    .arg("lsof -i :8000 -sTCP:LISTEN -t | xargs kill");\n',
        )
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("lsof", errors[0])

    def test_pid_scoped_lsof_inspection_passes(self):
        self.write(
            "a_test.rs",
            "fn established_tcp(pid: u32) -> usize {\n"
            '    let out = Command::new("lsof")\n'
            '        .args(["-nP", "-a", "-p", &pid.to_string(),\n'
            '               "-iTCP", "-sTCP:ESTABLISHED"])\n'
            "        .output();\n"
            "    0\n"
            "}\n",
        )
        self.assertEqual(self.validate(), [])

    def test_owned_child_and_repo_scoped_cleanup_pass(self):
        self.write(
            "a_test.rs",
            "fn stop(mut child: std::process::Child, pid: i32) {\n"
            "    let _ = child.kill();\n"
            "    unsafe { libc::kill(pid, libc::SIGTERM); }\n"
            "}\n",
        )
        self.assertEqual(self.validate(), [])

    def test_cleanup_names_in_comments_are_ignored(self):
        self.write(
            "a_test.rs",
            "// kill_stale_on_port(8000);\n"
            '/* Command::new("pkill").arg("-f").arg("server"); */\n',
        )
        self.assertEqual(self.validate(), [])


class SerialAttributeTests(GateCase):
    def test_unkeyed_serial_fails(self):
        self.write(
            "a_test.rs",
            "#[serial]\n"
            "fn a() {}\n"
            "#[serial_test::serial]\n"
            "fn b() {}\n"
            "#[ serial () ]\n"
            "fn c() {}\n",
        )
        errors = self.validate()
        self.assertEqual(len(errors), 3)

    def test_named_serial_groups_pass(self):
        self.write(
            "a_test.rs",
            "#[serial(logging_init)]\n"
            "fn a() {}\n"
            "#[serial_test::serial(http_connections)]\n"
            "async fn b() {}\n"
            "#[serial_test::serial(python_shim)]\n"
            "fn c() {}\n",
        )
        self.assertEqual(self.validate(), [])

    def test_serial_in_comment_is_ignored(self):
        self.write("a_test.rs", "// #[serial]\n/* #[serial_test::serial] */\n")
        self.assertEqual(self.validate(), [])


class PidTempPathTests(GateCase):
    def test_pid_only_temp_dir_fails(self):
        self.write(
            "a_test.rs",
            "let dir = std::env::temp_dir()\n"
            '    .join(format!("lite-server-test-{}", std::process::id()));\n',
        )
        errors = self.validate()
        self.assertEqual(len(errors), 1)
        self.assertIn("PID-only temp path", errors[0])

    def test_pid_only_slash_tmp_path_fails(self):
        self.write(
            "a_test.rs",
            'let repo = PathBuf::from(format!("/tmp/repo-{}", process::id()));\n',
        )
        errors = self.validate()
        self.assertEqual(len(errors), 1)

    def test_pid_bound_to_variable_temp_dir_fails(self):
        self.write(
            "a_test.rs",
            "let pid = std::process::id();\n"
            'let dir = std::env::temp_dir().join(format!("test-{pid}"));\n',
        )
        errors = self.validate()
        self.assertEqual(len(errors), 1)

    def test_pid_with_uuid_temp_dir_passes(self):
        self.write(
            "a_test.rs",
            "fn unique_tmp(tag: &str) -> std::path::PathBuf {\n"
            "    std::env::temp_dir().join(format!(\n"
            '        "lite-server-audit-{}-{}-{}",\n'
            "        tag,\n"
            "        std::process::id(),\n"
            "        uuid::Uuid::new_v4()\n"
            "    ))\n"
            "}\n",
        )
        self.assertEqual(self.validate(), [])

    def test_process_id_for_signal_tests_passes(self):
        self.write(
            "a_test.rs",
            "#[cfg(unix)]\n"
            "fn watch_parent(child: &std::process::Child) {\n"
            "    let parent = std::process::id();\n"
            "    let child_pid = child.id() as i32;\n"
            "    unsafe { libc::kill(parent as i32, libc::SIGCONT); }\n"
            "    unsafe { libc::kill(child_pid, libc::SIGKILL); }\n"
            "}\n",
        )
        self.assertEqual(self.validate(), [])


class LexerAndCliTests(GateCase):
    def test_urls_and_nested_comments_do_not_confuse_lexer(self):
        self.write(
            "a_test.rs",
            '/* outer /* inner */ still comment: #[serial] */\n'
            'let url = "http://127.0.0.1:0/health"; // trailing #[serial]\n'
            'let quote = "a \\"quoted\\" string with ; and { braces }";\n',
        )
        self.assertEqual(self.validate(), [])

    def test_main_returns_zero_for_valid_tree(self):
        self.write("a_test.rs", 'let yaml = "server:\\n  http_port: 0\\n";\n')
        self.assertEqual(isolation.main(["--root", str(self.root)]), 0)

    def test_main_returns_one_for_invalid_tree(self):
        self.write("a_test.rs", "#[serial]\nfn shared() {}\n")
        self.assertEqual(isolation.main(["--root", str(self.root)]), 1)

    def test_main_returns_one_when_tests_dir_missing(self):
        (self.root / "tests").rmdir()
        self.assertEqual(isolation.main(["--root", str(self.root)]), 1)

    def test_nested_directories_are_not_scanned(self):
        nested = self.root / "tests" / "common"
        nested.mkdir()
        (nested / "helper.rs").write_text("#[serial]\n", encoding="utf-8")
        self.assertEqual(self.validate(), [])


if __name__ == "__main__":
    unittest.main()
