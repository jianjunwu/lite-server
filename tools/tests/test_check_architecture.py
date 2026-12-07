"""Self-tests for tools/check_architecture.py.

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

import check_architecture as arch  # noqa: E402


class StripNoiseTests(unittest.TestCase):
    def test_comments_and_strings_are_blanked(self):
        source = "\n".join(
            [
                "// use crate::http::from_comment;",
                "/* crate::server::from_block_comment; */",
                'const S: &str = "crate::error::from_string";',
                'const R: &str = r#"crate::proto::from_raw"#;',
                "let c = '/';",
                "use crate::http::state::AppState;",
            ]
        )
        clean = arch.strip_noise(source)
        self.assertNotIn("from_comment", clean)
        self.assertNotIn("from_block_comment", clean)
        self.assertNotIn("from_string", clean)
        self.assertNotIn("from_raw", clean)
        self.assertIn("crate::http::state::AppState", clean)
        self.assertEqual(clean.count("\n"), source.count("\n"))

    def test_char_literal_does_not_eat_lifetime(self):
        source = "fn f<'a>(x: &'a str) -> char { x.chars().next().unwrap_or('x') }"
        clean = arch.strip_noise(source)
        self.assertIn("'a", clean)
        self.assertNotIn("'x'", clean)


class UseTreeTests(unittest.TestCase):
    def test_nested_groups(self):
        paths = arch.expand_use_tree(
            "crate::{http::state::AppState, error::{AppError, Config}}"
        )
        self.assertEqual(
            paths,
            [
                "crate::http::state::AppState",
                "crate::error::AppError",
                "crate::error::Config",
            ],
        )

    def test_self_glob_and_alias(self):
        paths = arch.expand_use_tree(
            "crate::http::{self, state::AppState as State, handlers::*}"
        )
        self.assertEqual(
            paths,
            [
                "crate::http",
                "crate::http::state::AppState",
                "crate::http::handlers",
            ],
        )

    def test_external_tree(self):
        paths = arch.expand_use_tree("axum::http::{HeaderMap, StatusCode}")
        self.assertEqual(
            paths, ["axum::http::HeaderMap", "axum::http::StatusCode"]
        )


class CollectImportTests(unittest.TestCase):
    def test_inline_cfg_test_modules_are_excluded(self):
        source = "\n".join(
            [
                "use crate::http::state::AppState;",
                "#[cfg(test)]",
                "mod tests {",
                "    use crate::http::handlers::TestOnly;",
                "    #[test]",
                "    fn t() {}",
                "}",
            ]
        )
        paths = {path for path, _, _ in arch.collect_imports(source)}
        self.assertIn("http::state::AppState", paths)
        self.assertNotIn("http::handlers::TestOnly", paths)

    def test_not_test_cfg_is_kept(self):
        source = "\n".join(
            [
                "#[cfg(not(test))]",
                "mod production {",
                "    use crate::http::state::AppState;",
                "}",
            ]
        )
        paths = {path for path, _, _ in arch.collect_imports(source)}
        self.assertIn("http::state::AppState", paths)

    def test_crate_and_external_paths(self):
        source = "\n".join(
            [
                "use crate::http::state::AppState;",
                "use axum::http::{HeaderMap, StatusCode};",
                "use engine::config::Config;",
                "fn f() { let _ = crate::server::pick_latest_version(); }",
            ]
        )
        imports = arch.collect_imports(source, frozenset({"engine"}))
        paths = {(path, kind) for path, kind, _ in imports}
        self.assertIn(("http::state::AppState", "intra"), paths)
        self.assertIn(("server::pick_latest_version", "intra"), paths)
        self.assertIn(("axum::http::HeaderMap", "external"), paths)
        self.assertIn(("axum::http::StatusCode", "external"), paths)
        self.assertIn(("engine::config::Config", "workspace"), paths)


class ModulePathTests(unittest.TestCase):
    def test_paths(self):
        self.assertEqual(arch.module_path(Path("src/http/mod.rs")), "http")
        self.assertEqual(
            arch.module_path(Path("src/http/state.rs")), "http::state"
        )
        self.assertIsNone(arch.module_path(Path("src/lib.rs")))
        self.assertIsNone(arch.module_path(Path("src/main.rs")))


class GateTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.write(
            "src/worker/mod.rs",
            "use crate::http::state::AppState;\n"
            "use crate::transport::zmq::WorkerZmqClient;\n",
        )
        self.write("src/http/state.rs", "")
        self.write("src/transport/zmq.rs", "")
        self.allowlist = self.root / "allowlist.json"
        self.set_allowlist([])

    def tearDown(self):
        self.temp.cleanup()

    def write(self, rel: str, text: str) -> None:
        path = self.root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def set_allowlist(self, entries: list[dict[str, str]]) -> None:
        self.allowlist.write_text(
            json.dumps({"version": 1, "edges": entries}), encoding="utf-8"
        )

    def test_unallowlisted_violation_fails(self):
        self.set_allowlist([])
        errors, _, violations, _ = arch.check(self.root, self.allowlist)
        self.assertEqual(violations, 1)
        self.assertTrue(
            any("worker -> http::state::AppState" in error for error in errors),
            errors,
        )

    def test_matching_allowlist_passes(self):
        self.set_allowlist(
            [
                {
                    "from": "worker",
                    "to": "http::state::AppState",
                    "reason": "H3 removes the dependency",
                    "owner": "H3",
                    "expires": "0.9.0",
                }
            ]
        )
        errors, _, _, _ = arch.check(self.root, self.allowlist)
        self.assertEqual(errors, [])

    def test_path_precision_rejects_a_new_import(self):
        self.set_allowlist(
            [
                {
                    "from": "worker",
                    "to": "http::state::AppState",
                    "reason": "H3 removes the dependency",
                    "owner": "H3",
                    "expires": "0.9.0",
                }
            ]
        )
        self.write(
            "src/worker/mod.rs",
            "use crate::http::state::AppState;\n"
            "use crate::http::handlers::types::NewThing;\n",
        )
        errors, _, violations, _ = arch.check(self.root, self.allowlist)
        self.assertEqual(violations, 2)
        self.assertTrue(
            any("http::handlers::types::NewThing" in error for error in errors),
            errors,
        )

    def test_stale_allowlist_fails(self):
        self.set_allowlist(
            [
                {
                    "from": "registry",
                    "to": "server::pick_latest_version",
                    "reason": "removed by H3",
                    "owner": "H3",
                    "expires": "0.9.0",
                }
            ]
        )
        errors, _, _, _ = arch.check(self.root, self.allowlist)
        self.assertTrue(any("stale entry" in error for error in errors), errors)

    def test_test_modules_are_excluded(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            tests = root / "src" / "protocol" / "tests.rs"
            tests.parent.mkdir(parents=True)
            tests.write_text("use axum::http::HeaderMap;\n", encoding="utf-8")
            allowlist = root / "allowlist.json"
            allowlist.write_text(
                json.dumps({"version": 1, "edges": []}), encoding="utf-8"
            )
            errors, _, violations, _ = arch.check(root, allowlist)
            self.assertEqual(violations, 0)
            self.assertEqual(errors, [])

    def test_graph_is_sorted_and_deduplicated(self):
        self.write("src/ensemble/mod.rs", "use crate::http::state::AppState;\n")
        self.write("src/ensemble/exec.rs", "use crate::http::state::AppState;\n")
        errors: list[str] = []
        edges = arch.collect_edges(self.root, errors)
        self.assertEqual(errors, [])
        graph = json.loads(arch.render_graph(edges))
        self.assertEqual(
            graph["edges"],
            [
                ["ensemble", "http"],
                ["worker", "http"],
                ["worker", "transport"],
            ],
        )


class CrateScanTests(unittest.TestCase):
    """The gate must cover the extracted crate roots, not only ``src/``."""

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.write("src/lib.rs", "")
        self.allowlist = self.root / "allowlist.json"
        self.set_allowlist([])

    def tearDown(self):
        self.temp.cleanup()

    def write(self, rel: str, text: str) -> None:
        path = self.root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def write_crate(self, name: str, files: dict[str, str]) -> None:
        self.write_crate_at("crates", name, files)

    def write_facade(self, name: str, files: dict[str, str]) -> None:
        self.write_crate_at("facades", name, files)

    def write_crate_at(self, container: str, name: str, files: dict[str, str]) -> None:
        self.write(
            f"{container}/{name}/Cargo.toml",
            f'[package]\nname = "{name}"\n\n[dependencies]\n',
        )
        for rel, text in files.items():
            self.write(f"{container}/{name}/src/{rel}", text)

    def set_allowlist(self, entries: list[dict[str, str]]) -> None:
        self.allowlist.write_text(
            json.dumps({"version": 1, "edges": entries}), encoding="utf-8"
        )

    def test_module_rules_cover_crate_roots(self):
        self.write_crate(
            "engine",
            {
                "inference_queue.rs": "use crate::transport::zmq::WorkerZmqClient;\n",
                "transport/mod.rs": "",
            },
        )
        errors, _, violations, _ = arch.check(self.root, self.allowlist)
        self.assertEqual(violations, 1)
        self.assertTrue(
            any(
                "inference_queue -> transport::zmq::WorkerZmqClient" in error
                for error in errors
            ),
            errors,
        )

    def test_queue_may_use_the_transport_port(self):
        self.write_crate(
            "engine",
            {"inference_queue.rs": "use crate::transport::WorkerTransport;\n"},
        )
        errors, _, violations, _ = arch.check(self.root, self.allowlist)
        self.assertEqual(violations, 0)
        self.assertEqual(errors, [])

    def test_module_rule_allowlist_is_path_precise(self):
        self.write_crate(
            "engine",
            {
                "inference_queue.rs": "use crate::transport::zmq::WorkerZmqClient;\n",
                "transport/mod.rs": "",
            },
        )
        self.set_allowlist(
            [
                {
                    "from": "inference_queue",
                    "to": "transport::zmq::WorkerZmqClient",
                    "reason": "WorkerTransport port lands in H14",
                    "owner": "H14",
                    "expires": "0.10.0",
                }
            ]
        )
        errors, _, _, _ = arch.check(self.root, self.allowlist)
        self.assertEqual(errors, [])

        self.write(
            "crates/engine/src/inference_queue.rs",
            "use crate::transport::zmq::WorkerZmqClient;\n"
            "use crate::transport::zmq::ZMQ_RESPONSE_TIMEOUT;\n",
        )
        errors, _, violations, _ = arch.check(self.root, self.allowlist)
        self.assertEqual(violations, 2)
        self.assertTrue(
            any("ZMQ_RESPONSE_TIMEOUT" in error for error in errors), errors
        )

    def test_transport_protocol_module_is_not_client_protocol(self):
        # `transport-http` owns a transport-specific `protocol` module; the
        # `client-protocol-pure` rule is scoped to the core and must not fire.
        self.write_crate(
            "transport-http",
            {"protocol/mod.rs": "use axum::http::HeaderMap;\n"},
        )
        errors, _, violations, _ = arch.check(self.root, self.allowlist)
        self.assertEqual(violations, 0)
        self.assertEqual(errors, [])

    def test_codec_crate_cannot_depend_on_engine(self):
        self.write_crate(
            "codec-openai",
            {"lib.rs": "use engine::config::Config;\n"},
        )
        errors, _, violations, _ = arch.check(self.root, self.allowlist)
        self.assertEqual(violations, 1)
        self.assertTrue(
            any("codec_openai -> engine" in error for error in errors), errors
        )
        self.assertTrue(any("codec-pure" in error for error in errors), errors)

    def test_engine_has_no_http_stack_dependency(self):
        self.write_crate("engine", {"server.rs": "use axum::Router;\n"})
        errors, _, _, _ = arch.check(self.root, self.allowlist)
        self.assertTrue(
            any("engine -> axum" in error for error in errors), errors
        )
        self.assertTrue(
            any("engine-no-transport" in error for error in errors), errors
        )

    def test_engine_keeps_zmq_and_tonic_until_the_ports_land(self):
        self.write_crate(
            "engine",
            {
                "transport.rs": "use zmq::Context;\n",
                "telemetry.rs": "use tonic::metadata::MetadataMap;\n",
            },
        )
        errors, _, violations, _ = arch.check(self.root, self.allowlist)
        self.assertEqual(violations, 0)
        self.assertEqual(errors, [])

    def test_graph_qualifies_crate_modules_and_workspace_edges(self):
        self.write("src/server/mod.rs", "use engine::config::Config;\n")
        self.write_crate(
            "engine",
            {
                "config.rs": "",
                "inference_queue.rs": "use crate::config::Config;\n",
            },
        )
        edges = arch.collect_edges(self.root, [])
        graph = json.loads(arch.render_graph(edges))
        self.assertEqual(
            graph["edges"],
            [
                ["engine::inference_queue", "engine::config"],
                ["server", "engine"],
            ],
        )

    def test_workspace_crates_covers_facades(self):
        self.write_facade(
            "lite-server-worker",
            {"lib.rs": ""},
        )
        crates = arch.workspace_crates(self.root)
        self.assertEqual(
            crates["lite_server_worker"],
            self.root / "facades" / "lite-server-worker",
        )

    def test_collect_edges_covers_facade_sources(self):
        self.write_crate("worker-protocol", {"handshake.rs": ""})
        self.write_facade(
            "lite-server-worker-protocol",
            {"lib.rs": "use worker_protocol::handshake::Hello;\n"},
        )
        edges = arch.collect_edges(self.root, [])
        graph = json.loads(arch.render_graph(edges))
        self.assertIn(
            ["lite_server_worker_protocol", "worker_protocol"], graph["edges"]
        )


if __name__ == "__main__":
    unittest.main()
