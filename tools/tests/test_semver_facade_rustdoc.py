#!/usr/bin/env python3
"""Self-tests for tools/semver_facade_rustdoc.py.

Builds two tiny synthetic rustdoc-JSON documents (a facade and a dependency),
runs the merger, and asserts the spliced items, rewired `use` targets, and
registered facade paths the semver checker relies on.
"""

from __future__ import annotations

import importlib.util
import json
import sys
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    "semver_facade_rustdoc", REPO_ROOT / "tools" / "semver_facade_rustdoc.py"
)
merger_mod = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = merger_mod
SPEC.loader.exec_module(merger_mod)


def item(id_, name, inner, visibility="public"):
    return {
        "id": id_,
        "crate_id": 0,
        "name": name,
        "span": None,
        "visibility": visibility,
        "docs": None,
        "links": {},
        "attrs": [],
        "deprecation": None,
        "inner": inner,
    }


def make_crate(name, index, paths, external=None, root=0):
    return {
        "root": root,
        "crate_version": "0.1.0",
        "format_version": 61,
        "index": {str(k): v for k, v in index.items()},
        "paths": {str(k): v for k, v in paths.items()},
        "external_crates": {str(k): v for k, v in (external or {}).items()},
    }


def use_item(id_, source, name, target, is_glob=False):
    return item(id_, None, {"use": {"source": source, "name": name, "id": target, "is_glob": is_glob}})


def module_item(id_, name, children):
    return item(id_, name, {"module": {"items": children, "is_crate": False}})


class MergerTest(unittest.TestCase):
    def setUp(self):
        # engine: root(0) -> config module(1) -> Config struct(2), plus a glob
        # module re-export chain root(0) -> proto(5) -> gen module(6) with
        # glob use(7) -> wire module(8) -> Request struct(9).
        self.engine = make_crate(
            "engine",
            {
                0: module_item(0, "engine", [1, 5]),
                1: module_item(1, "config", [2]),
                2: item(2, "Config", {"struct": {"kind": {"plain": {}}, "generics": {}}}),
                5: module_item(5, "proto", [6]),
                6: module_item(6, "gen", [7]),
                7: use_item(7, "engine::wire", "wire", 8, is_glob=True),
                8: module_item(8, "wire", [9]),
                9: item(9, "Request", {"struct": {"kind": {"plain": {}}, "generics": {}}}),
            },
            {
                0: {"crate_id": 0, "path": ["engine"], "kind": "module"},
                1: {"crate_id": 0, "path": ["engine", "config"], "kind": "module"},
                2: {"crate_id": 0, "path": ["engine", "config", "Config"], "kind": "struct"},
                5: {"crate_id": 0, "path": ["engine", "proto"], "kind": "module"},
                6: {"crate_id": 0, "path": ["engine", "proto", "gen"], "kind": "module"},
                8: {"crate_id": 0, "path": ["engine", "wire"], "kind": "module"},
                9: {"crate_id": 0, "path": ["engine", "wire", "Request"], "kind": "struct"},
            },
        )
        # facade: root(0) with `pub use engine::config;`(1) and
        # `pub use engine::proto;`(2). Target ids reference the facade's own
        # paths entries (10 -> engine::config, 11 -> engine::proto), the way
        # rustdoc records cross-crate re-exports.
        self.facade = make_crate(
            "lite_server",
            {
                0: module_item(0, "lite_server", [1, 2]),
                1: use_item(1, "engine::config", "config", 10),
                2: use_item(2, "engine::proto", "proto", 11),
            },
            {
                0: {"crate_id": 0, "path": ["lite_server"], "kind": "module"},
                10: {"crate_id": 1, "path": ["engine", "config"], "kind": "module"},
                11: {"crate_id": 1, "path": ["engine", "proto"], "kind": "module"},
            },
            external={1: {"name": "engine", "html_root_url": None, "path": None}},
        )
        self.merged = merger_mod.CrateMerger(self.facade, [self.engine], None).run()

    def path_of(self, item_id):
        entry = self.merged["paths"].get(str(item_id))
        return None if entry is None else "::".join(entry["path"])

    def test_dependency_items_are_spliced_with_offset(self):
        offset = merger_mod.OFFSET_STEP
        self.assertIn(str(offset + 2), self.merged["index"])
        self.assertEqual(self.merged["index"][str(offset + 2)]["name"], "Config")

    def test_facade_use_items_are_rewired_to_merged_targets(self):
        offset = merger_mod.OFFSET_STEP
        self.assertEqual(self.merged["index"]["1"]["inner"]["use"]["id"], offset + 1)
        self.assertEqual(self.merged["index"]["2"]["inner"]["use"]["id"], offset + 5)

    def test_reexported_module_contents_get_facade_paths(self):
        offset = merger_mod.OFFSET_STEP
        self.assertEqual(self.path_of(offset + 1), "lite_server::config")
        self.assertEqual(self.path_of(offset + 2), "lite_server::config::Config")
        self.assertEqual(self.path_of(offset + 5), "lite_server::proto")

    def test_glob_reexport_registers_target_children(self):
        offset = merger_mod.OFFSET_STEP
        # The glob lives in `proto::gen`, so the wire module's children are
        # importable under `lite_server::proto::gen`.
        self.assertEqual(self.path_of(offset + 9), "lite_server::proto::gen::Request")

    def test_baseline_path_wins_for_duplicate_reexports(self):
        # Reach Config through a second facade alias; with a baseline that
        # knows `lite_server::config::Config`, the canonical path must stay
        # the baseline one regardless of alias order.
        facade = json.loads(json.dumps(self.facade))
        facade["index"]["0"]["inner"]["module"]["items"].append(3)
        facade["index"]["3"] = use_item(3, "engine::config::Config", "Config", 12)
        facade["paths"]["12"] = {"crate_id": 1, "path": ["engine", "config", "Config"], "kind": "struct"}
        baseline = make_crate(
            "lite_server",
            {},
            {5: {"crate_id": 0, "path": ["lite_server", "config", "Config"], "kind": "struct"}},
        )
        merged = merger_mod.CrateMerger(facade, [self.engine], baseline).run()
        entry = merged["paths"][str(merger_mod.OFFSET_STEP + 2)]
        self.assertEqual("::".join(entry["path"]), "lite_server::config::Config")

    def test_private_children_are_not_registered(self):
        engine = json.loads(json.dumps(self.engine))
        engine["index"]["1"]["inner"]["module"]["items"].append(3)
        engine["index"]["3"] = item(
            3, "Secret", {"struct": {"kind": {"plain": {}}, "generics": {}}}, visibility="crate"
        )
        engine["paths"]["3"] = {"crate_id": 0, "path": ["engine", "config", "Secret"], "kind": "struct"}
        merged = merger_mod.CrateMerger(self.facade, [engine], None).run()
        entry = merged["paths"].get(str(merger_mod.OFFSET_STEP + 3))
        # The dep-local path survives (type rendering) but no facade path is
        # registered for a non-public item.
        self.assertEqual("::".join(entry["path"]), "engine::config::Secret")


if __name__ == "__main__":
    unittest.main()
