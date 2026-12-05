#!/usr/bin/env python3
"""Merge workspace rustdoc JSON into the facade crate's JSON.

cargo-semver-checks cannot follow cross-crate ``pub use`` re-exports
(obi1kenobi/cargo-semver-checks#638): a facade crate that re-exports its
workspace crates looks like it deleted its entire public API, so the semver
gate reports hundreds of false ``*_missing`` failures after the workspace
split.

This tool splices the workspace crates' rustdoc JSON into the facade's:

* every dependency crate's items are copied into the facade ``index`` with
  offset ids so nothing collides;
* ``use`` items whose target lives in another workspace crate are rewired to
  the target crate's merged item id, so the checker's module-tree walk can
  follow facade re-exports exactly like rustc does;
* the ``paths`` table is merged and every item reachable from the facade root
  is (re)registered under its ``lite_server::...`` import path, which is the
  name the checker compares against the baseline.

Usage:
    python tools/semver_facade_rustdoc.py \
        --facade target/doc/lite_server.json \
        --dep target/doc/engine.json --dep ... \
        --baseline <baseline lite_server.json> \
        --out merged.json

The baseline is optional; when given, items reachable through several facade
paths keep the same canonical path string the baseline used, so signature
comparisons render identical type names on both sides.
"""

from __future__ import annotations

import argparse
import json
import sys

# Dep-crate ids are shifted by slot * OFFSET_STEP. rustdoc ids are small
# sequential integers per crate; 100M leaves room for ~35 crates below the
# external-crate key range.
OFFSET_STEP = 100_000_000

# Merged external-crate keys live above every offset item id but below u32::MAX.
EXTERNAL_KEY_BASE = 4_000_000_000

# rustdoc JSON item kinds that can appear in the paths table, mapped from the
# item's `inner` key.
PATH_KIND = {
    "module": "module",
    "struct": "struct",
    "enum": "enum",
    "union": "union",
    "trait": "trait",
    "function": "function",
    "type_alias": "type_alias",
    "static": "static",
    "constant": "constant",
    "macro": "macro",
    "proc_attribute": "proc_attribute",
    "proc_derive": "proc_derive",
    "extern_crate": "extern_crate",
    "trait_alias": "trait_alias",
}


def load(path: str) -> dict:
    with open(path) as f:
        return json.load(f)


def crate_name(crate: dict) -> str:
    return crate["index"][str(crate["root"])]["name"]


class CrateMerger:
    def __init__(self, facade: dict, deps: list[dict], baseline: dict | None):
        self.facade = facade
        self.deps = deps
        self.out_index = {int(k): v for k, v in facade["index"].items()}
        self.out_paths = {int(k): v for k, v in facade["paths"].items()}
        self.out_external = dict(facade.get("external_crates", {}))
        self.external_by_name = {c["name"]: int(k) for k, c in self.out_external.items()}
        self.next_external_key = EXTERNAL_KEY_BASE
        self.dep_names = {crate_name(d) for d in deps}
        self.offsets = {crate_name(d): (i + 1) * OFFSET_STEP for i, d in enumerate(deps)}
        # Per-crate reverse lookup: ("::".join(path), kind) -> id in that crate.
        self.path_to_id = {}
        for d in [facade] + deps:
            table = {}
            for id_str, entry in d["paths"].items():
                table[("::".join(entry["path"]), entry["kind"])] = int(id_str)
            self.path_to_id[crate_name(d)] = table
        self.baseline_paths = set()
        if baseline:
            for entry in baseline["paths"].values():
                self.baseline_paths.add("::".join(entry["path"]))

    def remap_external_crate_id(self, dep: dict, crate_id: int) -> int:
        if crate_id == 0:
            return 0
        name = dep["external_crates"][str(crate_id)]["name"]
        if name in self.dep_names:
            # Workspace crates are merged, not external.
            return 0
        if name not in self.external_by_name:
            self.external_by_name[name] = self.next_external_key
            self.out_external[str(self.next_external_key)] = dep["external_crates"][str(crate_id)]
            self.next_external_key += 1
        return self.external_by_name[name]

    def remap_value(self, value, dep: dict, id_set: set[int], offset: int):
        """Deep-remap every integer that is a known item id of `dep`."""
        if isinstance(value, dict):
            out = {}
            for k, v in value.items():
                if k in ("span", "discriminant"):
                    out[k] = v
                    continue
                if k == "crate_id" and isinstance(v, int):
                    out[k] = self.remap_external_crate_id(dep, v)
                    continue
                out[k] = self.remap_value(v, dep, id_set, offset)
            return out
        if isinstance(value, list):
            return [self.remap_value(v, dep, id_set, offset) for v in value]
        if isinstance(value, int) and not isinstance(value, bool) and value in id_set:
            return value + offset
        return value

    def resolve_use_target(self, dep: dict, original_use_id: int) -> int | None:
        """Return the merged id of a `use` item's target, or None to keep the
        uniformly offset dep-local id."""
        entry = dep["paths"].get(str(original_use_id))
        if entry is None:
            return None
        if entry["crate_id"] != 0:
            owner = dep["external_crates"][str(entry["crate_id"])]["name"]
            if owner in self.dep_names:
                target = self.path_to_id[owner].get(("::".join(entry["path"]), entry["kind"]))
                if target is not None:
                    return target + self.offsets[owner]
        return None

    def merge_dep(self, dep: dict):
        offset = self.offsets[crate_name(dep)]
        id_set = {int(i) for i in dep["index"]} | {int(i) for i in dep["paths"]}
        for id_str, entry in dep["paths"].items():
            new_entry = dict(entry)
            new_entry["crate_id"] = self.remap_external_crate_id(dep, entry["crate_id"])
            self.out_paths[int(id_str) + offset] = new_entry
        for id_str, item in dep["index"].items():
            new_item = self.remap_value(item, dep, id_set, offset)
            if "use" in item["inner"]:
                resolved = self.resolve_use_target(dep, item["inner"]["use"]["id"])
                if resolved is not None:
                    new_item["inner"]["use"]["id"] = resolved
            self.out_index[int(id_str) + offset] = new_item

    def rewire_facade_uses(self):
        for id_str in self.facade["index"]:
            item = self.out_index[int(id_str)]
            if "use" not in item["inner"]:
                continue
            use = item["inner"]["use"]
            resolved = self.resolve_use_target(self.facade, use["id"])
            if resolved is not None:
                use["id"] = resolved

    @staticmethod
    def kind_of(item: dict) -> str:
        return next(iter(item["inner"].keys()))

    def register_facade_paths(self):
        """Register lite_server:: paths for every item reachable from the root.

        Mirrors rustc name resolution through modules, named re-exports, and
        glob re-exports. When one item is reachable through several paths, the
        baseline's canonical path wins so type names compare equal.
        """
        candidates: dict[int, list[tuple[str, ...]]] = {}
        kinds: dict[int, str] = {}

        def note(item_id: int, path: tuple[str, ...], kind: str):
            entry = candidates.setdefault(item_id, [])
            if path not in entry:
                entry.append(path)
            kinds.setdefault(item_id, kind)

        def resolve_alias(item_id: int) -> tuple[int, dict] | tuple[None, None]:
            """Follow chains of named `use` items to the defining item."""
            seen = set()
            while True:
                if item_id in seen:
                    return None, None
                seen.add(item_id)
                item = self.out_index.get(item_id)
                if item is None:
                    return None, None
                if "use" in item["inner"] and not item["inner"]["use"]["is_glob"]:
                    item_id = item["inner"]["use"]["id"]
                    continue
                return item_id, item

        def walk(item_id: int, prefix: tuple[str, ...]):
            item = self.out_index.get(item_id)
            if item is None:
                return
            kind = self.kind_of(item)
            if kind == "use":
                use = item["inner"]["use"]
                if use["is_glob"]:
                    target, target_item = resolve_alias(use["id"])
                    if target_item is not None and self.kind_of(target_item) == "module":
                        walk_module(target, prefix, set())
                    return
                name = use["name"]
                if name == "_":
                    return
                target, target_item = resolve_alias(use["id"])
                if target_item is None:
                    return
                target_kind = self.kind_of(target_item)
                note(target, prefix + (name,), PATH_KIND.get(target_kind, target_kind))
                if target_kind == "module":
                    walk_module(target, prefix + (name,), set())
                return
            name = item.get("name")
            if not name:
                return
            note(item_id, prefix + (name,), PATH_KIND.get(kind, kind))
            if kind == "module":
                walk_module(item_id, prefix + (name,), set())

        def walk_module(module_id: int, prefix: tuple[str, ...], visiting: set[int]):
            if module_id in visiting:
                return
            visiting = visiting | {module_id}
            module = self.out_index.get(module_id)
            if module is None:
                return
            for child in module["inner"]["module"]["items"]:
                child_item = self.out_index.get(child)
                if child_item is None:
                    continue
                if child_item.get("visibility") not in (None, "public"):
                    continue
                walk(child, prefix)

        root = self.out_index[self.facade["root"]]
        for child in root["inner"]["module"]["items"]:
            child_item = self.out_index.get(child)
            if child_item is None:
                continue
            if child_item.get("visibility") not in (None, "public"):
                continue
            walk(child, ("lite_server",))

        for item_id, paths in candidates.items():
            chosen = None
            for p in paths:
                if "::".join(p) in self.baseline_paths:
                    chosen = p
                    break
            if chosen is None:
                chosen = min(paths, key=len)
            self.out_paths[item_id] = {
                "crate_id": 0,
                "path": list(chosen),
                "kind": kinds[item_id],
            }

    def run(self) -> dict:
        for dep in self.deps:
            self.merge_dep(dep)
        self.rewire_facade_uses()
        self.register_facade_paths()
        out = dict(self.facade)
        out["index"] = {str(k): v for k, v in self.out_index.items()}
        out["paths"] = {str(k): v for k, v in self.out_paths.items()}
        out["external_crates"] = self.out_external
        return out


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--facade", required=True, help="rustdoc JSON of the facade crate")
    parser.add_argument(
        "--dep",
        action="append",
        default=[],
        help="rustdoc JSON of a workspace crate the facade re-exports (repeatable)",
    )
    parser.add_argument("--baseline", help="optional baseline facade JSON for path canonicalization")
    parser.add_argument("--out", required=True, help="output path for the merged JSON")
    args = parser.parse_args()

    facade = load(args.facade)
    deps = [load(p) for p in args.dep]
    baseline = load(args.baseline) if args.baseline else None

    for dep in deps:
        if crate_name(dep) == crate_name(facade):
            print(f"error: facade crate {crate_name(facade)} passed as --dep", file=sys.stderr)
            return 2
        if dep["format_version"] != facade["format_version"]:
            print(
                f"error: format_version mismatch: facade {facade['format_version']} "
                f"vs {crate_name(dep)} {dep['format_version']}",
                file=sys.stderr,
            )
            return 2

    merger = CrateMerger(facade, deps, baseline)
    merged = merger.run()
    with open(args.out, "w") as f:
        json.dump(merged, f)
    print(
        f"merged {len(deps)} crates into {crate_name(facade)}: "
        f"{len(merged['index'])} items, {len(merged['paths'])} paths"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
