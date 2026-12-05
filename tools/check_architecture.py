#!/usr/bin/env python3
"""Enforce the 0.9.0 layering rule and the checked-in module graph.

The gate parses Rust ``use`` statements and inline ``crate::`` paths from the
core ``src/`` tree and every ``crates/*/src`` and ``facades/*/src`` workspace
member, builds the module and crate graph, and checks forbidden edges against a
path-precise allowlist. The architectural target and rationale live in
``.agents/notes/implemented/architecture/2026-11-10-layered-request-context-and-seams.md``.

Two rule families cover the physical layout:

* ``ModuleRule`` scopes a top-level module name inside one or more crates and
  forbids transport modules (``crate::http``) or transport crate roots
  (``axum``) from it.
* ``CrateRule`` scopes a whole crate and forbids workspace or third-party
  dependencies at the crate boundary (``codec-*`` must not depend on
  ``engine``).

The allowlist is path-precise on purpose: allowing ``ensemble -> http::state::AppState``
does not allow a new ``ensemble -> http::handlers::...`` edge. When a slice fixes
an inversion, its allowlist entry becomes stale and this gate fails until the
entry is removed.

Usage:
    python tools/check_architecture.py
    python tools/check_architecture.py --update-graph
    python tools/check_architecture.py --root PATH --allowlist PATH
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path

DEFAULT_GRAPH = Path("tools/architecture/module-graph.json")
DEFAULT_ALLOWLIST = Path("tools/architecture/allowlist.json")

CORE_CRATE = "lite_server"
# Internal crates live in crates/; publishable lite-server-* compatibility
# facades live in facades/. Both are workspace members with the same rules.
WORKSPACE_CRATE_PREFIXES = ("crates", "facades")

# Transport crates banned inside the hexagon and the client-protocol codecs.
TRANSPORT_CRATES = frozenset({"axum", "tonic", "zmq", "tower", "hyper", "http"})
TRANSPORT_MODULES = frozenset({"http", "grpc", "transport"})

# Crates that only the composition root or a transport adapter may depend on.
ADAPTER_CRATES = frozenset(
    {
        "transport_common",
        "transport_http",
        "transport_grpc",
        "codec_native",
        "codec_kserve",
        "codec_openai",
        "launcher_python",
        "launcher_rust",
        "connector_external",
    }
)


@dataclass(frozen=True)
class ModuleRule:
    """One named rule scoped to top-level modules inside one or more crates.

    ``crates`` empty means every crate. Rules whose source module does not
    exist yet are dormant; they start enforcing as soon as the module lands, so
    a new layer cannot be added without the rule.
    """

    name: str
    sources: frozenset[str]
    crates: frozenset[str] = frozenset()
    forbidden_modules: frozenset[str] = frozenset()
    # Path-precise intra-crate bans, e.g. `transport::zmq` while the
    # `transport::WorkerTransport` port stays available.
    forbidden_path_prefixes: frozenset[str] = frozenset()
    forbidden_crates: frozenset[str] = frozenset()


@dataclass(frozen=True)
class CrateRule:
    """One named rule scoped to a whole crate, including cross-crate imports."""

    name: str
    crates: frozenset[str]
    forbidden_crates: frozenset[str] = frozenset()
    forbidden_modules: frozenset[str] = frozenset()


ENGINE_CRATES = frozenset({CORE_CRATE, "engine"})

MODULE_RULES = (
    ModuleRule(
        "domain-pure",
        frozenset({"domain"}),
        crates=ENGINE_CRATES,
        forbidden_modules=TRANSPORT_MODULES,
        forbidden_crates=TRANSPORT_CRATES,
    ),
    ModuleRule(
        "application-pure",
        frozenset({"application"}),
        crates=ENGINE_CRATES,
        forbidden_modules=TRANSPORT_MODULES,
        forbidden_crates=TRANSPORT_CRATES,
    ),
    ModuleRule(
        # `protocol` is the 0.8 name; `client_protocol` is the target module.
        # Scoped to the core: `transport-http` has its own `protocol` module
        # that legitimately owns transport-specific detection.
        "client-protocol-pure",
        frozenset({"protocol", "client_protocol"}),
        crates=frozenset({CORE_CRATE}),
        forbidden_modules=TRANSPORT_MODULES,
        forbidden_crates=TRANSPORT_CRATES,
    ),
    ModuleRule(
        "worker-no-http",
        frozenset({"worker"}),
        crates=ENGINE_CRATES,
        forbidden_modules=frozenset({"http"}),
    ),
    ModuleRule(
        "ensemble-no-http",
        frozenset({"ensemble"}),
        crates=ENGINE_CRATES,
        forbidden_modules=frozenset({"http"}),
    ),
    ModuleRule(
        "registry-no-server",
        frozenset({"registry"}),
        crates=ENGINE_CRATES,
        forbidden_modules=frozenset({"server"}),
    ),
    # The queue consumes the `transport::WorkerTransport` port; the concrete
    # ZMQ client stays an adapter detail.
    ModuleRule(
        "queue-no-concrete-transport",
        frozenset({"inference_queue"}),
        crates=ENGINE_CRATES,
        forbidden_path_prefixes=frozenset({"transport::zmq"}),
    ),
)

CRATE_RULES = (
    CrateRule(
        "ids-leaf",
        frozenset({"ids"}),
        forbidden_crates=TRANSPORT_CRATES
        | ADAPTER_CRATES
        | frozenset(
            {
                "engine",
                "worker_protocol",
                "worker_sdk",
                "worker_backend",
                "worker_runtime",
                "client_protocol",
                "codec_native",
                "codec_kserve",
                "codec_openai",
            }
        ),
    ),
    CrateRule(
        "client-protocol-pure",
        frozenset({"client_protocol"}),
        forbidden_crates=TRANSPORT_CRATES | ADAPTER_CRATES | frozenset({"engine"}),
    ),
    CrateRule(
        "codec-pure",
        frozenset({"codec_native", "codec_kserve", "codec_openai"}),
        forbidden_crates=TRANSPORT_CRATES
        | ADAPTER_CRATES
        | frozenset({"engine"}),
    ),
    CrateRule(
        # The engine is transport-neutral. `tonic` is allowed only behind the
        # optional telemetry feature (OTLP metadata), and `zmq` stays until the
        # WorkerTransport port removes the concrete client.
        "engine-no-transport",
        frozenset({"engine"}),
        forbidden_crates=frozenset(
            {"axum", "transport_http", "transport_grpc"}
        )
        | ADAPTER_CRATES,
        forbidden_modules=frozenset({"http", "grpc"}),
    ),
    CrateRule(
        "transport-common-neutral",
        frozenset({"transport_common"}),
        forbidden_crates=frozenset({"axum", "tonic", "transport_http", "transport_grpc"}),
    ),
    CrateRule(
        "transport-http-sealed",
        frozenset({"transport_http"}),
        forbidden_crates=frozenset({"tonic", "transport_grpc"}),
    ),
    CrateRule(
        "transport-grpc-sealed",
        frozenset({"transport_grpc"}),
        forbidden_crates=frozenset({"axum", "transport_http"}),
    ),
    CrateRule(
        "worker-protocol-leaf",
        frozenset({"worker_protocol"}),
        forbidden_crates=frozenset(
            {"worker_sdk", "worker_backend", "worker_runtime", "zmq", "axum", "tonic"}
        ),
    ),
    CrateRule(
        "worker-sdk-leaf",
        frozenset({"worker_sdk"}),
        forbidden_crates=frozenset(
            {"worker_backend", "worker_runtime", "zmq", "axum", "tonic"}
        ),
    ),
    CrateRule(
        "worker-backend-leaf",
        frozenset({"worker_backend"}),
        forbidden_crates=frozenset({"worker_runtime", "zmq", "axum", "tonic"}),
    ),
    CrateRule(
        "worker-runtime-transport-only",
        frozenset({"worker_runtime"}),
        forbidden_crates=frozenset({"axum", "tonic"}),
    ),
    CrateRule(
        "proto-leaf",
        frozenset({"liteserver_proto"}),
        forbidden_crates=frozenset(
            {"engine", "client_protocol", "transport_common", "transport_http", "transport_grpc"}
        ),
    ),
)

USE_RE = re.compile(r"\buse\s+([^;]+);", re.DOTALL)
CRATE_PATH_RE = re.compile(r"\bcrate(?:::[A-Za-z_][A-Za-z0-9_]*)+")
ALIAS_RE = re.compile(r"\s+as\s+[A-Za-z_][A-Za-z0-9_]*\s*$")
CFG_TEST_RE = re.compile(r"#\[cfg\([^\n]*\btest\b[^\n]*\)\]")
TEST_MOD_RE = re.compile(r"\s*mod\s+[A-Za-z_][A-Za-z0-9_]*\s*\{")
RAW_STRING_START_RE = re.compile(r"(?:b?r)(?P<hashes>#*)\"")
CHAR_LITERAL_RE = re.compile(r"'(?:\\.|[^\\'\n])'")
NON_CRATE_ROOTS = frozenset({"self", "super", "std", "core", "alloc"})


@dataclass(frozen=True)
class Edge:
    """One dependency observed in one source module.

    ``kind`` is ``intra`` for ``crate::`` paths, ``workspace`` for another
    workspace crate, and ``external`` for a third-party crate.
    """

    crate: str
    source_module: str
    target_path: str
    kind: str
    locations: tuple[str, ...]


def strip_noise(source: str) -> str:
    """Blank comments and string literals while preserving offsets and lines.

    The parser only needs structural text. Keeping the length unchanged means
    a match offset maps to the correct source line without a second pass.
    """
    out = list(source)
    length = len(source)
    index = 0
    while index < length:
        char = source[index]

        if source.startswith("//", index):
            end = source.find("\n", index)
            end = length if end == -1 else end
            for position in range(index, end):
                out[position] = " "
            index = end
            continue

        if source.startswith("/*", index):
            depth = 1
            position = index + 2
            while position < length and depth > 0:
                if source.startswith("/*", position):
                    depth += 1
                    position += 2
                elif source.startswith("*/", position):
                    depth -= 1
                    position += 2
                else:
                    position += 1
            for offset in range(index, position):
                if source[offset] != "\n":
                    out[offset] = " "
            index = position
            continue

        if char in ("b", "r") or source.startswith("br", index):
            raw = RAW_STRING_START_RE.match(source, index)
            if raw is not None:
                hashes = raw.group("hashes")
                terminator = '"' + hashes
                end = source.find(terminator, raw.end())
                end = length if end == -1 else end + len(terminator)
                for offset in range(index, min(end, length)):
                    if source[offset] != "\n":
                        out[offset] = " "
                index = min(end, length)
                continue

        if char == '"':
            position = index + 1
            while position < length:
                if source[position] == "\\":
                    position += 2
                    continue
                if source[position] == '"':
                    position += 1
                    break
                position += 1
            for offset in range(index, min(position, length)):
                if source[offset] != "\n":
                    out[offset] = " "
            index = min(position, length)
            continue

        if char == "'":
            literal = CHAR_LITERAL_RE.match(source, index)
            if literal is not None:
                for offset in range(index, literal.end()):
                    out[offset] = " "
                index = literal.end()
                continue

        index += 1

    return "".join(out)


def strip_test_modules(source: str) -> str:
    """Blank ``#[cfg(test)] mod ... { ... }`` blocks.

    The input must already be noise-stripped, so braces are structural. Test
    modules are not part of the production layer graph; inline test code in
    ``worker/mod.rs`` or ``inference_queue.rs`` must not count as a violation.
    """
    out = list(source)
    for match in CFG_TEST_RE.finditer(source):
        # `#[cfg(not(test))]` is production code with a misleading substring.
        if re.search(r"\bnot\s*\(\s*test\s*\)", match.group(0)):
            continue
        module = TEST_MOD_RE.match(source, match.end())
        if module is None:
            # `#[cfg(test)] mod tests;` points at a file-level test module
            # (excluded by name), and an attribute on a test-only item is left
            # alone because there is no block to hide.
            continue
        brace = source.index("{", module.start())
        depth = 0
        position = brace
        while position < len(source):
            if source[position] == "{":
                depth += 1
            elif source[position] == "}":
                depth -= 1
                if depth == 0:
                    position += 1
                    break
            position += 1
        for offset in range(match.start(), position):
            if source[offset] != "\n":
                out[offset] = " "
    return "".join(out)


def split_top_level(text: str, separator: str = ",") -> list[str]:
    """Split on ``separator`` outside braces (use trees only nest braces)."""
    parts: list[str] = []
    depth = 0
    start = 0
    for index, char in enumerate(text):
        if char == "{":
            depth += 1
        elif char == "}":
            depth = max(0, depth - 1)
        elif char == separator and depth == 0:
            parts.append(text[start:index])
            start = index + 1
    parts.append(text[start:])
    return parts


def join_path(prefix: str, part: str) -> str:
    part = part.strip().lstrip(":")
    if not prefix:
        return part
    if not part:
        return prefix
    return f"{prefix}::{part}"


def expand_use_tree(tree: str, prefix: str = "") -> list[str]:
    """Expand a Rust use tree into full paths.

    Handles nested braces, ``self``, globs, and ``as`` aliases. The result is
    not resolved against the module tree; it is a syntactic path.
    """
    tree = tree.strip()
    if not tree:
        return []

    paths: list[str] = []
    for raw_part in split_top_level(tree):
        part = raw_part.strip()
        if not part:
            continue
        part = ALIAS_RE.sub("", part).strip()

        if "{" in part:
            base, _, remainder = part.partition("{")
            inner, _, _ = remainder.rpartition("}")
            base = base.strip().rstrip(":")
            paths.extend(expand_use_tree(inner, join_path(prefix, base)))
            continue

        if part == "self":
            if prefix:
                paths.append(prefix)
            continue

        if part == "*":
            if prefix:
                paths.append(prefix)
            continue

        if part.endswith("::*"):
            paths.append(join_path(prefix, part[:-3]))
            continue

        paths.append(join_path(prefix, part))

    return paths


def line_number(text: str, offset: int) -> int:
    return text.count("\n", 0, offset) + 1


def collect_imports(
    source: str, workspace_crates: frozenset[str] = frozenset()
) -> list[tuple[str, str, int]]:
    """Return ``(target_path, kind, line)`` for one Rust source file.

    ``kind`` is ``intra`` for ``crate::`` paths, ``workspace`` for another
    workspace member, and ``external`` for everything else.
    """
    clean = strip_test_modules(strip_noise(source))
    imports: list[tuple[str, str, int]] = []

    for match in USE_RE.finditer(clean):
        line = line_number(clean, match.start())
        for path in expand_use_tree(match.group(1)):
            path = path.lstrip(":")
            if not path:
                continue
            root = path.split("::", 1)[0]
            if root == "crate":
                target = path[len("crate::") :]
                if target:
                    imports.append((target, "intra", line))
            elif root in NON_CRATE_ROOTS:
                continue
            elif root in workspace_crates:
                imports.append((path, "workspace", line))
            else:
                imports.append((path, "external", line))

    # Inline paths such as `crate::http::handlers::foo()` and macro arguments.
    for match in CRATE_PATH_RE.finditer(clean):
        target = match.group(0)[len("crate::") :]
        if target:
            imports.append((target, "intra", line_number(clean, match.start())))

    return imports


def module_path(relative: Path) -> str | None:
    """Map ``src/foo/bar.rs`` to ``foo::bar``; ``mod.rs`` maps to its directory."""
    parts = list(relative.with_suffix("").parts)
    if parts and parts[0] == "src":
        parts = parts[1:]
    if parts and parts[-1] in ("mod", "lib", "main"):
        parts = parts[:-1]
    if not parts:
        return None
    return "::".join(parts)


def is_test_module(module: str) -> bool:
    """File-level test modules are not part of the production layer graph."""
    return module.split("::")[-1] == "tests"


PACKAGE_NAME_RE = re.compile(r'^name\s*=\s*"([^"]+)"', re.MULTILINE)


def workspace_crates(root: Path) -> dict[str, Path]:
    """Return ``{crate_name: crate_root}`` for every member under the crate roots.

    Names are normalized to Rust identifiers (``transport-http`` ->
    ``transport_http``), matching the root of a ``use`` path.
    """
    crates: dict[str, Path] = {}
    for prefix in WORKSPACE_CRATE_PREFIXES:
        crates_dir = root / prefix
        if not crates_dir.is_dir():
            continue
        for manifest in sorted(crates_dir.glob("*/Cargo.toml")):
            try:
                text = manifest.read_text(encoding="utf-8")
            except OSError:
                continue
            package = re.search(
                r"^\[package\](?P<body>.*?)(?=^\[|\Z)", text, re.M | re.S
            )
            match = PACKAGE_NAME_RE.search(package.group("body")) if package else None
            name = match.group(1) if match else manifest.parent.name
            crates[name.replace("-", "_")] = manifest.parent
    return crates


def qualified_module(crate: str, module: str) -> str:
    """Qualify a module name for the graph; core modules stay unprefixed."""
    if not module:
        return crate
    return module if crate == CORE_CRATE else f"{crate}::{module}"


def collect_edges(root: Path, errors: list[str]) -> dict[tuple[str, str, str, str], Edge]:
    """Walk the core ``src/`` and every crate root, indexing distinct edges."""
    core_src = root / "src"
    if not core_src.is_dir():
        errors.append(f"structure: {core_src} is not a directory")
        return {}

    crates = workspace_crates(root)
    workspace_names = frozenset(crates)
    roots = [(CORE_CRATE, core_src)]
    roots.extend(
        (name, crate_root / "src")
        for name, crate_root in sorted(crates.items())
        if (crate_root / "src").is_dir()
    )

    edges: dict[tuple[str, str, str, str], Edge] = {}
    for crate, src in roots:
        for path in sorted(src.rglob("*.rs")):
            relative = path.relative_to(root)
            module = module_path(path.relative_to(src))
            if module is None:
                # `lib.rs`/`main.rs` are the crate root: their imports are
                # composition-root edges and must be checked too.
                if path.name not in ("lib.rs", "main.rs"):
                    continue
                module = ""
            if is_test_module(module):
                continue
            try:
                source = path.read_text(encoding="utf-8")
            except OSError as exc:
                errors.append(f"read: {relative}: {exc}")
                continue
            for target, kind, line in collect_imports(source, workspace_names):
                # Intra-crate self-edges carry no layering signal.
                if kind == "intra" and source_top(module) == target.split("::", 1)[0]:
                    continue
                key = (crate, module, kind, target)
                location = f"{relative.as_posix()}:{line}"
                existing = edges.get(key)
                locations = (location,)
                if existing is not None:
                    locations = tuple(sorted(set(existing.locations) | {location}))
                edges[key] = Edge(crate, module, target, kind, locations)
    return edges


def source_top(module: str) -> str:
    return module.split("::", 1)[0]


def _merge_violation(
    violations: dict[tuple[str, str], tuple[Edge, tuple[str, ...]]],
    key: tuple[str, str],
    edge: Edge,
    names: tuple[str, ...],
) -> None:
    existing = violations.get(key)
    if existing is None:
        violations[key] = (edge, names)
        return
    first, previous = existing
    merged = Edge(
        first.crate,
        first.source_module,
        first.target_path,
        first.kind,
        tuple(sorted(set(first.locations) | set(edge.locations))),
    )
    violations[key] = (merged, tuple(sorted(set(previous) | set(names))))


def evaluate(
    edges: dict[tuple[str, str, str, str], Edge],
) -> dict[tuple[str, str], tuple[Edge, tuple[str, ...]]]:
    """Return violations keyed by ``(source module or crate, target path)``."""
    violations: dict[tuple[str, str], tuple[Edge, tuple[str, ...]]] = {}
    for edge in edges.values():
        top = source_top(edge.source_module)
        target_top = edge.target_path.split("::", 1)[0]
        module_names: list[str] = []
        crate_names: list[str] = []

        for rule in MODULE_RULES:
            if top not in rule.sources:
                continue
            if rule.crates and edge.crate not in rule.crates:
                continue
            if edge.kind == "intra":
                banned_path = any(
                    edge.target_path == prefix
                    or edge.target_path.startswith(f"{prefix}::")
                    for prefix in rule.forbidden_path_prefixes
                )
                if target_top in rule.forbidden_modules or banned_path:
                    module_names.append(rule.name)
            elif target_top in rule.forbidden_crates:
                module_names.append(rule.name)

        for rule in CRATE_RULES:
            if edge.crate not in rule.crates:
                continue
            if edge.kind == "intra":
                if top in rule.forbidden_modules:
                    crate_names.append(rule.name)
            elif target_top in rule.forbidden_crates:
                crate_names.append(rule.name)

        if module_names:
            _merge_violation(
                violations, (top, edge.target_path), edge, tuple(module_names)
            )
        if crate_names:
            # Crate rules are scoped to the crate boundary, so the whole crate
            # is the source even when only one module imports the dependency.
            _merge_violation(
                violations, (edge.crate, target_top), edge, tuple(crate_names)
            )
    return violations


def render_graph(edges: dict[tuple[str, str, str, str], Edge]) -> str:
    """Render the deterministic module and crate graph.

    Core modules keep their bare name; crate modules are ``crate::module``.
    Workspace edges point at the dependency crate, third-party edges are
    excluded.
    """
    pairs = set()
    for edge in edges.values():
        source = qualified_module(edge.crate, source_top(edge.source_module))
        if edge.kind == "intra":
            target = qualified_module(edge.crate, edge.target_path.split("::", 1)[0])
        elif edge.kind == "workspace":
            target = edge.target_path.split("::", 1)[0]
        else:
            continue
        if source != target:
            pairs.add((source, target))
    rendered = sorted(pairs)
    return (
        json.dumps(
            {
                "version": 1,
                "edges": [[source, target] for source, target in rendered],
            },
            indent=2,
            ensure_ascii=True,
        )
        + "\n"
    )


def load_allowlist(
    path: Path, errors: list[str]
) -> dict[tuple[str, str], dict[str, str]]:
    if not path.is_file():
        errors.append(
            f"allowlist: {path} is missing; create it with an empty `edges` list"
        )
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        errors.append(f"allowlist: {path}: {exc}")
        return {}

    if not isinstance(data, dict) or data.get("version") != 1:
        errors.append(f"allowlist: {path}: `version` must be 1")
        return {}
    entries = data.get("edges")
    if not isinstance(entries, list):
        errors.append(f"allowlist: {path}: `edges` must be a list")
        return {}

    parsed: dict[tuple[str, str], dict[str, str]] = {}
    for index, entry in enumerate(entries):
        if not isinstance(entry, dict):
            errors.append(f"allowlist: edges[{index}] must be an object")
            continue
        values: dict[str, str] = {}
        valid = True
        for field in ("from", "to", "reason", "owner", "expires"):
            value = entry.get(field)
            if not isinstance(value, str) or not value.strip():
                errors.append(f"allowlist: edges[{index}] missing non-empty `{field}`")
                valid = False
            else:
                values[field] = value.strip()
        if not valid:
            continue
        if "::" in values["from"]:
            errors.append(
                f"allowlist: edges[{index}] `from` must be a top-level module, "
                f"got {values['from']!r}"
            )
            continue
        key = (values["from"], values["to"])
        if key in parsed:
            errors.append(
                f"allowlist: edges[{index}] duplicates {values['from']} -> {values['to']}"
            )
            continue
        parsed[key] = values
    return parsed


def check(
    root: Path, allowlist_path: Path
) -> tuple[list[str], dict[tuple[str, str], Edge], int, int]:
    errors: list[str] = []
    edges = collect_edges(root, errors)
    allowlist = load_allowlist(allowlist_path, errors)
    violations = evaluate(edges)

    for key, (edge, rules) in sorted(violations.items()):
        if key in allowlist:
            continue
        locations = ", ".join(edge.locations[:3])
        if len(edge.locations) > 3:
            locations += f", +{len(edge.locations) - 3} more"
        rules_text = ", ".join(rules)
        errors.append(
            f"layer: {key[0]} -> {key[1]} ({rules_text}) at {locations}; "
            f"add a path-precise entry to {allowlist_path} only if this is a "
            "documented exception"
        )

    for key, entry in sorted(allowlist.items()):
        if key not in violations:
            errors.append(
                f"allowlist: stale entry {key[0]} -> {key[1]} "
                f"(owner {entry['owner']}, expires {entry['expires']}); "
                "the violation no longer exists — remove the entry"
            )

    return errors, edges, len(violations), len(allowlist)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        default=Path("."),
        help="repository root (default: current directory)",
    )
    parser.add_argument(
        "--graph",
        type=Path,
        default=None,
        help=f"module graph path (default: <root>/{DEFAULT_GRAPH})",
    )
    parser.add_argument(
        "--allowlist",
        type=Path,
        default=None,
        help=f"allowlist path (default: <root>/{DEFAULT_ALLOWLIST})",
    )
    parser.add_argument(
        "--update-graph",
        action="store_true",
        help="rewrite the checked-in module graph and exit",
    )
    args = parser.parse_args(argv)

    root = args.root.resolve()
    graph_path = args.graph or (root / DEFAULT_GRAPH)
    allowlist_path = args.allowlist or (root / DEFAULT_ALLOWLIST)

    if args.update_graph:
        errors: list[str] = []
        edges = collect_edges(root, errors)
        if errors:
            for error in errors:
                print(f"check-architecture: {error}", file=sys.stderr)
            return 1
        rendered = render_graph(edges)
        graph_path.parent.mkdir(parents=True, exist_ok=True)
        graph_path.write_text(rendered, encoding="utf-8")
        print(f"check-architecture: wrote {graph_path}")
        return 0

    errors, edges, violation_count, allowlist_count = check(root, allowlist_path)

    expected_graph = render_graph(edges)
    if not graph_path.is_file():
        errors.append(
            f"graph: {graph_path} is missing; run "
            "`python tools/check_architecture.py --update-graph`"
        )
    elif graph_path.read_text(encoding="utf-8") != expected_graph:
        errors.append(
            f"graph: {graph_path} is stale; run "
            "`python tools/check_architecture.py --update-graph`"
        )

    if errors:
        print("check-architecture: violations found:", file=sys.stderr)
        for error in errors:
            print(f"  {error}", file=sys.stderr)
        return 1

    module_count = len(
        {
            qualified_module(edge.crate, source_top(edge.source_module))
            for edge in edges.values()
        }
    )
    print(
        f"check-architecture: {module_count} top-level module(s), "
        f"{len(edges)} edge(s), {violation_count} baseline exception(s) "
        f"({allowlist_count} allowlisted); graph fresh."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
