#!/usr/bin/env python3
"""Static gate for e2e test port allocation.

Rust integration tests boot real servers, so every test binary must draw
ports from its own slice of the port space. Each ``tests/*.rs`` file either
allocates ports dynamically from a bounded monotonic counter or hard-codes
fixed ports; both styles must stay disjoint across files.

Dynamic allocators look like::

    static NEXT: AtomicU16 = AtomicU16::new(19000);
    let p = NEXT.fetch_add(1, Ordering::Relaxed);
    assert!(p < 20000, "integration port range 19000-19999 exhausted");

The ``AtomicU16::new(start)`` plus the following ``assert!(p < end, ...)``
bound yield the inclusive range ``start..end-1``. An allocator without a
nearby bound is rejected so future edits cannot silently become unbounded.

Fixed ports are collected from focused patterns (a full Rust parser is
deliberately out of scope): ``const ..._PORT... = N``, ``let ...port... =
N u16`` (or ``: u16`` annotated), YAML ``http_port``/``grpc_port``/
``metrics_port`` keys with numeric values, numeric loopback URLs, and
explicit numeric ``--port``/``--grpc-port``/``--metrics-port`` CLI args.
Port 0 (ephemeral), values above 65535, comments, and non-port numeric
payloads are ignored. Repeating a fixed port inside one serial test file
is allowed; the same port owned by two different files, or a fixed port
inside any dynamic range (including its own file's), is an error.

Implicit default ports are also claims: gRPC and the dedicated metrics
listener are both enabled by default, so a ``server:`` YAML chunk that
sets ``http_port`` binds default port 8001 unless the chunk disables gRPC
with ``grpc:\\n  enabled: false`` or overrides ``grpc_port`` (literal or
``{placeholder}``), and default port 8002 unless it disables metrics with
``metrics:\\n  enabled: false`` or overrides ``server.metrics_port``. An
implicit claim is recorded per unconfigured listener at that site. Files
that pass ``--no-grpc``/``--no-metrics`` on the server command line are
exempt for the corresponding listener. The main-port ``/metrics``
endpoint is irrelevant; only the dedicated listener binds a port. Each
YAML chunk is bounded at the next ``server:`` occurrence so one configured
chunk cannot shield a later implicit one in the same file.

Usage:
    python tools/check_e2e_ports.py
    python tools/check_e2e_ports.py --root /path/to/repo
"""

from __future__ import annotations

import argparse
import re
import sys
from dataclasses import dataclass
from itertools import combinations
from pathlib import Path

DEFAULT_ROOT = Path(__file__).resolve().parents[1]
MAX_PORT = 65535

# How far past `AtomicU16::new(start)` the matching `assert!(p < end, ...)`
# may sit. The bound must stay adjacent to the counter it protects.
BOUND_WINDOW = 800

ALLOCATOR_RE = re.compile(r"AtomicU16::new\(\s*(\d+)\s*\)")
BOUND_RE = re.compile(r"assert!\(\s*[A-Za-z_][A-Za-z0-9_]*\s*<\s*(\d+)")

CONST_PORT_RE = re.compile(
    r"\bconst\s+[A-Z0-9_]*PORT[A-Z0-9_]*\s*(?::\s*u16)?\s*=\s*(\d+)\s*;"
)
LET_PORT_SUFFIX_RE = re.compile(
    r"\blet\s+(?:mut\s+)?[A-Za-z0-9_]*port[A-Za-z0-9_]*"
    r"\s*=\s*(\d+)u16\s*;"
)
LET_PORT_ANNOTATED_RE = re.compile(
    r"\blet\s+(?:mut\s+)?[A-Za-z0-9_]*port[A-Za-z0-9_]*"
    r"\s*:\s*u16\s*=\s*(\d+)\s*;"
)
YAML_PORT_RE = re.compile(r"\b(?:http_port|grpc_port|metrics_port)\s*:\s*(\d+)")
LOOPBACK_PORT_RE = re.compile(
    r"\b(?:127\.0\.0\.1|localhost|\[::1\]):(\d{1,5})\b"
)
CLI_PORT_PAIR_RE = re.compile(
    r'"(?:--(?:grpc-|metrics-|http-)?port)"\s*,\s*"(\d+)"'
)
CLI_PORT_INLINE_RE = re.compile(
    r'"(?:--(?:grpc-|metrics-|http-)?port)[= ](\d+)"'
)
CLI_PORT_ARG_CALL_RE = re.compile(
    r'"(?:--(?:grpc-|metrics-|http-)?port)"\s*\)\s*\.arg\(\s*"(\d+)"'
)

FIXED_PORT_RES = (
    ("const", CONST_PORT_RE),
    ("let", LET_PORT_SUFFIX_RE),
    ("let", LET_PORT_ANNOTATED_RE),
    ("yaml", YAML_PORT_RE),
    ("url", LOOPBACK_PORT_RE),
    ("cli", CLI_PORT_PAIR_RE),
    ("cli", CLI_PORT_INLINE_RE),
    ("cli", CLI_PORT_ARG_CALL_RE),
)

# A server that omits listener configuration binds these defaults.
DEFAULT_GRPC_PORT = 8001
DEFAULT_METRICS_PORT = 8002
NO_GRPC_FLAG = "--no-grpc"
NO_METRICS_FLAG = "--no-metrics"

# YAML lives inside Rust string literals, so newlines appear either as the
# two-character escape `\n` (one-line format strings) or as a real newline
# (raw/multi-line strings); every chunk pattern accepts both. A plain `\b`
# cannot see a key that directly follows an escape (the `n` is a word
# character), so LINE_START also accepts a position right after `\n`.
LINE_START = r"(?:\b|(?<=\\n))"
SERVER_CHUNK_RE = re.compile(LINE_START + r"server:(?:\\n|\n)")
HTTP_PORT_KEY_RE = re.compile(LINE_START + r"http_port\s*:")
GRPC_DISABLED_RE = re.compile(
    LINE_START + r"grpc:(?:\\n|\n)\s*enabled:\s*false"
)
GRPC_PORT_KEY_RE = re.compile(LINE_START + r"grpc_port\s*:")
# These audit harnesses pair a `{grpc_port_line}` with either a complete
# `{grpc_block}` or an `{grpc_enabled}` value. Both forms expand to a real
# `grpc_port: N` line and matching enabled=true, or no port and enabled=false,
# so they are explicit ownership rather than an implicit default claim. The
# exemptions are exact: a generic `{extra}` fragment proves nothing.
GRPC_OWNERSHIP_PLACEHOLDER_SETS = (
    ("{grpc_port_line}", "{grpc_block}"),
    ("{grpc_port_line}", "{grpc_enabled}"),
)
METRICS_DISABLED_RE = re.compile(
    LINE_START + r"metrics:(?:\\n|\n)\s*enabled:\s*false"
)
METRICS_PORT_KEY_RE = re.compile(LINE_START + r"metrics_port\s*:")

RAW_STRING_RE = re.compile(r'(?:b?r)(?P<hashes>#*)"')
CHAR_LITERAL_RE = re.compile(r"'(?:\\.|[^\\'\n])'")


@dataclass(frozen=True)
class DynamicRange:
    path: str
    line: int
    start: int
    end: int  # exclusive

    def describe(self) -> str:
        return f"{self.path}:{self.line} ({self.start}-{self.end - 1})"


@dataclass(frozen=True)
class FixedPort:
    path: str
    line: int
    port: int
    kind: str

    def describe(self) -> str:
        return f"{self.path}:{self.line} ({self.kind})"


def strip_comments(source: str) -> str:
    """Blank comments while preserving strings and newlines.

    String contents must survive because most fixed ports live inside
    string literals (YAML blobs, URLs, CLI args), and URLs contain ``//``
    which a naive comment stripper would mistake for a comment.
    """
    out = list(source)
    length = len(source)
    index = 0
    while index < length:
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

        char = source[index]
        if char in ("b", "r") or source.startswith("br", index):
            raw = RAW_STRING_RE.match(source, index)
            if raw is not None:
                terminator = '"' + raw.group("hashes")
                end = source.find(terminator, raw.end())
                end = length if end == -1 else end + len(terminator)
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
            index = min(position, length)
            continue

        if char == "'":
            literal = CHAR_LITERAL_RE.match(source, index)
            if literal is not None:
                index = literal.end()
                continue

        index += 1

    return "".join(out)


def line_of(text: str, offset: int) -> int:
    return text.count("\n", 0, offset) + 1


def parse_dynamic_ranges(
    relative: str, text: str
) -> tuple[list[DynamicRange], list[str]]:
    """Extract bounded port ranges from monotonic atomic allocators."""
    ranges: list[DynamicRange] = []
    errors: list[str] = []
    matches = list(ALLOCATOR_RE.finditer(text))
    for position, match in enumerate(matches):
        start = int(match.group(1))
        line = line_of(text, match.start())
        window_end = match.end() + BOUND_WINDOW
        if position + 1 < len(matches):
            # Do not let one allocator borrow the next allocator's bound.
            window_end = min(window_end, matches[position + 1].start())
        bound = BOUND_RE.search(text, match.end(), window_end)
        if bound is None:
            errors.append(
                f"{relative}:{line}: AtomicU16::new({start}) has no nearby "
                'assert!(p < end, ...) bound; add one so the allocator '
                "cannot run past its range"
            )
            continue
        end = int(bound.group(1))
        if end <= start:
            errors.append(
                f"{relative}:{line}: allocator bound {end} is not above its "
                f"start {start}; the range is empty"
            )
            continue
        if start < 1 or end - 1 > MAX_PORT:
            errors.append(
                f"{relative}:{line}: allocator range {start}-{end - 1} "
                f"escapes the valid port space 1-{MAX_PORT}"
            )
            continue
        ranges.append(DynamicRange(relative, line, start, end))
    return ranges, errors


def parse_fixed_ports(relative: str, text: str) -> list[FixedPort]:
    """Collect fixed port literals from the focused patterns above."""
    ports: list[FixedPort] = []
    for kind, pattern in FIXED_PORT_RES:
        for match in pattern.finditer(text):
            port = int(match.group(1))
            # Port 0 asks the kernel for an ephemeral port and values above
            # 65535 are not ports at all; neither can collide.
            if port < 1 or port > MAX_PORT:
                continue
            ports.append(
                FixedPort(relative, line_of(text, match.start()), port, kind)
            )
    return ports


def find_implicit_default_ports(relative: str, text: str) -> list[FixedPort]:
    """Record default-port claims for unconfigured server YAML listeners.

    Each ``server:`` chunk that carries ``http_port`` is a server config.
    gRPC and the dedicated metrics listener are enabled by default, so a
    chunk without a ``grpc:`` disable/``grpc_port`` override binds 8001,
    and one without a ``metrics:`` disable/``metrics_port`` override binds
    8002. Both collide across files exactly like hard-coded literals. The
    two listeners are judged independently, and a ``--no-grpc`` or
    ``--no-metrics`` command-line flag exempts its listener file-wide.
    """
    no_grpc = NO_GRPC_FLAG in text
    no_metrics = NO_METRICS_FLAG in text
    starts = list(SERVER_CHUNK_RE.finditer(text))
    claims: list[FixedPort] = []
    for index, match in enumerate(starts):
        end = starts[index + 1].start() if index + 1 < len(starts) else len(text)
        chunk = text[match.start() : end]
        if not HTTP_PORT_KEY_RE.search(chunk):
            continue  # not a server config (log line, partial fragment)
        line = line_of(text, match.start())
        grpc_configured = (
            GRPC_DISABLED_RE.search(chunk)
            or GRPC_PORT_KEY_RE.search(chunk)
            or any(
                all(placeholder in chunk for placeholder in placeholders)
                for placeholders in GRPC_OWNERSHIP_PLACEHOLDER_SETS
            )
        )
        if not no_grpc and not grpc_configured:
            claims.append(
                FixedPort(relative, line, DEFAULT_GRPC_PORT, "implicit-grpc-default")
            )
        metrics_configured = METRICS_DISABLED_RE.search(
            chunk
        ) or METRICS_PORT_KEY_RE.search(chunk)
        if not no_metrics and not metrics_configured:
            claims.append(
                FixedPort(
                    relative, line, DEFAULT_METRICS_PORT, "implicit-metrics-default"
                )
            )
    return claims


def check_dynamic_overlaps(ranges: list[DynamicRange]) -> list[str]:
    errors: list[str] = []
    for left, right in combinations(sorted(ranges, key=lambda r: r.start), 2):
        if left.start < right.end and right.start < left.end:
            errors.append(
                f"dynamic port ranges overlap: {left.describe()} vs "
                f"{right.describe()}; shrink one allocator so the ranges "
                "stay disjoint"
            )
    return errors


def check_fixed_ownership(fixed: list[FixedPort]) -> list[str]:
    errors: list[str] = []
    owners: dict[int, dict[str, int]] = {}
    for port in fixed:
        owners.setdefault(port.port, {}).setdefault(port.path, port.line)
    for port, files in sorted(owners.items()):
        if len(files) > 1:
            sites = ", ".join(
                f"{path}:{line}" for path, line in sorted(files.items())
            )
            errors.append(
                f"fixed port {port} is owned by multiple test files: "
                f"{sites}; assign each file its own port"
            )
    return errors


def check_fixed_against_dynamic(
    fixed: list[FixedPort], ranges: list[DynamicRange]
) -> list[str]:
    errors: list[str] = []
    reported: set[tuple[str, int, str]] = set()
    for port in fixed:
        for dynamic in ranges:
            if dynamic.start <= port.port < dynamic.end:
                key = (port.path, port.port, dynamic.path)
                if key in reported:
                    continue
                reported.add(key)
                errors.append(
                    f"fixed port {port.port} at {port.describe()} falls "
                    f"inside the dynamic range of {dynamic.describe()}; "
                    "move the fixed port outside every allocator range"
                )
    return errors


def validate(root: Path) -> list[str]:
    """Validate port allocation for every root-level ``tests/*.rs`` file."""
    tests_dir = root / "tests"
    if not tests_dir.is_dir():
        return [f"{tests_dir}: tests directory not found"]
    errors: list[str] = []
    ranges: list[DynamicRange] = []
    fixed: list[FixedPort] = []
    for path in sorted(tests_dir.glob("*.rs")):
        relative = path.relative_to(root).as_posix()
        text = strip_comments(path.read_text(encoding="utf-8"))
        file_ranges, file_errors = parse_dynamic_ranges(relative, text)
        ranges.extend(file_ranges)
        errors.extend(file_errors)
        fixed.extend(parse_fixed_ports(relative, text))
        fixed.extend(find_implicit_default_ports(relative, text))
    errors.extend(check_dynamic_overlaps(ranges))
    errors.extend(check_fixed_ownership(fixed))
    errors.extend(check_fixed_against_dynamic(fixed, ranges))
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        default=DEFAULT_ROOT,
        help="repository root (default: repository root)",
    )
    args = parser.parse_args(argv)
    root = args.root.resolve()

    errors = validate(root)
    if errors:
        print("check-e2e-ports: violations found:", file=sys.stderr)
        for error in errors:
            print(f"  {error}", file=sys.stderr)
        return 1
    print("check-e2e-ports: e2e test port allocation is disjoint.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
