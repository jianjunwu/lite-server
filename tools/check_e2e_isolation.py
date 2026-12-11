#!/usr/bin/env python3
"""Static gate for Rust e2e test isolation.

Real-server e2e targets in top-level ``tests/*.rs`` run concurrently under
default libtest threads, nextest's process-per-test scheduler, and repeated
invocations of the same compiled binary. Isolation therefore cannot rely on
process-local port counters, fixed listener ports, unkeyed ``#[serial]``
locks, or process cleanup by port/name. This gate rejects:

* static ``AtomicU16`` port-range allocators / ``next_test_port`` counters
  and fixed nonzero ``*_PORT`` constants;
* nonzero literal ``http_port``/``grpc_port``/``metrics_port`` values in
  server YAML strings (structural template rewrites to port 0, template
  assertions, and format placeholders fed by a continuously held listener
  remain allowed);
* ``kill_stale_on_port``, ``lsof`` port lookups, and generic ``pkill`` /
  ``killall`` cleanup (PID-scoped ``lsof -p <pid>`` inspection remains
  allowed);
* unkeyed ``#[serial]`` / ``#[serial_test::serial]`` attributes (named
  groups remain allowed for genuine process-global state);
* PID-only temporary paths (``process::id()`` combined with a UUID/random
  suffix and PID-scoped signal tests remain allowed).

Usage:
    python tools/check_e2e_isolation.py
    python tools/check_e2e_isolation.py --root /path/to/repo
"""

from __future__ import annotations

import argparse
import re
import sys
from dataclasses import dataclass
from pathlib import Path

DEFAULT_ROOT = Path(__file__).resolve().parents[1]
MAX_PORT = 65535

RAW_STRING_RE = re.compile(r'(?:b?r)(?P<hashes>#*)"')
CHAR_LITERAL_RE = re.compile(r"'(?:\\.|[^\\'\n])'")

ATOMIC_ALLOCATOR_RE = re.compile(
    r"\bstatic\s+(?P<name>[A-Za-z_][A-Za-z0-9_]*)\s*:\s*"
    r"(?P<atomic>AtomicU16|AtomicU32|AtomicU64|AtomicUsize)\b"
    r"\s*=\s*(?P=atomic)::new\(\s*(?P<start>\d+)\s*\)"
)
PORT_FN_RE = re.compile(r"\b(?:fn\s+next_test_port\b|next_test_port\s*\()")
FIXED_PORT_CONST_RE = re.compile(
    r"\bconst\s+[A-Z0-9_]*PORT[A-Z0-9_]*\s*(?::\s*u16)?\s*=\s*(\d+)\s*;"
)
YAML_PORT_LINE_RE = re.compile(
    r"(?m)^[ \t]*(?P<key>http_port|grpc_port|metrics_port)[ \t]*:[ \t]*"
    r"(?P<port>[0-9]+)(?:[ \t]*(?:#.*)?)?$"
)
UNKEYED_SERIAL_RE = re.compile(
    r"#\s*\[\s*(?:serial_test::)?serial\s*(?:\(\s*\))?\s*\]"
)
PORT_KILL_FN_RE = re.compile(r"\bkill_stale_on_port\b")
NAME_KILL_RE = re.compile(
    r"""(?:Command::new\(\s*"(?:pkill|killall)"\s*\))"""
    r"""|(?<![\w./-])(?:pkill|killall)(?:\s+-|\s*\()"""
)
PID_CALL_RE = re.compile(
    r"\b(?:std::process::id|process::id|(?:libc::)?getpid)\s*\(\s*\)"
)
TEMP_PATH_RE = re.compile(
    r"""(?:\btemp_dir\s*\(\s*\)|["']/tmp/|["']/var/tmp/"""
    r"""|\bPathBuf::from\s*\(|\bPath::new\s*\(|\.join\s*\()"""
)
UNIQUE_SUFFIX_RE = re.compile(
    r"(?:\buuid\b|\bUuid\b|\brand\b|\brandom\b|\bTestDir\b|"
    r"\btempfile\b|\bTempDir\b|\bSystemTime\b|\bUNIX_EPOCH\b)"
)
TEMPLATE_QUERY_METHODS = (".contains(", ".starts_with(", ".ends_with(")
ASSERT_MACROS = ("assert!(", "assert_eq!(", "assert_ne!(")
LSOF_PORT_SELECTOR_RE = re.compile(
    r"(?:\s|^|\"')-t(?:i)?(?=\s|\"')|"
    r"(?:\s|^|\"')-i[^\s\"']*:(?:\d+|\{[^}]*\}|\{\})(?=\s|\"')|"
    r"-i\"?\s*,\s*\"?:"
)


@dataclass(frozen=True)
class StringLiteral:
    start: int
    end: int
    content_start: int
    content_end: int
    raw: bool
    line: int


@dataclass(frozen=True)
class ScanResult:
    stripped: str
    code: str
    literals: tuple[StringLiteral, ...]


def decode_literal(source: str, literal: StringLiteral) -> str:
    """Return the logical text of a Rust string literal."""
    text = source[literal.content_start : literal.content_end]
    if literal.raw:
        return text
    out: list[str] = []
    index = 0
    escapes = {
        "n": "\n",
        "r": "\r",
        "t": "\t",
        "0": "\0",
        "\\": "\\",
        '"': '"',
        "'": "'",
    }
    while index < len(text):
        char = text[index]
        if char != "\\" or index + 1 >= len(text):
            out.append(char)
            index += 1
            continue
        nxt = text[index + 1]
        if nxt in escapes:
            out.append(escapes[nxt])
            index += 2
        elif nxt == "\n":
            # Rust string continuation skips the newline and leading indent.
            index += 2
            while index < len(text) and text[index] in " \t\r\n":
                index += 1
        elif nxt == "x" and index + 3 < len(text):
            try:
                out.append(chr(int(text[index + 2 : index + 4], 16)))
                index += 4
            except ValueError:
                out.append(text[index : index + 2])
                index += 2
        elif nxt == "u" and index + 2 < len(text) and text[index + 2] == "{":
            close = text.find("}", index + 3)
            if close != -1:
                try:
                    out.append(chr(int(text[index + 3 : close], 16)))
                    index = close + 1
                except ValueError:
                    out.append(nxt)
                    index += 2
            else:
                out.append(nxt)
                index += 2
        else:
            out.append(nxt)
            index += 2
    return "".join(out)


def scan_source(source: str) -> ScanResult:
    """Blank comments (and string interiors for ``code``) and index strings.

    YAML blobs and URLs live inside string literals, so ``stripped`` keeps
    string contents intact while blanking ``//`` and nested ``/* */``
    comments. ``code`` additionally blanks string interiors so delimiter
    matching (parentheses, statements) cannot be confused by punctuation
    inside a string.
    """
    stripped = list(source)
    code = list(source)
    literals: list[StringLiteral] = []
    length = len(source)
    index = 0

    def blank(start: int, end: int, target: list[str]) -> None:
        for offset in range(start, min(end, length)):
            if source[offset] != "\n":
                target[offset] = " "

    while index < length:
        if source.startswith("//", index):
            end = source.find("\n", index)
            end = length if end == -1 else end
            blank(index, end, stripped)
            blank(index, end, code)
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
            blank(index, position, stripped)
            blank(index, position, code)
            index = min(position, length)
            continue

        if source[index] in ("b", "r"):
            raw = RAW_STRING_RE.match(source, index)
            if raw is not None:
                terminator = '"' + raw.group("hashes")
                close = source.find(terminator, raw.end())
                end = length if close == -1 else close + len(terminator)
                content_end = length if close == -1 else close
                literals.append(
                    StringLiteral(
                        start=index,
                        end=end,
                        content_start=raw.end(),
                        content_end=content_end,
                        raw=True,
                        line=line_of(source, index),
                    )
                )
                blank(raw.end(), content_end, code)
                index = end
                continue

        char = source[index]
        if char == "b" and index + 1 < length and source[index + 1] == '"':
            quote_start = index + 1
        elif char == '"':
            quote_start = index
        else:
            quote_start = -1

        if quote_start != -1:
            position = quote_start + 1
            while position < length:
                if source[position] == "\\":
                    position += 2
                    continue
                if source[position] == '"':
                    position += 1
                    break
                position += 1
            end = min(position, length)
            content_end = (
                end - 1
                if end > quote_start + 1 and source[end - 1] == '"'
                else end
            )
            literals.append(
                StringLiteral(
                    start=index,
                    end=end,
                    content_start=quote_start + 1,
                    content_end=content_end,
                    raw=False,
                    line=line_of(source, index),
                )
            )
            blank(quote_start + 1, content_end, code)
            index = end
            continue

        if char == "'":
            literal = CHAR_LITERAL_RE.match(source, index)
            if literal is not None:
                blank(index, literal.end(), code)
                index = literal.end()
                continue

        index += 1

    return ScanResult("".join(stripped), "".join(code), tuple(literals))


def strip_comments(source: str) -> str:
    """Blank comments while preserving strings and newlines."""
    return scan_source(source).stripped


def line_of(text: str, offset: int) -> int:
    return text.count("\n", 0, offset) + 1


def skip_string(
    code: str, literals: tuple[StringLiteral, ...], index: int
) -> int | None:
    """If ``code[index]`` opens a string literal, return the offset past it."""
    # Literals are few per file; a short linear scan from the end is cheap.
    for literal in reversed(literals):
        if literal.start == index:
            return literal.end
        if literal.start < index:
            break
    return None


def matching_delimiter(
    code: str,
    open_pos: int,
    open_char: str,
    close_char: str,
    literals: tuple[StringLiteral, ...],
) -> int | None:
    """Find the offset just past the delimiter matching ``code[open_pos]``."""
    depth = 0
    index = open_pos
    while index < len(code):
        after = skip_string(code, literals, index)
        if after is not None:
            index = after
            continue
        char = code[index]
        if char == open_char:
            depth += 1
        elif char == close_char:
            depth -= 1
            if depth == 0:
                return index + 1
        index += 1
    return None


def enclosing_statement(scan: ScanResult, pos: int) -> tuple[int, int]:
    """Return the ``[start, end)`` statement or expression enclosing ``pos``."""
    code, literals = scan.code, scan.literals
    depth = 0
    start = 0
    index = 0
    while index < pos:
        after = skip_string(code, literals, index)
        if after is not None:
            index = after
            continue
        char = code[index]
        if char in "([{":
            if depth == 0 and char == "{":
                start = index + 1
            depth += 1
        elif char in ")]}":
            depth = max(0, depth - 1)
            if depth == 0:
                start = index + 1
        elif char == ";" and depth == 0:
            start = index + 1
        index += 1

    depth = 0
    index = pos
    while index < len(code):
        after = skip_string(code, literals, index)
        if after is not None:
            index = after
            continue
        char = code[index]
        if char in "([{":
            depth += 1
        elif char in ")]}":
            if depth == 0:
                return start, index
            depth -= 1
            if depth == 0 and char == "}":
                return start, index + 1
        elif char == ";" and depth == 0:
            return start, index + 1
        index += 1
    return start, len(code)


def is_port_zero_replacement(decoded: str, key: str) -> bool:
    """True when a template replacement moves ``key`` to port 0 or disables it."""
    for match in re.finditer(rf"\b{re.escape(key)}\s*:\s*(\d+)\b", decoded):
        return int(match.group(1)) == 0
    return "enabled: false" in decoded or "enabled: false\\n" in decoded


def enclosing_replace_args(
    scan: ScanResult, literal: StringLiteral
) -> list[StringLiteral] | None:
    """If ``literal`` is a top-level argument of ``.replace(old, new)``,
    return that call's top-level string arguments."""
    code, literals = scan.code, scan.literals
    for index in range(literal.start - 1, -1, -1):
        if code[index] != "(":
            continue
        close = matching_delimiter(code, index, "(", ")", literals)
        if close is None or literal.end > close:
            continue
        prefix = code[:index].rstrip()
        if not prefix.endswith(".replace"):
            continue
        args = [
            item
            for item in literals
            if index < item.start and item.end <= close - 1
        ]
        if literal in args:
            return args
    return None


def is_template_literal(scan: ScanResult, literal: StringLiteral, key: str) -> bool:
    """Allow structural template rewrites to port 0 and template assertions."""
    code, literals = scan.code, scan.literals
    prefix = code[: literal.start].rstrip()

    for method in TEMPLATE_QUERY_METHODS:
        if prefix.endswith(method):
            return True

    replace_args = enclosing_replace_args(scan, literal)
    if replace_args is not None:
        # Only the OLD/search literal of a fixed->0 rewrite is exempt; a
        # nonzero literal in the NEW position introduces a fixed port.
        if len(replace_args) >= 2 and replace_args[0] == literal:
            return is_port_zero_replacement(
                decode_literal(scan.stripped, replace_args[1]), key
            )
        return False

    # String comparisons inside assert!(...) / assert_eq!(...) / assert_ne!(...)
    # describe the template contract rather than starting a listener.
    for macro in ASSERT_MACROS:
        search_from = 0
        while True:
            macro_pos = code.find(macro, search_from, literal.start)
            if macro_pos == -1:
                break
            stmt_start, _ = enclosing_statement(scan, macro_pos)
            if stmt_start <= macro_pos:
                close = matching_delimiter(
                    code, macro_pos + len(macro) - 1, "(", ")", literals
                )
                if close is not None and literal.end <= close:
                    return True
            search_from = macro_pos + len(macro)
    return False


def check_port_allocators(relative: str, scan: ScanResult) -> list[str]:
    errors: list[str] = []
    reported: set[int] = set()
    for match in ATOMIC_ALLOCATOR_RE.finditer(scan.code):
        name = match.group("name")
        atomic = match.group("atomic")
        start = int(match.group("start"))
        is_port_counter = "PORT" in name.upper() or 1024 <= start <= MAX_PORT
        if not is_port_counter:
            continue
        reported.add(match.start())
        errors.append(
            f"{relative}:{line_of(scan.stripped, match.start())}: static "
            f"{atomic} port allocator {name} is process-local and collides "
            "across concurrent binaries; bind port 0 and read LITESERVER_BOUND_FILE"
        )
    for match in PORT_FN_RE.finditer(scan.code):
        if any(match.start() <= pos < match.end() for pos in reported):
            continue
        errors.append(
            f"{relative}:{line_of(scan.stripped, match.start())}: "
            "next_test_port counters are process-local and unsafe under "
            "concurrent test binaries; bind port 0 instead"
        )
    for match in FIXED_PORT_CONST_RE.finditer(scan.code):
        port = int(match.group(1))
        if 1 <= port <= MAX_PORT:
            errors.append(
                f"{relative}:{line_of(scan.stripped, match.start())}: fixed "
                f"port constant {port} collides across test processes; bind "
                "port 0 (or hold a TcpListener on port 0 for conflict tests)"
            )
    return errors


def check_yaml_ports(relative: str, scan: ScanResult) -> list[str]:
    errors: list[str] = []
    for literal in scan.literals:
        decoded = decode_literal(scan.stripped, literal)
        for match in YAML_PORT_LINE_RE.finditer(decoded):
            port = int(match.group("port"))
            if port == 0 or port > MAX_PORT:
                continue
            key = match.group("key")
            if is_template_literal(scan, literal, key):
                continue
            line = literal.line
            if "\n" in scan.stripped[literal.content_start : literal.content_end]:
                line += decoded.count("\n", 0, match.start())
            errors.append(
                f"{relative}:{line}: nonzero literal {key}: {port} in server "
                "YAML binds a fixed port; use port 0 + LITESERVER_BOUND_FILE "
                "or a continuously held port-0 TcpListener for conflict tests"
            )
    return errors


def check_process_cleanup(relative: str, scan: ScanResult) -> list[str]:
    errors: list[str] = []
    for match in PORT_KILL_FN_RE.finditer(scan.stripped):
        errors.append(
            f"{relative}:{line_of(scan.stripped, match.start())}: "
            "kill_stale_on_port kills by port rather than ownership; drop "
            "the server's TestServer guard for repo-scoped cleanup"
        )
    for match in NAME_KILL_RE.finditer(scan.stripped):
        errors.append(
            f"{relative}:{line_of(scan.stripped, match.start())}: generic "
            "pkill/killall cleanup can kill sibling test processes; clean up "
            "by spawned PID or unique model repository"
        )
    for literal in scan.literals:
        text = decode_literal(scan.stripped, literal)
        if "lsof" in text and LSOF_PORT_SELECTOR_RE.search(text):
            errors.append(
                f"{relative}:{literal.line}: lsof port lookup kills by port "
                "rather than ownership; use repo-scoped process cleanup"
            )
    # Also catch Command::new("lsof") chains whose port selector is split
    # across args, e.g. args(["-ti", &format!("tcp:{port}")]). PID-scoped
    # inspection (`lsof -p <pid> -iTCP -sTCP:ESTABLISHED`) has no port target.
    for match in re.finditer(r'Command::new\(\s*"lsof"\s*\)', scan.stripped):
        end = scan.code.find(";", match.end())
        if end == -1:
            end = len(scan.code)
        chain = scan.stripped[match.start() : end]
        if "-p" not in chain or LSOF_PORT_SELECTOR_RE.search(chain):
            errors.append(
                f"{relative}:{line_of(scan.stripped, match.start())}: lsof "
                "port lookup kills by port rather than ownership; only "
                "PID-scoped `lsof -p <pid>` inspection is allowed"
            )
    return errors


def check_serial_attributes(relative: str, scan: ScanResult) -> list[str]:
    errors: list[str] = []
    for match in UNKEYED_SERIAL_RE.finditer(scan.stripped):
        errors.append(
            f"{relative}:{line_of(scan.stripped, match.start())}: unkeyed "
            "#[serial] serializes the whole file without cross-process "
            "exclusion; isolate the resource or name a lock group"
        )
    return errors


def check_pid_temp_paths(relative: str, scan: ScanResult) -> list[str]:
    errors: list[str] = []
    reported: set[tuple[int, int]] = set()
    pid_vars = {
        match.group("var")
        for match in re.finditer(
            r"\blet\s+(?:mut\s+)?(?P<var>[A-Za-z_][A-Za-z0-9_]*)"
            r"\s*(?::\s*u32)?\s*=\s*"
            r"(?:std::process::id|process::id|(?:libc::)?getpid)\s*\(\s*\)\s*;",
            scan.code,
        )
    }
    for match in PID_CALL_RE.finditer(scan.code):
        start, end = enclosing_statement(scan, match.start())
        if (start, end) in reported:
            continue
        stmt = scan.stripped[start:end]
        if TEMP_PATH_RE.search(stmt) and not UNIQUE_SUFFIX_RE.search(stmt):
            reported.add((start, end))
            errors.append(
                f"{relative}:{line_of(scan.stripped, match.start())}: "
                "PID-only temp path collides on PID reuse; add a UUID/random "
                "suffix or use TestDir"
            )
    for var in sorted(pid_vars):
        for match in re.finditer(rf"\b{re.escape(var)}\b", scan.stripped):
            start, end = enclosing_statement(scan, match.start())
            if (start, end) in reported:
                continue
            stmt = scan.stripped[start:end]
            if TEMP_PATH_RE.search(stmt) and not UNIQUE_SUFFIX_RE.search(stmt):
                reported.add((start, end))
                errors.append(
                    f"{relative}:{line_of(scan.stripped, match.start())}: "
                    "PID-only temp path collides on PID reuse; add a UUID/"
                    "random suffix or use TestDir"
                )
    return errors


def validate(root: Path) -> list[str]:
    """Validate e2e isolation for every root-level ``tests/*.rs`` file."""
    tests_dir = root / "tests"
    if not tests_dir.is_dir():
        return [f"{tests_dir}: tests directory not found"]
    errors: list[str] = []
    for path in sorted(tests_dir.glob("*.rs")):
        relative = path.relative_to(root).as_posix()
        scan = scan_source(path.read_text(encoding="utf-8"))
        errors.extend(check_port_allocators(relative, scan))
        errors.extend(check_yaml_ports(relative, scan))
        errors.extend(check_process_cleanup(relative, scan))
        errors.extend(check_serial_attributes(relative, scan))
        errors.extend(check_pid_temp_paths(relative, scan))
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
        print("check-e2e-isolation: violations found:", file=sys.stderr)
        for error in errors:
            print(f"  {error}", file=sys.stderr)
        return 1
    print("check-e2e-isolation: e2e tests are isolated for parallel execution.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
