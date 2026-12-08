"""Locate and execute the bundled benchmark binary.

This module is the console-script target for ``lite-server-bench``. It uses
only the standard library so the shim does not pull the benchmark package's
optional dependencies (numpy, tokenizers) just to exec a native binary.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path


def _executable_name() -> str:
    return "lite-server-bench.exe" if os.name == "nt" else "lite-server-bench"


def _usable(path: Path) -> bool:
    """Whether *path* is an executable file, restoring the mode if needed."""
    if not path.is_file():
        return False
    if not os.access(path, os.X_OK):
        try:
            os.chmod(path, 0o755)
        except OSError:
            return False
    return os.access(path, os.X_OK)


def packaged_binary() -> str | None:
    """Return the binary shipped inside the installed wheel, or ``None``."""
    candidate = Path(__file__).resolve().parent / "bin" / _executable_name()
    return str(candidate) if _usable(candidate) else None


def _repo_binaries() -> list[Path]:
    repo_root = Path(__file__).resolve().parents[2]
    name = _executable_name()
    return [
        repo_root / "target" / "release" / name,
        repo_root / "target" / "debug" / name,
    ]


def find_binary() -> str | None:
    """Return the first executable benchmark binary, or ``None``.

    Resolution order: ``LITESERVER_BENCH_BIN``, the binary packaged with the
    wheel, then the repository's ``target/release`` and ``target/debug``
    build outputs.

    ``PATH`` is deliberately not consulted: the console script this package
    installs is itself named ``lite-server-bench``, so a path hit is the
    Python shim, not the native binary. Selecting it would make
    ``--engine auto`` fail instead of falling back to Python. Point
    ``LITESERVER_BENCH_BIN`` at a standalone binary instead.
    """
    candidates: list[Path] = []
    env_binary = os.environ.get("LITESERVER_BENCH_BIN")
    if env_binary:
        candidates.append(Path(env_binary))
    packaged = packaged_binary()
    if packaged is not None:
        candidates.append(Path(packaged))
    candidates.extend(_repo_binaries())
    for candidate in candidates:
        if _usable(candidate):
            return str(candidate)
    return None


def main() -> int:
    """Console-script shim: exec the packaged or repository binary.

    The wheel installs this shim as ``lite-server-bench``; it never searches
    ``PATH`` to avoid re-executing itself.
    """
    binary = packaged_binary()
    if binary is None:
        binary = next((str(p) for p in _repo_binaries() if _usable(p)), None)
    if binary is None:
        print(
            "lite-server-bench: no packaged or locally built binary found; "
            "run `cargo build -p bench-client --release` or set "
            "LITESERVER_BENCH_BIN",
            file=sys.stderr,
        )
        return 127
    os.execv(binary, [binary, *sys.argv[1:]])
    return 127  # unreachable
