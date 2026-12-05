#!/usr/bin/env python3
"""File-level parallel runner for the Rust e2e integration targets.

The e2e targets boot real servers and share ports and global state, so
within-file execution stays serial (``--test-threads=1``). This runner adds
one opt-in outer level of parallelism instead: it builds everything once,
then runs at most one ``cargo test --test TARGET`` process per target,
bounded by ``--jobs``. It never retries and never stops early; every
scheduled target runs to completion so one run reports all failures. Measured
long-running targets start first by default, while explicit target order is
preserved. Port ownership is validated by ``check_e2e_ports.py`` before the
build starts.

Usage:
    python tools/e2e_parallel.py                    # every tests/*.rs target
    python tools/e2e_parallel.py tls_test audit_fd  # focused run
    python tools/e2e_parallel.py --jobs 4 --timeout 900 --log-dir /tmp/e2e

Exit code: 0 = build and all targets passed; 1 = build or target failure;
2 = bad arguments; 130 = interrupted.
"""

from __future__ import annotations

import argparse
import os
import signal
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path

import check_e2e_ports

REPO_ROOT = Path(__file__).resolve().parents[1]
VENV_BIN = REPO_ROOT / ".venv" / "bin"
BUILD_LOG_NAME = "build.log"


def discover_targets(tests_dir: Path) -> list[str]:
    # Only top-level *.rs files are cargo integration targets; subdirectories
    # hold shared fixtures and snapshot data, not targets.
    return sorted(path.stem for path in tests_dir.glob("*.rs"))


def prioritize_targets(targets: list[str]) -> list[str]:
    # Start measured long poles immediately; alphabetical target order would
    # otherwise leave the largest integration binaries until the final wave.
    longest = ("integration_test", "audit_ensemble_stream", "integration_orchestration")
    rank = {name: index for index, name in enumerate(longest)}
    return sorted(targets, key=lambda name: (rank.get(name, len(longest)), name))


def select_targets(requested: list[str], available: list[str]) -> tuple[list[str], list[str]]:
    known = set(available)
    unknown = [name for name in requested if name not in known]
    # dict.fromkeys dedupes while keeping the caller's order.
    return [name for name in dict.fromkeys(requested) if name in known], unknown


def target_command(target: str) -> list[str]:
    return ["cargo", "test", "--test", target, "--", "--test-threads=1"]


def build_env(base_env: dict, venv_bin: Path) -> dict:
    env = dict(base_env)
    # Tests shell out to python and must resolve the repo venv; the caller's
    # PATH stays in place as the fallback for everything else.
    if venv_bin.is_dir():
        env["PATH"] = str(venv_bin) + os.pathsep + env.get("PATH", "")
    return env


def print_progress(line: str) -> None:
    # Redirected runs are logs too; do not hide progress in stdio buffering.
    print(line, flush=True)


def default_log_dir() -> Path:
    # Logs default to a fresh directory under /tmp, never the repo root, so a
    # run leaves no untracked files in the worktree.
    parent = "/tmp" if os.path.isdir("/tmp") else None
    return Path(tempfile.mkdtemp(prefix="lite-e2e-", dir=parent))


def _kill_process_group(proc) -> None:
    # start_new_session=True makes the child a process-group leader, so one
    # signal tears down the whole cargo/test tree it spawned.
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        try:
            proc.kill()
        except ProcessLookupError:
            # The process exited between the group signal and the fallback.
            pass
    proc.wait()


@dataclass
class TargetResult:
    name: str
    status: str  # "pass" | "fail" | "timeout"
    log_path: Path
    duration: float
    returncode: int | None


class _RunningTarget:
    def __init__(self, name: str, proc, log_handle, log_path: Path, started: float):
        self.name = name
        self.proc = proc
        self.log_handle = log_handle
        self.log_path = log_path
        self.started = started


class ParallelRunner:
    def __init__(
        self,
        *,
        repo_root: Path = REPO_ROOT,
        log_dir: Path,
        jobs: int = 2,
        timeout: float | None = None,
        env: dict | None = None,
        popen_factory=subprocess.Popen,
        poll_interval: float = 0.1,
        printer=print_progress,
    ):
        self.repo_root = repo_root
        self.log_dir = log_dir
        self.jobs = jobs
        self.timeout = timeout
        self.env = env if env is not None else dict(os.environ)
        self._popen = popen_factory
        self._poll_interval = poll_interval
        self._printer = printer
        self._active: dict = {}
        self._results: list[TargetResult] = []

    def run(self, targets: list[str]) -> int:
        self.log_dir.mkdir(parents=True, exist_ok=True)
        try:
            if not self._build():
                return 1
            results = self._schedule(targets)
        except KeyboardInterrupt:
            self._terminate_all()
            self._printer("Interrupted; terminated running test processes")
            return 130
        self._print_summary(results)
        return 0 if all(result.status == "pass" for result in results) else 1

    def _build(self) -> bool:
        log_path = self.log_dir / BUILD_LOG_NAME
        started = time.monotonic()
        self._printer("BUILD cargo test --no-run")
        with log_path.open("w", encoding="utf-8") as log:
            proc = self._popen(
                ["cargo", "test", "--no-run"],
                cwd=self.repo_root,
                stdout=log,
                stderr=subprocess.STDOUT,
                env=self.env,
                start_new_session=True,
            )
            try:
                returncode = proc.wait()
            except KeyboardInterrupt:
                _kill_process_group(proc)
                raise
        duration = time.monotonic() - started
        if returncode == 0:
            self._printer(f"BUILD PASS ({duration:.1f}s)")
            return True
        self._printer(f"BUILD FAIL ({duration:.1f}s) -> {log_path}")
        return False

    def _schedule(self, targets: list[str]) -> list[TargetResult]:
        pending = list(targets)
        while pending or self._active:
            while pending and len(self._active) < self.jobs:
                self._launch(pending.pop(0))
            progressed = self._reap()
            if not progressed and self._active:
                time.sleep(self._poll_interval)
        return self._results

    def _launch(self, name: str) -> None:
        log_path = self.log_dir / f"{name}.log"
        log_handle = log_path.open("w", encoding="utf-8")
        proc = self._popen(
            target_command(name),
            cwd=self.repo_root,
            stdout=log_handle,
            stderr=subprocess.STDOUT,
            env=self.env,
            start_new_session=True,
        )
        self._printer(f"START {name}")
        self._active[proc] = _RunningTarget(
            name, proc, log_handle, log_path, time.monotonic()
        )

    def _reap(self) -> bool:
        progressed = False
        for proc, entry in list(self._active.items()):
            returncode = proc.poll()
            if returncode is None:
                if self.timeout is not None and time.monotonic() - entry.started > self.timeout:
                    _kill_process_group(proc)
                    self._record(entry, "timeout", None)
                    progressed = True
                continue
            status = "pass" if returncode == 0 else "fail"
            self._record(entry, status, returncode)
            progressed = True
        return progressed

    def _record(self, entry: _RunningTarget, status: str, returncode: int | None) -> None:
        entry.log_handle.close()
        del self._active[entry.proc]
        duration = time.monotonic() - entry.started
        self._results.append(
            TargetResult(entry.name, status, entry.log_path, duration, returncode)
        )
        suffix = f" -> {entry.log_path}" if status != "pass" else ""
        self._printer(f"{status.upper()} {entry.name} ({duration:.1f}s){suffix}")

    def _terminate_all(self) -> None:
        for proc, entry in list(self._active.items()):
            try:
                _kill_process_group(proc)
            finally:
                entry.log_handle.close()
        self._active.clear()

    def _print_summary(self, results: list[TargetResult]) -> None:
        passed = sum(1 for result in results if result.status == "pass")
        failed = [result for result in results if result.status != "pass"]
        self._printer(f"SUMMARY {passed} passed, {len(failed)} failed of {len(results)}")
        for result in failed:
            self._printer(f"  {result.status.upper()} {result.name}: {result.log_path}")
        self._printer(f"Logs: {self.log_dir}")


def positive_int(value: str) -> int:
    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"invalid integer: {value!r}") from None
    if number < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return number


def positive_seconds(value: str) -> float:
    try:
        number = float(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"invalid number: {value!r}") from None
    if number <= 0:
        raise argparse.ArgumentTypeError("must be a positive number of seconds")
    return number


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="File-level parallel runner for the Rust e2e targets."
    )
    parser.add_argument(
        "targets",
        nargs="*",
        help="integration target names (default: every tests/*.rs file)",
    )
    parser.add_argument(
        "--jobs",
        type=positive_int,
        default=2,
        help="max concurrent cargo test processes (default: 2)",
    )
    parser.add_argument(
        "--timeout",
        type=positive_seconds,
        default=None,
        metavar="SECONDS",
        help="per-target timeout; the target is killed and marked TIMEOUT",
    )
    parser.add_argument(
        "--log-dir",
        type=Path,
        default=None,
        help="directory for per-target and build logs (default: fresh dir in /tmp)",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    available = discover_targets(REPO_ROOT / "tests")
    if args.targets:
        targets, unknown = select_targets(args.targets, available)
        if unknown:
            print(f"unknown targets: {', '.join(unknown)}", file=sys.stderr)
            return 2
    else:
        targets = prioritize_targets(available)
    if not targets:
        print("no integration targets found", file=sys.stderr)
        return 2
    port_errors = check_e2e_ports.validate(REPO_ROOT)
    if port_errors:
        print("e2e-parallel: port allocation violations:", file=sys.stderr)
        for error in port_errors:
            print(f"  {error}", file=sys.stderr)
        return 1
    log_dir = args.log_dir if args.log_dir is not None else default_log_dir()
    runner = ParallelRunner(
        log_dir=log_dir,
        jobs=args.jobs,
        timeout=args.timeout,
        env=build_env(os.environ, VENV_BIN),
    )
    return runner.run(targets)


if __name__ == "__main__":
    sys.exit(main())
