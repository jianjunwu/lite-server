"""Self-tests for tools/e2e_parallel.py.

Run with:
    python -m unittest discover -s tools/tests -p 'test_*.py'
"""

from __future__ import annotations

import argparse
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import e2e_parallel as e2e  # noqa: E402

# macOS caps pids below 100000 and Linux below 2**22 by default, so these can
# never collide with a real process and os.killpg on them raises
# ProcessLookupError, which the runner falls back to proc.kill() on.
FAKE_PID_BASE = 2_000_000_000


class FakeProcess:
    """Stand-in for subprocess.Popen driven by a scripted outcome."""

    def __init__(self, pid: int, outcome: str = "pass", pending_polls: int = 1):
        self.pid = pid
        self.returncode = None
        self.killed = False
        self._outcome = outcome
        self._pending_polls = pending_polls

    def poll(self):
        if self.killed:
            return self.returncode
        if self._outcome == "interrupt":
            raise KeyboardInterrupt
        if self._outcome == "hang":
            return None
        if self._pending_polls > 0:
            self._pending_polls -= 1
            return None
        self.returncode = 0 if self._outcome == "pass" else 1
        return self.returncode

    def wait(self, timeout=None):
        while True:
            returncode = self.poll()
            if returncode is not None:
                return returncode

    def kill(self):
        self.killed = True
        self.returncode = -9


class FakePopenFactory:
    """Records every invocation and hands out scripted FakeProcess objects.

    The script maps a target name (or "build") to an outcome: "pass", "fail",
    "hang", or "interrupt". Unknown names pass. Each fake writes a line to the
    log handle it was given so tests can assert log preservation.
    """

    def __init__(self, script: dict | None = None):
        self.script = script or {}
        self.calls: list[tuple[list[str], dict]] = []
        self.procs: list[FakeProcess] = []
        self.max_live = 0
        self._next_pid = FAKE_PID_BASE

    def __call__(self, cmd, **kwargs):
        self.calls.append((list(cmd), kwargs))
        name = cmd[cmd.index("--test") + 1] if "--test" in cmd else "build"
        proc = FakeProcess(self._next_pid, outcome=self.script.get(name, "pass"))
        self._next_pid += 1
        self.procs.append(proc)
        live = sum(1 for p in self.procs if p.returncode is None)
        self.max_live = max(self.max_live, live)
        kwargs["stdout"].write(f"fake output for {name}\n")
        return proc

    def commands(self) -> list[list[str]]:
        return [cmd for cmd, _ in self.calls]


class TempDirTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()


class DiscoveryTests(TempDirTestCase):
    def test_discovers_only_top_level_rs_files(self):
        tests_dir = self.tmp / "tests"
        nested = tests_dir / "fixtures"
        nested.mkdir(parents=True)
        (tests_dir / "b_target.rs").write_text("", encoding="utf-8")
        (tests_dir / "a_target.rs").write_text("", encoding="utf-8")
        (tests_dir / "notes.txt").write_text("", encoding="utf-8")
        (nested / "helper.rs").write_text("", encoding="utf-8")
        self.assertEqual(e2e.discover_targets(tests_dir), ["a_target", "b_target"])


class SelectionTests(unittest.TestCase):
    def test_default_order_starts_longest_known_targets_first(self):
        available = [
            "audit_decoupled",
            "audit_ensemble_stream",
            "integration_orchestration",
            "integration_test",
            "tls_test",
        ]
        self.assertEqual(
            e2e.prioritize_targets(available),
            [
                "integration_test",
                "audit_ensemble_stream",
                "integration_orchestration",
                "audit_decoupled",
                "tls_test",
            ],
        )

    def test_requested_order_and_dedupe(self):
        targets, unknown = e2e.select_targets(["b", "a", "b"], ["a", "b", "c"])
        self.assertEqual(targets, ["b", "a"])
        self.assertEqual(unknown, [])

    def test_unknown_targets_reported(self):
        targets, unknown = e2e.select_targets(["a", "nope"], ["a"])
        self.assertEqual(targets, ["a"])
        self.assertEqual(unknown, ["nope"])


class CommandTests(TempDirTestCase):
    def test_progress_output_is_flushed(self):
        with mock.patch("builtins.print") as output:
            e2e.print_progress("START a")
        output.assert_called_once_with("START a", flush=True)

    def test_target_command_keeps_within_file_serial(self):
        self.assertEqual(
            e2e.target_command("tls_test"),
            ["cargo", "test", "--test", "tls_test", "--", "--test-threads=1"],
        )

    def test_build_env_prepends_venv_and_keeps_caller_path(self):
        venv_bin = self.tmp / ".venv" / "bin"
        venv_bin.mkdir(parents=True)
        env = e2e.build_env({"PATH": "/usr/bin:/bin"}, venv_bin)
        self.assertEqual(env["PATH"], f"{venv_bin}:/usr/bin:/bin")

    def test_build_env_without_venv_leaves_path_untouched(self):
        env = e2e.build_env({"PATH": "/usr/bin:/bin"}, self.tmp / "missing")
        self.assertEqual(env["PATH"], "/usr/bin:/bin")

    def test_default_log_dir_is_fresh_and_under_tmp(self):
        first = e2e.default_log_dir()
        second = e2e.default_log_dir()
        self.assertNotEqual(first, second)
        self.assertTrue(str(first).startswith("/tmp/"))
        self.assertNotEqual(first, e2e.REPO_ROOT)


class RunnerTests(TempDirTestCase):
    def make_runner(self, factory, **overrides):
        options = {
            "log_dir": self.tmp / "logs",
            "jobs": 2,
            "env": {"PATH": "/usr/bin"},
            "popen_factory": factory,
            "poll_interval": 0.01,
            "printer": lambda line: self.lines.append(line),
        }
        options.update(overrides)
        return e2e.ParallelRunner(**options)

    def setUp(self):
        super().setUp()
        self.lines: list[str] = []

    def test_build_failure_skips_targets_and_returns_nonzero(self):
        factory = FakePopenFactory({"build": "fail"})
        runner = self.make_runner(factory)
        self.assertEqual(runner.run(["a", "b"]), 1)
        self.assertEqual(factory.commands(), [["cargo", "test", "--no-run"]])
        self.assertTrue((self.tmp / "logs" / "build.log").exists())

    def test_all_pass_returns_zero(self):
        factory = FakePopenFactory()
        runner = self.make_runner(factory)
        self.assertEqual(runner.run(["a", "b"]), 0)
        self.assertIn("SUMMARY 2 passed, 0 failed of 2", self.lines)
        for name in ("a", "b"):
            log_path = self.tmp / "logs" / f"{name}.log"
            self.assertEqual(log_path.read_text(encoding="utf-8"), f"fake output for {name}\n")

    def test_bounded_file_level_scheduling(self):
        factory = FakePopenFactory()
        runner = self.make_runner(factory, jobs=2)
        self.assertEqual(runner.run(["a", "b", "c", "d"]), 0)
        self.assertEqual(factory.max_live, 2)
        target_commands = [cmd for cmd in factory.commands() if "--no-run" not in cmd]
        self.assertEqual(
            target_commands,
            [e2e.target_command(name) for name in ("a", "b", "c", "d")],
        )
        for _, kwargs in factory.calls:
            self.assertTrue(kwargs["start_new_session"])

    def test_failures_aggregate_and_report_log_paths(self):
        factory = FakePopenFactory({"b": "fail", "d": "fail"})
        runner = self.make_runner(factory)
        self.assertEqual(runner.run(["a", "b", "c", "d"]), 1)
        # Every scheduled target runs even after failures.
        self.assertEqual(len(factory.commands()), 5)
        self.assertIn("SUMMARY 2 passed, 2 failed of 4", self.lines)
        fail_lines = [line for line in self.lines if line.startswith("  FAIL")]
        self.assertEqual(len(fail_lines), 2)
        for name in ("b", "d"):
            log_path = self.tmp / "logs" / f"{name}.log"
            self.assertIn(str(log_path), "\n".join(fail_lines))
            self.assertIn(f"fake output for {name}", log_path.read_text(encoding="utf-8"))

    def test_env_is_passed_to_every_subprocess(self):
        venv_bin = self.tmp / ".venv" / "bin"
        venv_bin.mkdir(parents=True)
        env = e2e.build_env({"PATH": "/usr/bin"}, venv_bin)
        factory = FakePopenFactory()
        runner = self.make_runner(factory, env=env)
        self.assertEqual(runner.run(["a"]), 0)
        for _, kwargs in factory.calls:
            self.assertTrue(kwargs["env"]["PATH"].startswith(str(venv_bin)))
            self.assertIn("/usr/bin", kwargs["env"]["PATH"])

    def test_timeout_kills_and_marks_target(self):
        factory = FakePopenFactory({"a": "hang"})
        runner = self.make_runner(factory, timeout=0.05)
        self.assertEqual(runner.run(["a", "b"]), 1)
        hang_proc = factory.procs[1]
        self.assertTrue(hang_proc.killed)
        self.assertIn("TIMEOUT a", "\n".join(self.lines))
        self.assertIn(str(self.tmp / "logs" / "a.log"), "\n".join(self.lines))
        self.assertIn("SUMMARY 1 passed, 1 failed of 2", self.lines)

    def test_cleanup_tolerates_process_exit_race(self):
        proc = FakeProcess(FAKE_PID_BASE)
        with (
            mock.patch.object(e2e.os, "killpg", side_effect=ProcessLookupError),
            mock.patch.object(proc, "kill", side_effect=ProcessLookupError),
            mock.patch.object(proc, "wait", return_value=0),
        ):
            e2e._kill_process_group(proc)

    def test_interrupt_kills_active_processes_and_returns_130(self):
        factory = FakePopenFactory({"a": "interrupt", "b": "hang"})
        runner = self.make_runner(factory)
        self.assertEqual(runner.run(["a", "b", "c"]), 130)
        # The build process finished normally; every launched target died.
        self.assertTrue(factory.procs[0].returncode == 0)
        self.assertTrue(all(proc.killed for proc in factory.procs[1:]))
        self.assertNotIn("c", [cmd[3] for cmd in factory.commands() if "--test" in cmd])

    def test_interrupt_during_build_returns_130(self):
        factory = FakePopenFactory({"build": "interrupt"})
        runner = self.make_runner(factory)
        self.assertEqual(runner.run(["a"]), 130)
        self.assertTrue(factory.procs[0].killed)


class PreflightTests(unittest.TestCase):
    @mock.patch.object(e2e, "ParallelRunner")
    @mock.patch.object(e2e, "discover_targets", return_value=["a"])
    @mock.patch.object(e2e.check_e2e_ports, "validate", return_value=["overlap"])
    def test_port_violation_stops_before_build(self, validate, discover, runner):
        self.assertEqual(e2e.main(["a"]), 1)
        runner.assert_not_called()


class ArgumentTests(unittest.TestCase):
    def test_jobs_must_be_positive(self):
        with self.assertRaises(argparse.ArgumentTypeError):
            e2e.positive_int("0")
        with self.assertRaises(argparse.ArgumentTypeError):
            e2e.positive_int("nope")
        self.assertEqual(e2e.positive_int("3"), 3)

    def test_timeout_must_be_positive(self):
        with self.assertRaises(argparse.ArgumentTypeError):
            e2e.positive_seconds("0")
        self.assertEqual(e2e.positive_seconds("1.5"), 1.5)

    def test_defaults(self):
        args = e2e.parse_args([])
        self.assertEqual(args.jobs, 2)
        self.assertIsNone(args.timeout)
        self.assertIsNone(args.log_dir)
        self.assertEqual(args.targets, [])


if __name__ == "__main__":
    unittest.main()
