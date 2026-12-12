"""Lifecycle tests for the PyO3 ``serve()`` entry point.

Covers three properties of the embedding design:
  * Re-entrancy guard: a second ``serve()`` while one is running fails
    fast, instead of racing on the port (which can wedge the tokio runtime drop
    on the Python CLI path).
  * Programmatic stop: ``stop_server()`` triggers graceful shutdown so a
    blocked ``serve()`` returns; callable from another thread, idempotent.
  * GIL release: ``serve()`` releases the GIL (``allow_threads``) so other
    Python threads progress while the calling thread is blocked.

These run with no model loaded (control_mode explicit, empty repo) so they are
fast and isolated.
"""

import os
import subprocess
import sys
import textwrap
import threading
import time

import pytest

from conftest import in_process_server, make_bound_file, wait_for_bound_file
from lite_server import serve, stop_server


def _serve_kwargs() -> dict:
    """Minimal serve() kwargs: HTTP on port 0, no models, short graceful timeout."""
    return dict(
        port=0,
        host="127.0.0.1",
        no_metrics=True,
        no_grpc=True,
        graceful_timeout=2.0,
        # grace 2000ms default does not fit the 2s drain window (grace + 500ms
        # margin >= window is rejected at config-check); backstop only here.
        shutdown_stream_grace_ms=0,
        log_level="warn",
    )


class TestServeReentry:
    """A second serve() while one is running fails fast with a clear error."""

    def test_second_serve_is_rejected(self, bound_file, tmp_path):
        second_bound = make_bound_file(tmp_path, "second-bound.json")
        with in_process_server(bound_file, health_timeout=30.0, **_serve_kwargs()) as (first, _t):
            # Point the rejected reentry attempt at a separate announcement
            # path so even a guard regression cannot overwrite the first
            # server's bound file.
            os.environ["LITESERVER_BOUND_FILE"] = str(second_bound)
            with pytest.raises(RuntimeError, match="already running"):
                serve(**_serve_kwargs())
            assert not second_bound.exists()
            assert wait_for_bound_file(bound_file).http_port == first.http_port


class TestStopServer:
    """stop_server() triggers graceful shutdown of a blocked serve()."""

    def test_stop_unblocks_serve_and_is_idempotent(self, bound_file):
        with in_process_server(bound_file, health_timeout=30.0, **_serve_kwargs()) as (_bound, t):
            assert stop_server() is True, "stop_server() must signal the running serve()"
            t.join(timeout=10)
            assert not t.is_alive(), "serve() did not return after stop_server()"
            # Idempotent: a second call finds nothing running and does not raise.
            assert stop_server() is False


class TestReserveLogging:
    """A second in-process serve() must keep writing to the configured sink.

    The first serve() installs the process-global tracing subscriber and owns
    its non-blocking file writers through a guard. Dropping that guard when the
    first serve() returns would leave the still-installed subscriber writing
    to closed writers, silently losing every log line of the second serve().

    Runs in a child process because the tracing subscriber (and its file sinks)
    is fixed by the first serve() in a process: other tests in this file may
    have already installed it without an info sink.
    """

    def test_file_logging_survives_serve_stop_serve(self, tmp_path):
        script = textwrap.dedent(
            """
            import os
            import sys
            import threading
            import time
            from pathlib import Path

            from lite_server import serve, stop_server

            tmp = Path(sys.argv[1])
            kwargs = dict(
                port=0,
                host="127.0.0.1",
                no_metrics=True,
                no_grpc=True,
                graceful_timeout=2.0,
                shutdown_stream_grace_ms=0,
                log_level="info",
                log_info_output=str(tmp / "info.log"),
                log_rotation="none",
            )

            for index in range(2):
                bound = tmp / f"bound-{index}.json"
                os.environ["LITESERVER_BOUND_FILE"] = str(bound)
                thread = threading.Thread(target=lambda: serve(**kwargs), daemon=True)
                thread.start()
                deadline = time.monotonic() + 30
                while not bound.exists():
                    if not thread.is_alive():
                        raise SystemExit("serve() exited before binding")
                    if time.monotonic() > deadline:
                        raise SystemExit("timed out waiting for the bound file")
                    time.sleep(0.05)
                if not stop_server():
                    raise SystemExit("stop_server() did not signal the server")
                thread.join(15)
                if thread.is_alive():
                    raise SystemExit("serve() did not return after stop_server()")
            """
        )
        completed = subprocess.run(
            [sys.executable, "-c", script, str(tmp_path)],
            capture_output=True,
            text=True,
            timeout=120,
        )
        assert completed.returncode == 0, (
            f"serve/stop/serve child failed:\n{completed.stdout}\n{completed.stderr}"
        )
        text = (tmp_path / "info.log").read_text(encoding="utf-8")
        assert text.count("Starting lite-server v") >= 2, (
            "the second serve() must keep writing to the same info log; "
            f"captured: {text!r}"
        )


class TestGilRelease:
    """serve() releases the GIL so a second Python thread makes progress
    while serve() is blocked on its caller thread."""

    def test_serve_releases_gil(self, bound_file):
        with in_process_server(bound_file, health_timeout=30.0, **_serve_kwargs()):
            progress = []

            def worker():
                # Each append needs the GIL; time.sleep releases it. If serve()
                # held the GIL the whole time, this thread would starve and
                # progress would stay far below 50.
                for i in range(50):
                    progress.append(i)
                    time.sleep(0.005)

            w = threading.Thread(target=worker)
            w.start()
            w.join(timeout=5)  # join BEFORE stop_server, while serve() is still up
            assert not w.is_alive(), "worker thread did not finish in time"
            assert len(progress) == 50, (
                f"second Python thread made no GIL progress (only "
                f"{len(progress)}/50 iterations) — serve() did not release the GIL"
            )
