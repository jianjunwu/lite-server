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
