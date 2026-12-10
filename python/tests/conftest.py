"""Shared helpers for tests that boot the real Rust core.

Servers configured with port 0 bind atomically in the OS and announce their
actual listener addresses through ``LITESERVER_BOUND_FILE``. The core writes
that announcement after all listeners bind and before initial model loading,
so readiness (HTTP health / model ready) must be polled separately after
parsing the announcement.

In-process ``serve()`` shares the Rust ``SERVE_SLOT`` and process-global
registries: calls must stay sequential within one Python process (xdist
``--dist=loadfile`` keeps each file on a single worker), never concurrent.
"""

from __future__ import annotations

import json
import os
import socket
import threading
import time
import urllib.request
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterator, Sequence

import pytest

# Loopback probes must never route through a system or environment proxy.
_NO_PROXY_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


@dataclass(frozen=True)
class BoundAddresses:
    """Actual listener addresses parsed from a ``LITESERVER_BOUND_FILE``."""

    pid: int
    http: str
    grpc: str | None
    metrics: str | None

    @property
    def http_port(self) -> int:
        return _tcp_port(self.http, "http")

    @property
    def http_url(self) -> str:
        return f"http://{_loopback_host_port(self.http, 'http')}"

    @property
    def grpc_port(self) -> int:
        if self.grpc is None:
            raise ValueError("gRPC listener was disabled in the announcement")
        return _tcp_port(self.grpc, "grpc")

    @property
    def grpc_target(self) -> str:
        if self.grpc is None:
            raise ValueError("gRPC listener was disabled in the announcement")
        return _loopback_host_port(self.grpc, "grpc")

    @property
    def metrics_port(self) -> int:
        if self.metrics is None:
            raise ValueError("metrics listener was disabled in the announcement")
        return _tcp_port(self.metrics, "metrics")

    @property
    def metrics_url(self) -> str:
        if self.metrics is None:
            raise ValueError("metrics listener was disabled in the announcement")
        return f"http://{_loopback_host_port(self.metrics, 'metrics')}"


def _split_host_port(value: str, listener: str) -> tuple[str, int]:
    if value.startswith("unix:"):
        raise ValueError(f"{listener} listener uses a unix socket ({value}), not TCP")
    host, sep, raw_port = value.rpartition(":")
    if not sep or not host:
        raise ValueError(f"{listener} announcement {value!r} is not host:port")
    port = int(raw_port)
    if not 1 <= port <= 65535:
        raise ValueError(f"{listener} announcement {value!r} has invalid port {port}")
    return host.strip("[]"), port


def _tcp_port(value: str, listener: str) -> int:
    return _split_host_port(value, listener)[1]


def _loopback_host_port(value: str, listener: str) -> str:
    host, port = _split_host_port(value, listener)
    if host in ("", "0.0.0.0", "::"):
        host = "127.0.0.1"
    if ":" in host:
        host = f"[{host}]"
    return f"{host}:{port}"


def make_bound_file(directory: Path, name: str = "bound.json") -> Path:
    """Return a fresh announcement path for one server launch."""
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    if path.exists():
        raise ValueError(f"bound file already exists: {path}")
    return path


@pytest.fixture
def bound_file(tmp_path: Path) -> Path:
    return make_bound_file(tmp_path)


def bound_file_env(bound_file: Path, base: dict[str, str] | None = None) -> dict[str, str]:
    """Return a child-process environment carrying a unique bound-file path."""
    env = dict(os.environ if base is None else base)
    env["LITESERVER_BOUND_FILE"] = str(bound_file)
    return env


def _exited_reason(
    thread: threading.Thread | None,
    proc: Any,
    errors: Sequence[BaseException],
) -> str | None:
    if errors:
        return f"server raised {errors[0]!r}"
    if thread is not None and not thread.is_alive():
        return "server thread exited"
    if proc is not None and proc.poll() is not None:
        return f"server process exited with code {proc.returncode}"
    return None


def wait_for_bound_file(
    path: Path,
    timeout: float = 30.0,
    *,
    thread: threading.Thread | None = None,
    proc: Any = None,
    errors: Sequence[BaseException] = (),
) -> BoundAddresses:
    """Wait for the core's atomic bound-address announcement and parse it."""
    deadline = time.monotonic() + timeout
    last_error = "file not created"
    while time.monotonic() < deadline:
        reason = _exited_reason(thread, proc, errors)
        if reason is not None:
            raise AssertionError(f"{reason} before announcing bound addresses")
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            http = data["http"]
            if not isinstance(http, str):
                raise ValueError(f"invalid http listener address: {http!r}")
            bound = BoundAddresses(
                pid=int(data["pid"]),
                http=http,
                grpc=data.get("grpc"),
                metrics=data.get("metrics"),
            )
            bound.http_port  # reject port 0 or non-TCP announcements
            return bound
        except (OSError, ValueError, KeyError, TypeError) as exc:
            last_error = str(exc)
        time.sleep(0.05)
    raise AssertionError(
        f"bound announcement {path} not readable within {timeout}s: {last_error}"
    )


def wait_until(
    predicate: Callable[[], bool],
    timeout: float = 60.0,
    interval: float = 0.25,
    *,
    thread: threading.Thread | None = None,
    proc: Any = None,
    errors: Sequence[BaseException] = (),
) -> bool:
    """Poll ``predicate`` until true, failing fast if the server exits early."""
    deadline = time.monotonic() + timeout
    while _exited_reason(thread, proc, errors) is None:
        try:
            if predicate():
                return True
        except Exception:
            pass
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(min(interval, remaining))
    return False


def http_status(
    url: str,
    headers: dict[str, str] | None = None,
    timeout: float = 2.0,
) -> int:
    req = urllib.request.Request(url, headers=headers or {})
    with _NO_PROXY_OPENER.open(req, timeout=timeout) as resp:
        return resp.status


def wait_for_http(
    url: str,
    timeout: float = 30.0,
    *,
    headers: dict[str, str] | None = None,
    thread: threading.Thread | None = None,
    proc: Any = None,
    errors: Sequence[BaseException] = (),
) -> None:
    """Wait until ``url`` answers HTTP 200."""
    ready = wait_until(
        lambda: http_status(url, headers=headers) == 200,
        timeout=timeout,
        interval=0.2,
        thread=thread,
        proc=proc,
        errors=errors,
    )
    if not ready:
        reason = _exited_reason(thread, proc, errors)
        detail = f" ({reason})" if reason else ""
        raise AssertionError(f"server did not become ready at {url} within {timeout}s{detail}")


def wait_for_model_ready(
    base_url: str,
    model: str,
    version: str | None = None,
    timeout: float = 60.0,
    *,
    headers: dict[str, str] | None = None,
    thread: threading.Thread | None = None,
    proc: Any = None,
    errors: Sequence[BaseException] = (),
) -> None:
    """Wait until the KServe model readiness endpoint answers HTTP 200."""
    if version is None:
        url = f"{base_url.rstrip('/')}/v2/models/{model}/ready"
    else:
        url = f"{base_url.rstrip('/')}/v2/models/{model}/versions/{version}/ready"
    ready = wait_until(
        lambda: http_status(url, headers=headers) == 200,
        timeout=timeout,
        interval=0.3,
        thread=thread,
        proc=proc,
        errors=errors,
    )
    if not ready:
        reason = _exited_reason(thread, proc, errors)
        detail = f" ({reason})" if reason else ""
        raise AssertionError(f"model {model} {version or ''} not ready at {url}{detail}")


@contextmanager
def in_process_server(
    bound_file: Path,
    *,
    startup_timeout: float = 30.0,
    health_timeout: float = 60.0,
    ready_models: Sequence[tuple[str, str | None]] = (),
    **serve_kwargs: Any,
) -> Iterator[tuple[BoundAddresses, threading.Thread]]:
    """Run ``lite_server.serve`` on a daemon thread with bound-file discovery.

    Restores the previous process-global ``LITESERVER_BOUND_FILE`` and always
    signals ``stop_server()`` and joins the server thread on exit.
    """
    from lite_server import serve, stop_server

    previous = os.environ.get("LITESERVER_BOUND_FILE")
    os.environ["LITESERVER_BOUND_FILE"] = str(bound_file)
    errors: list[BaseException] = []

    def _run() -> None:
        try:
            serve(**serve_kwargs)
        except BaseException as exc:  # re-raised on the waiting test thread
            errors.append(exc)

    thread = threading.Thread(target=_run, daemon=True)
    thread.start()
    try:
        bound = wait_for_bound_file(
            bound_file, timeout=startup_timeout, thread=thread, errors=errors
        )
        wait_for_http(
            f"{bound.http_url}/health",
            timeout=health_timeout,
            thread=thread,
            errors=errors,
        )
        for model, version in ready_models:
            wait_for_model_ready(
                bound.http_url, model, version, thread=thread, errors=errors
            )
        yield bound, thread
    finally:
        stop_server()
        thread.join(timeout=15)
        if previous is None:
            os.environ.pop("LITESERVER_BOUND_FILE", None)
        else:
            os.environ["LITESERVER_BOUND_FILE"] = previous


@contextmanager
def refusing_endpoint(host: str = "127.0.0.1") -> Iterator[str]:
    """Hold a port whose TCP connections close immediately without HTTP.

    No other process can claim the port while held. Unlike a bound but
    non-listening socket (which drops SYNs on macOS and stalls clients until
    timeout), the immediate close fails HTTP preflight right away.
    """
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((host, 0))
    sock.listen(8)
    stop = threading.Event()

    def _drop_connections() -> None:
        while not stop.is_set():
            try:
                conn, _ = sock.accept()
            except OSError:
                break
            conn.close()

    thread = threading.Thread(target=_drop_connections, daemon=True)
    thread.start()
    try:
        yield f"http://{host}:{sock.getsockname()[1]}"
    finally:
        stop.set()
        sock.close()
        thread.join(timeout=5)
