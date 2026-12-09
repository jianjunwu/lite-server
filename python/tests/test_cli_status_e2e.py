"""Real-server e2e for the read-only ``lite-server status`` / ``lite-server models`` CLI.

Boots one in-process server with a loaded echo model, an on-disk-but-unloaded
model, and an admin HTTP key (``x-admin-key``), then drives ``cli.main(...)``
through human/JSON output and the missing/wrong/correct admin-key matrix.

All cases live in this one file: pytest-xdist assigns each file to a single
worker (``--dist=loadfile``), and the in-process server fixture is
process-global, so splitting cases across files would only serialize on
``stop_server()``.

The core resolves the worker interpreter from ``LITESERVER_PYTHON`` or PATH;
this file mutates neither, so it must run with the project venv's ``bin``
directory on PATH (``uv run pytest`` does this automatically).
"""

from __future__ import annotations

import json
import socket
import threading
import time
import urllib.request

import pytest

from lite_server import cli, serve, stop_server

ADMIN_SECRET = "cli-status-e2e-admin-secret"
ADMIN_HEADER = "x-admin-key"

MODEL_PY = '''\
"""Echo model: doubles the numeric input."""

from lite_server import LitAPI, RequestContext


class EchoAPI(LitAPI):
    async def decode_request(self, request, ctx: RequestContext | None = None):
        return request.get("input", 0)

    async def predict(self, x, ctx: RequestContext | None = None):
        if isinstance(x, list):
            return [{"output": item * 2} for item in x]
        return {"output": x * 2}

    async def encode_response(self, output, ctx: RequestContext | None = None):
        return output
'''

MODEL_CONFIG = (
    "max_batch_size: 1\n"
    "stream: false\n"
    "accelerator: cpu\n"
    "devices: 1\n"
    "workers_per_device: 1\n"
)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _get(url: str, header: tuple[str, str] | None = None) -> int:
    request = urllib.request.Request(url)
    if header is not None:
        request.add_header(*header)
    try:
        with urllib.request.urlopen(request, timeout=2) as response:
            return response.status
    except urllib.error.HTTPError as e:
        return e.code


def _wait_until(predicate, timeout: float = 60.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if predicate():
                return True
        except Exception:
            pass
        time.sleep(0.25)
    return False


class _Server:
    def __init__(self, port: int):
        self.port = port
        self.url = f"http://127.0.0.1:{port}"


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    directory = tmp_path_factory.mktemp("cli-status-e2e")
    repo = directory / "model_repo"
    # echo: loaded via orchestration.load_models. staged: on disk but never
    # loaded, so the repository index must report it UNAVAILABLE / not loaded.
    for name in ("echo", "staged"):
        version_dir = repo / name / "1"
        version_dir.mkdir(parents=True)
        (version_dir / "model.py").write_text(MODEL_PY, encoding="utf-8")
        (version_dir / "config.yaml").write_text(MODEL_CONFIG, encoding="utf-8")
    port = _free_port()
    config = directory / "server.yaml"
    config.write_text(
        "\n".join(
            [
                "server:",
                f"  http_port: {port}",
                "model_repository:",
                f"  path: {repo}",
                "orchestration:",
                "  control_mode: explicit",
                "  load_models:",
                "    - echo",
                "access_control:",
                "  admin:",
                f"    http: {{mode: key, key: {ADMIN_HEADER}, value: {ADMIN_SECRET}}}",
                "",
            ]
        ),
        encoding="utf-8",
    )
    thread = threading.Thread(
        target=serve,
        kwargs=dict(
            config=str(config),
            port=port,
            host="127.0.0.1",
            no_metrics=True,
            no_grpc=True,
            graceful_timeout=2.0,
            shutdown_stream_grace_ms=0,
            log_level="warn",
        ),
        daemon=True,
    )
    thread.start()
    # /v2/health/ready is Health class (public by default); the per-model
    # ready check is Admin class and needs the configured key.
    ready = _wait_until(
        lambda: _get(f"http://127.0.0.1:{port}/v2/health/ready") == 200
        and _get(
            f"http://127.0.0.1:{port}/v2/models/echo/ready",
            (ADMIN_HEADER, ADMIN_SECRET),
        )
        == 200
    )
    if not ready:
        stop_server()
        thread.join(timeout=10)
        pytest.fail("server did not become ready with the echo model loaded")
    try:
        yield _Server(port)
    finally:
        stop_server()
        thread.join(timeout=15)


def _run_cli_capture(capsys, caplog, *argv) -> tuple[int, str, str]:
    """Run the CLI and keep machine stdout separate from diagnostics."""
    rc = cli.main(list(argv))
    captured = capsys.readouterr()
    return rc, captured.out, captured.err + caplog.text


def _run_cli(capsys, caplog, *argv) -> tuple[int, str]:
    """Run the CLI in-process; return (exit code, combined output for text checks)."""
    rc, stdout, diagnostics = _run_cli_capture(capsys, caplog, *argv)
    # Include propagated records in secret-leak assertions: logging may use
    # either capsys-visible stderr or pytest's log capture.
    return rc, stdout + diagnostics


def _clear_key_env(monkeypatch):
    monkeypatch.delenv("LITE_SERVER_ADMIN_KEY", raising=False)
    monkeypatch.delenv("LITE_SERVER_ADMIN_KEY_HEADER", raising=False)


def _set_key_env(monkeypatch, secret=ADMIN_SECRET, header=ADMIN_HEADER):
    monkeypatch.setenv("LITE_SERVER_ADMIN_KEY", secret)
    if header is None:
        monkeypatch.delenv("LITE_SERVER_ADMIN_KEY_HEADER", raising=False)
    else:
        monkeypatch.setenv("LITE_SERVER_ADMIN_KEY_HEADER", header)


# ===== status =====


def test_status_human_reports_healthy(server, capsys, caplog):
    rc, out = _run_cli(capsys, caplog, "status", "--url", server.url, "--timeout", "5")
    assert rc == 0
    lowered = out.lower()
    assert "live" in lowered
    assert "ready" in lowered


def test_status_json_reports_healthy(server, capsys, caplog):
    rc, stdout, _diagnostics = _run_cli_capture(
        capsys, caplog, "status", "--url", server.url, "--json", "--timeout", "5"
    )
    assert rc == 0
    data = json.loads(stdout)
    assert data["live"] is True
    assert data["ready"] is True
    for key in (
        "live",
        "ready",
        "live_status",
        "ready_status",
        "live_detail",
        "ready_detail",
    ):
        assert key in data


def test_status_works_without_admin_key(server, capsys, caplog, monkeypatch):
    # status probes the Health endpoint class, which stays public even in a
    # keyed deployment (only access_control.health keying would change that).
    _clear_key_env(monkeypatch)
    rc, _out = _run_cli(capsys, caplog, "status", "--url", server.url, "--timeout", "5")
    assert rc == 0


# ===== models =====


def _echo_entry(data):
    return next(m for m in data["models"] if m["name"] == "echo")


def _staged_entry(data):
    return next(m for m in data["models"] if m["name"] == "staged")


def test_models_json_lists_loaded_and_unloaded(server, capsys, caplog, monkeypatch):
    _set_key_env(monkeypatch)
    rc, stdout, _diagnostics = _run_cli_capture(
        capsys, caplog, "models", "--url", server.url, "--json", "--timeout", "5"
    )
    assert rc == 0
    data = json.loads(stdout)
    echo = _echo_entry(data)
    assert echo["active_version"] == "1"
    echo_rows = [r for r in echo["versions"] if r.get("version") == "1"]
    assert len(echo_rows) == 1
    assert echo_rows[0]["state"] == "READY"
    # Per-version rows are repository-index rows minus the model name; the
    # name lives on the enclosing model entry.
    for model in data["models"]:
        for row in model["versions"]:
            assert "name" not in row
    staged = _staged_entry(data)
    # Present on disk, never loaded: no active version, UNAVAILABLE/not loaded.
    assert staged["active_version"] is None
    assert staged["versions"][0]["state"] == "UNAVAILABLE"
    assert staged["versions"][0]["reason"] == "not loaded"


def test_models_human_table_marks_active(server, capsys, caplog, monkeypatch):
    _set_key_env(monkeypatch)
    rc, out = _run_cli(capsys, caplog, "models", "--url", server.url, "--timeout", "5")
    assert rc == 0
    for column in ("NAME", "VERSION", "STATE", "ACTIVE", "TYPE", "REASON"):
        assert column in out
    assert "READY" in out
    assert "*" in out  # the active echo/1 row carries the marker
    assert "UNAVAILABLE" in out  # the unloaded staged row
    assert "not loaded" in out


def test_models_requires_admin_key(server, capsys, caplog, monkeypatch):
    _clear_key_env(monkeypatch)
    rc, _out = _run_cli(capsys, caplog, "models", "--url", server.url, "--timeout", "5")
    assert rc == 1


def test_models_rejects_wrong_key_without_leaking_it(server, capsys, caplog, monkeypatch):
    wrong = "not-the-real-admin-secret"
    _set_key_env(monkeypatch, secret=wrong)
    rc, out = _run_cli(capsys, caplog, "models", "--url", server.url, "--timeout", "5")
    assert rc == 1
    # Neither the presented credential nor the server's real secret may be
    # echoed into the operator-facing output.
    assert wrong not in out
    assert ADMIN_SECRET not in out


def test_models_accepts_correct_key(server, capsys, caplog, monkeypatch):
    _set_key_env(monkeypatch)
    rc, out = _run_cli(capsys, caplog, "models", "--url", server.url, "--timeout", "5")
    assert rc == 0
    assert "READY" in out


def test_models_default_header_sends_bearer_to_authorization(server, capsys, caplog, monkeypatch):
    # The server keys admin on the custom x-admin-key header (full-value
    # comparison); with the header left at its authorization default the CLI
    # must send "Bearer <secret>", which this server rejects.
    _set_key_env(monkeypatch, header=None)
    rc, out = _run_cli(capsys, caplog, "models", "--url", server.url, "--timeout", "5")
    assert rc == 1
    assert ADMIN_SECRET not in out


def test_models_explicit_header_overrides_env(server, capsys, caplog, monkeypatch):
    _set_key_env(monkeypatch, secret="stale-env-secret")
    rc, out = _run_cli(
        capsys,
        caplog,
        "models",
        "--url",
        server.url,
        "--timeout",
        "5",
        "-H",
        f"{ADMIN_HEADER}: {ADMIN_SECRET}",
    )
    assert rc == 0
    assert "stale-env-secret" not in out

