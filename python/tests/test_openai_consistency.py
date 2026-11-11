"""OpenAI policy, rate-limit, and deadline consistency.

Boots one server with two typed-chat models: one declaring per-model auth and
rate limiting, one slow enough to hit a client deadline. The assertions use raw
HTTP so they can set the per-model auth header and ``x-lite-timeout`` directly.
"""

from __future__ import annotations

import json
import os
import socket
import sys
import textwrap
import threading
import time
import urllib.error
import urllib.request

import pytest

from lite_server import serve, stop_server

MODEL_PY = textwrap.dedent(
    '''\
    import asyncio
    from lite_server import ChatAPI, ChatChoice, ChatMessage, ChatResponse, ChatUsage, LitAPI


    class Model(ChatAPI, LitAPI):
        async def chat(self, request, ctx=None):
            text = request.messages[-1].content
            if text == "slow":
                await asyncio.sleep(2)
            return ChatResponse(
                id="",
                created=0,
                model="",
                choices=[ChatChoice(
                    index=0,
                    message=ChatMessage(role="assistant", content=f"echo:{text}"),
                    finish_reason="stop",
                )],
                usage=ChatUsage.of(1, 1),
            )
    '''
)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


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


@pytest.fixture(scope="module")
def server(tmp_path_factory, request):
    previous_python = os.environ.get("LITESERVER_PYTHON")
    os.environ["LITESERVER_PYTHON"] = sys.executable

    def restore():
        if previous_python is None:
            os.environ.pop("LITESERVER_PYTHON", None)
        else:
            os.environ["LITESERVER_PYTHON"] = previous_python

    request.addfinalizer(restore)

    directory = tmp_path_factory.mktemp("openai-consistency")
    repo = directory / "model_repo"
    for model in ("policy", "slow"):
        version_dir = repo / model / "1"
        version_dir.mkdir(parents=True)
        (version_dir / "model.py").write_text(MODEL_PY, encoding="utf-8")

    (repo / "policy" / "1" / "config.yaml").write_text(
        textwrap.dedent(
            """\
            policies:
              auth:
                header: x-api-key
                keys: ["sk-test"]
              rate_limit:
                requests_per_minute: 1
                key: route
                burst: 1
            """
        ),
        encoding="utf-8",
    )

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
                "    - policy",
                "    - slow",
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

    ready = _wait_until(
        lambda: urllib.request.urlopen(
            f"http://127.0.0.1:{port}/v2/health/ready", timeout=2
        ).status
        == 200
        and urllib.request.urlopen(
            f"http://127.0.0.1:{port}/v2/models/policy/ready", timeout=2
        ).status
        == 200
        and urllib.request.urlopen(
            f"http://127.0.0.1:{port}/v2/models/slow/ready", timeout=2
        ).status
        == 200
    )
    if not ready:
        stop_server()
        thread.join(timeout=10)
        pytest.fail("server did not become ready with the OpenAI models loaded")
    try:
        yield port
    finally:
        stop_server()
        thread.join(timeout=15)


def _chat(port: int, model: str, text: str, headers=None, timeout: float = 10.0):
    payload = json.dumps(
        {"model": model, "messages": [{"role": "user", "content": text}]}
    ).encode()
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}/v1/chat/completions",
        data=payload,
        headers={"Content-Type": "application/json", **(headers or {})},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, dict(response.headers), response.read()
    except urllib.error.HTTPError as error:
        return error.code, dict(error.headers), error.read()


def test_per_model_auth_and_rate_limit_are_consistent(server):
    port = server

    status, _, body = _chat(port, "policy", "hi")
    assert status == 401
    assert json.loads(body)["error"]["type"] == "authentication_error"

    status, _, _ = _chat(port, "policy", "hi", {"x-api-key": "wrong"})
    assert status == 401

    status, _, body = _chat(port, "policy", "hi", {"x-api-key": "sk-test"})
    assert status == 200, body

    status, headers, body = _chat(
        port, "policy", "hi", {"x-api-key": "sk-test"}
    )
    assert status == 429, body
    assert int(headers["retry-after"]) >= 1
    assert json.loads(body)["error"]["type"] == "rate_limit_exceeded"


def test_client_deadline_reaches_the_openai_path(server):
    started = time.monotonic()
    status, _, body = _chat(
        server, "slow", "slow", {"x-lite-timeout": "0.2"}, timeout=5.0
    )
    elapsed = time.monotonic() - started

    assert status == 504, body
    assert elapsed < 1.5, f"deadline returned after {elapsed:.2f}s"
    assert json.loads(body)["error"]["code"] == "timeout"


def test_unknown_model_keeps_the_openai_error_shape(server):
    # The F-03 unknown-model gate hides model existence from unauthenticated
    # probes, so use a valid key to reach the real 404.
    status, _, body = _chat(server, "missing", "hi", {"x-api-key": "sk-test"})
    assert status == 404
    error = json.loads(body)["error"]
    assert error["type"] == "not_found_error"
    assert error["code"] == "model_not_found"
