"""OpenAI conformance through the official ``openai`` Python client.

Boots a real server with a model that implements the typed OpenAI surface and
drives it with the official SDK: models, unary and streamed chat (role delta,
finish reason, usage chunk), text completions, embeddings, validation errors,
and the capability gate.

The client is an optional dependency (``pip install -e '.[conformance]'``);
the test skips when it is not installed.
"""

from __future__ import annotations

import os
import socket
import sys
import textwrap
import threading
import time
import urllib.request
from pathlib import Path

import pytest

openai_sdk = pytest.importorskip("openai")
from openai import OpenAI  # noqa: E402

from lite_server import serve, stop_server  # noqa: E402

MODEL_PY = textwrap.dedent(
    '''\
    from lite_server import ChatAPI, CompletionAPI, EmbeddingAPI, LitAPI
    from lite_server.chat import (
        ChatChoice, ChatChunk, ChatChunkChoice, ChatDelta, ChatMessage,
        ChatResponse, ChatUsage, CompletionChoice, CompletionResponse,
        EmbeddingObject, EmbeddingResponse, EmbeddingUsage,
    )


    class Model(ChatAPI, CompletionAPI, EmbeddingAPI, LitAPI):
        async def chat(self, request, ctx=None):
            text = request.messages[-1].content
            return ChatResponse(
                id="", created=0, model="",
                choices=[ChatChoice(
                    index=0,
                    message=ChatMessage(role="assistant", content=f"echo:{text}"),
                    finish_reason="stop",
                )],
                usage=ChatUsage.of(1, 1),
            )

        async def chat_stream(self, request, ctx=None):
            yield ChatChunk(id="", created=0, model="", choices=[
                ChatChunkChoice(index=0, delta=ChatDelta(content="a"))])
            yield ChatChunk(id="", created=0, model="", choices=[
                ChatChunkChoice(index=0, delta=ChatDelta(content="b"),
                                finish_reason="stop")],
                usage=ChatUsage.of(1, 2))

        async def completion(self, request, ctx=None):
            return CompletionResponse(
                id="", created=0, model="",
                choices=[CompletionChoice(
                    index=0, text=f"echo:{request.prompt}", finish_reason="stop")],
                usage=ChatUsage.of(1, 2),
            )

        async def embeddings(self, request, ctx=None):
            return EmbeddingResponse(
                model="",
                data=[EmbeddingObject(index=0, embedding=[0.1, 0.2])],
                usage=EmbeddingUsage(prompt_tokens=1, total_tokens=1),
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
def client(tmp_path_factory, request):
    previous_python = os.environ.get("LITESERVER_PYTHON")
    os.environ["LITESERVER_PYTHON"] = sys.executable

    def restore_python():
        if previous_python is None:
            os.environ.pop("LITESERVER_PYTHON", None)
        else:
            os.environ["LITESERVER_PYTHON"] = previous_python

    request.addfinalizer(restore_python)

    directory = tmp_path_factory.mktemp("openai-conformance")
    version_dir = directory / "model_repo" / "echo" / "1"
    version_dir.mkdir(parents=True)
    (version_dir / "model.py").write_text(MODEL_PY, encoding="utf-8")
    port = _free_port()
    config = directory / "server.yaml"
    config.write_text(
        "\n".join(
            [
                "server:",
                f"  http_port: {port}",
                "model_repository:",
                f"  path: {directory / 'model_repo'}",
                "orchestration:",
                "  control_mode: explicit",
                "  load_models:",
                "    - echo",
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
    client = OpenAI(base_url=f"http://127.0.0.1:{port}/v1", api_key="test")
    ready = _wait_until(
        lambda: urllib.request.urlopen(
            f"http://127.0.0.1:{port}/v2/health/ready", timeout=2
        ).status
        == 200
        and urllib.request.urlopen(
            f"http://127.0.0.1:{port}/v2/models/echo/ready", timeout=2
        ).status
        == 200
    )
    if not ready:
        stop_server()
        thread.join(timeout=10)
        pytest.fail("server did not become ready with the OpenAI model loaded")
    try:
        yield client
    finally:
        stop_server()
        thread.join(timeout=15)


def test_models_lists_the_typed_surface(client):
    models = client.models.list()
    echo = next(model for model in models.data if model.id == "echo")
    assert echo.object == "model"
    assert echo.owned_by == "lite-server"


def test_unary_chat(client):
    response = client.chat.completions.create(
        model="echo",
        messages=[{"role": "user", "content": "hi"}],
    )
    assert response.object == "chat.completion"
    assert response.model == "echo"
    assert response.choices[0].message.role == "assistant"
    assert response.choices[0].message.content == "echo:hi"
    assert response.choices[0].finish_reason == "stop"
    assert response.usage.total_tokens == 2


def test_streamed_chat_with_usage(client):
    stream = client.chat.completions.create(
        model="echo",
        stream=True,
        stream_options={"include_usage": True},
        messages=[{"role": "user", "content": "hi"}],
    )
    chunks = list(stream)
    assert chunks[0].choices[0].delta.role == "assistant"
    content = "".join(
        choice.delta.content or ""
        for chunk in chunks
        for choice in chunk.choices
    )
    assert content == "ab"
    assert any(
        choice.finish_reason == "stop"
        for chunk in chunks
        for choice in chunk.choices
    )
    assert any(chunk.usage is not None for chunk in chunks)


def test_text_completion_and_embeddings(client):
    completion = client.completions.create(model="echo", prompt="hi")
    assert completion.object == "text_completion"
    assert completion.choices[0].text == "echo:hi"

    embedding = client.embeddings.create(model="echo", input=["a"])
    assert embedding.object == "list"
    assert embedding.data[0].embedding == [0.1, 0.2]


def test_validation_error_carries_the_param(client):
    with pytest.raises(openai_sdk.BadRequestError) as error:
        client.chat.completions.create(model="echo", messages=[])
    assert "messages" in str(error.value)


def test_unadvertised_tools_are_rejected(client):
    with pytest.raises(openai_sdk.APIStatusError) as error:
        client.chat.completions.create(
            model="echo",
            messages=[{"role": "user", "content": "hi"}],
            tools=[{
                "type": "function",
                "function": {"name": "lookup"},
            }],
        )
    assert error.value.status_code == 501
