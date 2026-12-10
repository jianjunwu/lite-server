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
import sys
import textwrap
import urllib.request

import pytest

openai_sdk = pytest.importorskip("openai")
from openai import OpenAI  # noqa: E402

from conftest import in_process_server, make_bound_file, wait_until  # noqa: E402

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
    bound_file = make_bound_file(directory)
    version_dir = directory / "model_repo" / "echo" / "1"
    version_dir.mkdir(parents=True)
    (version_dir / "model.py").write_text(MODEL_PY, encoding="utf-8")
    config = directory / "server.yaml"
    config.write_text(
        "\n".join(
            [
                "server:",
                "  http_port: 0",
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
    with in_process_server(
        bound_file,
        config=str(config),
        port=0,
        host="127.0.0.1",
        no_metrics=True,
        no_grpc=True,
        graceful_timeout=2.0,
        shutdown_stream_grace_ms=0,
        log_level="warn",
    ) as (bound, _thread):
        client = OpenAI(base_url=f"{bound.http_url}/v1", api_key="test")
        ready = wait_until(
            lambda: urllib.request.urlopen(
                f"{bound.http_url}/v2/health/ready", timeout=2
            ).status
            == 200
            and urllib.request.urlopen(
                f"{bound.http_url}/v2/models/echo/ready", timeout=2
            ).status
            == 200
        )
        if not ready:
            pytest.fail("server did not become ready with the OpenAI model loaded")
        yield client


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
