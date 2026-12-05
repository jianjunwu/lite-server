"""Python side of the worker parity contract suite.

Loads the shared fixtures under ``tests/parity/fixtures`` and checks that the
Python typed contract serializes the same normalized wire body the Rust codec
and the fixture expect. The fixture is the only source of expected output.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from lite_server.chat import (
    ChatChoice,
    ChatChunk,
    ChatChunkChoice,
    ChatDelta,
    ChatMessage,
    ChatResponse,
    ChatUsage,
    CompletionChoice,
    CompletionResponse,
    EmbeddingObject,
    EmbeddingResponse,
    EmbeddingUsage,
)
from lite_server.pipeline import serialize_body
from lite_server.response import (
    HTMLResponse,
    PlainTextResponse,
    RedirectResponse,
    encode_tensor,
)

FIXTURE_DIR = Path(__file__).resolve().parents[2] / "tests" / "parity" / "fixtures"
OPENAI_CAPABILITIES = {
    "OPENAI.CHAT",
    "OPENAI.STREAM",
    "OPENAI.COMPLETIONS",
    "OPENAI.EMBEDDINGS",
}


def _strip(value, fields):
    if isinstance(value, dict):
        return {
            key: _strip(item, fields)
            for key, item in value.items()
            if key not in fields
        }
    if isinstance(value, list):
        return [_strip(item, fields) for item in value]
    return value


def _chat_response(fixture: dict) -> ChatResponse:
    body = fixture["expect"]["body"]
    choices = []
    for choice in body.get("choices", []):
        message = choice["message"]
        choices.append(
            ChatChoice(
                index=choice["index"],
                message=ChatMessage(
                    role=message["role"],
                    content=message.get("content"),
                    name=message.get("name"),
                    tool_calls=message.get("tool_calls"),
                    tool_call_id=message.get("tool_call_id"),
                ),
                finish_reason=choice.get("finish_reason"),
                logprobs=choice.get("logprobs"),
            )
        )
    usage = body.get("usage")
    return ChatResponse(
        id="chatcmpl-fixture",
        created=0,
        model=body["model"],
        choices=choices,
        usage=ChatUsage(**usage) if usage else None,
    )


def _completion_response(fixture: dict) -> CompletionResponse:
    body = fixture["expect"]["body"]
    choices = [
        CompletionChoice(
            index=choice["index"],
            text=choice["text"],
            finish_reason=choice.get("finish_reason"),
            logprobs=choice.get("logprobs"),
        )
        for choice in body.get("choices", [])
    ]
    usage = body.get("usage")
    return CompletionResponse(
        id="cmpl-fixture",
        created=0,
        model=body["model"],
        choices=choices,
        usage=ChatUsage(**usage) if usage else None,
    )


def _embedding_response(fixture: dict) -> EmbeddingResponse:
    body = fixture["expect"]["body"]
    usage = body.get("usage")
    return EmbeddingResponse(
        model=body["model"],
        data=[
            EmbeddingObject(index=item["index"], embedding=item["embedding"])
            for item in body.get("data", [])
        ],
        usage=EmbeddingUsage(**usage) if usage else None,
    )


def _fixtures():
    for path in sorted(FIXTURE_DIR.glob("*.json")):
        yield json.loads(path.read_text(encoding="utf-8"))


def _chat_stream(fixture: dict) -> list[ChatChunk]:
    model = fixture["request"]["body"]["model"]
    chunks = []
    for frame in fixture["expect"]["frames"]:
        if "kind" in frame:
            continue
        choices = [
            ChatChunkChoice(
                index=choice["index"],
                delta=ChatDelta(
                    role=choice["delta"].get("role"),
                    content=choice["delta"].get("content"),
                    tool_calls=choice["delta"].get("tool_calls"),
                ),
                finish_reason=choice.get("finish_reason"),
                logprobs=choice.get("logprobs"),
            )
            for choice in frame.get("choices", [])
        ]
        chunks.append(
            ChatChunk(
                id="chatcmpl-fixture",
                created=0,
                model=model,
                choices=choices,
            )
        )
    return chunks


@pytest.mark.parametrize(
    "fixture",
    [fixture for fixture in _fixtures() if fixture["capability"] in OPENAI_CAPABILITIES],
    ids=lambda fixture: fixture["id"],
)
def test_python_typed_contract_matches_the_fixture(fixture):
    capability = fixture["capability"]
    fields = set(fixture.get("normalize", []))
    if capability == "OPENAI.STREAM":
        wire = [_strip(chunk.to_wire(), fields) for chunk in _chat_stream(fixture)]
        expected = [
            _strip(frame, fields)
            for frame in fixture["expect"]["frames"]
            if "kind" not in frame
        ]
        assert wire == expected
        return
    if capability == "OPENAI.CHAT":
        wire = _chat_response(fixture).to_wire()
        expected = fixture["expect"]["body"]
    elif capability == "OPENAI.COMPLETIONS":
        wire = _completion_response(fixture).to_wire()
        expected = fixture["expect"]["body"]
    else:
        wire = _embedding_response(fixture).to_wire()
        expected = fixture["expect"]["body"]

    assert _strip(wire, fields) == _strip(expected, fields)


# ---------------------------------------------------------------------------
# Response helpers / raw tensor fixtures: the Python helper output must match
# the same fixture the C4 e2e compares both runtimes against.
# ---------------------------------------------------------------------------

RESPONSE_WIRE_CAPABILITIES = {"response_helpers", "tensor_raw"}


def _python_helper_response(body: dict):
    """Build the Python helper response for a fixture request body, mirroring
    the echo model's encode_response branches."""
    kind = body.get("respond")
    if kind == "text":
        return PlainTextResponse(body.get("content", ""))
    if kind == "html":
        return HTMLResponse(body.get("content", ""))
    if kind == "redirect":
        return RedirectResponse(body["location"], status_code=body.get("status", 302))
    spec = body.get("tensor")
    if spec is not None:
        np = pytest.importorskip("numpy")
        arr = np.frombuffer(bytes(spec["bytes"]), dtype=np.dtype(spec["dtype"])).reshape(
            spec["shape"]
        )
        return encode_tensor(arr)
    raise AssertionError(f"fixture body has no helper probe: {body}")


@pytest.mark.parametrize(
    "fixture",
    [fixture for fixture in _fixtures() if fixture["capability"] in RESPONSE_WIRE_CAPABILITIES],
    ids=lambda fixture: fixture["id"],
)
def test_python_response_helpers_match_the_fixture(fixture):
    for case in fixture["cases"]:
        response = _python_helper_response(case["request"]["body"])
        expect = case["expect"]
        assert response.status_code == expect["status"], case["name"]
        wire_headers = dict(response.headers)
        wire_headers["content-type"] = response.media_type
        for header, expected in expect["headers"].items():
            assert wire_headers.get(header) == expected, f"{case['name']} header {header}"
        body = serialize_body(response.content)
        if "body_text" in expect:
            expected_body = expect["body_text"].encode()
        else:
            expected_body = bytes(expect["body_bytes"])
        assert body == expected_body, f"{case['name']} body"
