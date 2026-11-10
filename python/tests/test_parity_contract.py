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
