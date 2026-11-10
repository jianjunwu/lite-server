"""Typed chat contract for model authors."""

import pytest

from lite_server import ChatAPI, ChatMessage, ChatRequest, LitAPI
from lite_server.chat import (
    ChatChunk,
    ChatChunkChoice,
    ChatDelta,
    ChatUsage,
    as_wire_messages,
    implements_chat,
    openai_capabilities,
)


def test_chat_request_roundtrips_known_and_extra_fields():
    wire = {
        "model": "echo",
        "messages": [
            {"role": "system", "content": "be terse"},
            {"role": "user", "content": "hi", "name": "alice"},
        ],
        "stream": True,
        "stream_options": {"include_usage": True},
        "temperature": 0.2,
        "max_completion_tokens": 16,
        "stop": ["\n"],
        "tools": [{"type": "function", "function": {"name": "f"}}],
        "response_format": {"type": "json_object"},
    }

    request = ChatRequest.from_wire(wire)
    assert request.model == "echo"
    assert request.stream is True
    assert request.max_tokens == 16
    assert request.temperature == 0.2
    # Non-semantic fields reach the backend untouched.
    assert request.extra["tools"] == wire["tools"]
    assert request.extra["response_format"] == wire["response_format"]
    assert "tools" not in request.extra.get("messages", {})
    assert as_wire_messages(request.messages) == wire["messages"]


def test_chat_message_omits_unset_optional_fields():
    message = ChatMessage(role="assistant", content="ok")
    assert message.to_wire() == {"role": "assistant", "content": "ok"}


def test_usage_total_is_derived():
    usage = ChatUsage.of(3, 5)
    assert usage.to_wire() == {
        "prompt_tokens": 3,
        "completion_tokens": 5,
        "total_tokens": 8,
    }


class LegacyModel(LitAPI):
    async def predict(self, x):
        return x


class ChatModel(ChatAPI, LitAPI):
    CHAT_CAPABILITIES = {"tools": True}

    async def chat(self, request, ctx=None):
        return None


def test_implements_chat_only_counts_real_overrides():
    assert implements_chat(LegacyModel()) is False
    assert implements_chat(ChatModel()) is True
    # The base class stubs are not an implementation.
    assert implements_chat(ChatAPI()) is False


def test_capabilities_are_derived_not_unconditional():
    legacy = openai_capabilities(LegacyModel())
    assert not any(legacy.values()), legacy

    chat = openai_capabilities(ChatModel())
    assert chat["chat"] is True
    assert chat["stream"] is True
    assert chat["usage_reporting"] is True
    assert chat["tools"] is True
    assert chat["structured_outputs"] is False
    assert chat["completions"] is False


def test_chat_stubs_raise():
    api = ChatAPI()
    with pytest.raises(NotImplementedError):
        import asyncio

        asyncio.run(api.chat(ChatRequest(model="m", messages=[])))
    with pytest.raises(NotImplementedError):
        list(api.chat_stream(ChatRequest(model="m", messages=[])))


def test_chunk_types_default_to_empty_choices():
    chunk = ChatChunk(id="c1", created=1, model="m")
    assert chunk.choices == []
    assert chunk.usage is None
    chunk.choices.append(
        ChatChunkChoice(index=0, delta=ChatDelta(role="assistant", content="hi"))
    )
    assert chunk.choices[0].delta.content == "hi"
