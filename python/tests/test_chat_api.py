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


class StreamingChatModel(ChatAPI, LitAPI):
    async def chat_stream(self, request, ctx=None):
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
    # Only the overridden method is claimed: a unary-only model must not
    # advertise streaming it cannot serve.
    assert chat["stream"] is False
    assert chat["usage_reporting"] is True
    assert chat["tools"] is True
    assert chat["structured_outputs"] is False
    assert chat["completions"] is False

    stream = openai_capabilities(StreamingChatModel())
    assert stream["chat"] is False
    assert stream["stream"] is True
    assert stream["usage_reporting"] is True


def test_response_and_chunk_serialize_the_openai_shape():
    from lite_server.chat import ChatChoice, ChatResponse

    response = ChatResponse(
        id="chatcmpl-1",
        created=7,
        model="echo",
        choices=[
            ChatChoice(
                index=0,
                message=ChatMessage(role="assistant", content="ok"),
                finish_reason="stop",
            )
        ],
        usage=ChatUsage.of(2, 3),
    )
    wire = response.to_wire()
    assert wire["object"] == "chat.completion"
    assert wire["choices"][0]["message"] == {"role": "assistant", "content": "ok"}
    assert wire["choices"][0]["finish_reason"] == "stop"
    assert wire["usage"]["total_tokens"] == 5

    chunk = ChatChunk(
        id="chatcmpl-1",
        created=7,
        model="echo",
        choices=[ChatChunkChoice(index=0, delta=ChatDelta(content="ok"))],
    )
    assert chunk.to_wire()["object"] == "chat.completion.chunk"
    assert chunk.to_wire()["choices"][0]["delta"] == {"content": "ok"}

    tool_calls = [{
        "id": "call_1",
        "type": "function",
        "function": {"name": "lookup", "arguments": "{}"},
    }]
    tool_response = ChatResponse(
        id="chatcmpl-2",
        created=8,
        model="echo",
        choices=[ChatChoice(
            index=0,
            message=ChatMessage(
                role="assistant", content=None, tool_calls=tool_calls
            ),
            finish_reason="tool_calls",
        )],
    )
    assert (
        tool_response.to_wire()["choices"][0]["message"]["tool_calls"]
        == tool_calls
    )

    tool_chunk = ChatChunk(
        id="chatcmpl-2",
        created=8,
        model="echo",
        choices=[ChatChunkChoice(
            index=0,
            delta=ChatDelta(tool_calls=[{"index": 0, "function": {"arguments": "{}"}}]),
        )],
    )
    assert (
        tool_chunk.to_wire()["choices"][0]["delta"]["tool_calls"]
        == [{"index": 0, "function": {"arguments": "{}"}}]
    )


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
