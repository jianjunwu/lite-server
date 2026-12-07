"""Typed OpenAI chat model: /v1/chat/completions without a translation helper.

Implements ChatAPI so the server owns validation, SSE framing, usage, and error
envelopes; the model only maps typed messages to typed responses.
"""

import time
import uuid

from lite_server import (
    ChatAPI,
    ChatChoice,
    ChatChunk,
    ChatChunkChoice,
    ChatDelta,
    ChatMessage,
    ChatResponse,
    ChatUsage,
    LitAPI,
)


def _new_id() -> str:
    return f"chatcmpl-{uuid.uuid4().hex[:24]}"


def _prompt(request) -> str:
    return request.messages[-1].content if request.messages else ""


class TypedChat(ChatAPI, LitAPI):
    async def chat(self, request, ctx=None):
        reply = f"typed chat echo: {_prompt(request)}"
        return ChatResponse(
            id=_new_id(),
            created=int(time.time()),
            model=request.model,
            choices=[
                ChatChoice(
                    index=0,
                    message=ChatMessage(role="assistant", content=reply),
                    finish_reason="stop",
                )
            ],
            usage=ChatUsage.of(prompt=1, completion=1),
        )

    async def chat_stream(self, request, ctx=None):
        ident = _new_id()
        created = int(time.time())
        yield ChatChunk(
            id=ident,
            created=created,
            model=request.model,
            choices=[
                ChatChunkChoice(
                    index=0, delta=ChatDelta(role="assistant", content="")
                )
            ],
        )
        for word in _prompt(request).split():
            yield ChatChunk(
                id=ident,
                created=created,
                model=request.model,
                choices=[ChatChunkChoice(index=0, delta=ChatDelta(content=word + " "))],
            )
        yield ChatChunk(
            id=ident,
            created=created,
            model=request.model,
            choices=[
                ChatChunkChoice(index=0, delta=ChatDelta(), finish_reason="stop")
            ],
        )
        if request.stream_options.get("include_usage"):
            yield ChatChunk(
                id=ident,
                created=created,
                model=request.model,
                usage=ChatUsage.of(prompt=1, completion=1),
            )
