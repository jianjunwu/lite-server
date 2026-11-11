"""OpenAI-compatible worker translation helpers (deprecated).

.. deprecated::
   Implement ``ChatAPI`` / ``CompletionAPI`` / ``EmbeddingAPI`` from
   ``lite_server`` instead. The typed API receives typed requests and returns
   typed responses, while the server owns validation, SSE framing, usage
   accounting, and error envelopes. These helpers remain for models that have
   not migrated, but they receive no new fields and emit a DeprecationWarning.

The translation happens on the worker side: mapping chat messages to tensors is
model semantics, which the server cannot translate generically. The server
thin-forwards ``/v1`` (it parses only ``model``/``stream`` for routing and SSE
framing), and these pure functions mirror ``helpers/kserve.py``.

Usage pattern (worker side)::

    from lite_server.helpers.openai import (
        parse_chat_request, build_chat_response, build_chat_chunk)

    class ChatModel(LitAPI):
        def decode_request(self, request):
            return parse_chat_request(request)      # {messages, model, stream, ...}

        def predict(self, x, ctx):                   # stream: false
            reply = generate(x["messages"])
            return build_chat_response(reply, model=x["model"],
                                       request_id=ctx.meta.request_id)

        async def stream_predict(self, x, ctx):      # stream: true
            for token in generate_stream(x["messages"]):
                yield build_chat_chunk(token, model=x["model"])
"""

from __future__ import annotations

import time
import uuid
import warnings

from lite_server.exceptions import HTTPException

warnings.warn(
    "lite_server.helpers.openai is deprecated; implement ChatAPI/"
    "CompletionAPI/EmbeddingAPI from lite_server instead",
    DeprecationWarning,
    stacklevel=1,
)


def _request_id(request_id: str | None) -> str:
    return request_id or _new_id()


def _new_id() -> str:
    return f"chatcmpl-{uuid.uuid4().hex[:24]}"


# Every chunk of one stream must carry the same `id` — clients key stream
# assembly and message identity on it. `build_chat_chunk` is called once per
# token with nowhere to hold that id, so the fallback (no `request_id`) is
# minted once per model and reused. Pass `request_id` (e.g.
# `ctx.meta.request_id`) when concurrent completions of one model must stay
# distinguishable.
_chunk_ids: dict[str, str] = {}


def _chunk_id(request_id: str | None, model: str) -> str:
    if request_id:
        return request_id
    return _chunk_ids.setdefault(model, _new_id())


def parse_chat_request(request: dict) -> dict:
    """解析 `/v1/chat/completions` 请求体 → 规范化 dict。

    返回 `{model, messages, stream, temperature?, max_tokens?, ...}`(原样
    透传其他字段,模型语义归模型)。缺 `messages` 或非列表 → 400。
    """
    if not isinstance(request, dict):
        raise HTTPException(
            400, "request body must be a JSON object",
            error_type="invalid_request_error", code="invalid_request_error",
        )
    messages = request.get("messages")
    if not isinstance(messages, list):
        raise HTTPException(
            400, "messages must be a list of chat messages",
            error_type="invalid_request_error", code="invalid_request_error",
        )
    out = dict(request)
    out["messages"] = messages
    out.setdefault("stream", False)
    return out


def build_chat_response(
    content: str,
    *,
    model: str,
    request_id: str | None = None,
    finish_reason: str = "stop",
) -> dict:
    """unary chat 响应:`chat.completion` 形状。"""
    return {
        "id": _request_id(request_id),
        "object": "chat.completion",
        "created": int(time.time()),
        "model": model,
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": content},
            "finish_reason": finish_reason,
        }],
    }


def build_chat_chunk(
    delta: str,
    *,
    model: str,
    request_id: str | None = None,
    finish_reason: str | None = None,
) -> dict:
    """SSE chunk:`chat.completion.chunk` 形状(`data: {json}` 逐 chunk,
    server 追加 `data: [DONE]`)。同一条流的每个 chunk 共享 `id`。"""
    return {
        "id": _chunk_id(request_id, model),
        "object": "chat.completion.chunk",
        "created": int(time.time()),
        "model": model,
        "choices": [{
            "index": 0,
            "delta": {"content": delta},
            "finish_reason": finish_reason,
        }],
    }


def build_completions_response(
    text: str,
    *,
    model: str,
    request_id: str | None = None,
    finish_reason: str = "stop",
) -> dict:
    """`/v1/completions` unary 响应:`text_completion` 形状。"""
    return {
        "id": _request_id(request_id),
        "object": "text_completion",
        "created": int(time.time()),
        "model": model,
        "choices": [{
            "index": 0,
            "text": text,
            "finish_reason": finish_reason,
        }],
    }


def build_embeddings_response(
    embedding,
    *,
    model: str,
    request_id: str | None = None,
) -> dict:
    """`/v1/embeddings` 响应:`{object: list, data: [{object: embedding, ...}],
    model}` 形状。`embedding` 接受 list 或 numpy 数组。"""
    if hasattr(embedding, "tolist"):
        embedding = embedding.tolist()
    return {
        "object": "list",
        "data": [{
            "object": "embedding",
            "index": 0,
            "embedding": embedding,
        }],
        "model": model,
        "usage": {
            "prompt_tokens": 0,
            "total_tokens": 0,
        },
        **({"id": request_id} if request_id else {}),
    }
