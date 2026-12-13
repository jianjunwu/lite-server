"""Typed OpenAI chat contract for model authors.

The server owns the OpenAI wire shape (validation, SSE framing, ``[DONE]``,
usage formatting, error envelopes). A model that opts into the first-class
OpenAI surface implements :class:`ChatAPI` and receives these typed values
instead of hand-building response dicts.

Models that do not implement :class:`ChatAPI` keep the legacy
``helpers/openai.py`` translation. The worker advertises ``openai.chat`` only
when the model actually overrides one of the methods, so the capability cannot
claim more than the code does.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, AsyncIterator, ClassVar, Iterable

from lite_server.context import RequestContext


@dataclass(slots=True)
class ChatMessage:
    """One message in a chat request or response."""

    role: str
    content: Any = None
    name: str | None = None
    tool_calls: list[dict[str, Any]] | None = None
    tool_call_id: str | None = None

    @classmethod
    def from_wire(cls, value: dict[str, Any]) -> "ChatMessage":
        return cls(
            role=value.get("role", "user"),
            content=value.get("content"),
            name=value.get("name"),
            tool_calls=value.get("tool_calls"),
            tool_call_id=value.get("tool_call_id"),
        )

    def to_wire(self) -> dict[str, Any]:
        wire: dict[str, Any] = {"role": self.role, "content": self.content}
        if self.name is not None:
            wire["name"] = self.name
        if self.tool_calls is not None:
            wire["tool_calls"] = self.tool_calls
        if self.tool_call_id is not None:
            wire["tool_call_id"] = self.tool_call_id
        return wire


@dataclass(slots=True)
class ChatUsage:
    """Token accounting reported by the backend (never fabricated).

    Providers extend usage with detail maps such as ``prompt_tokens_details``
    and ``completion_tokens_details``; those ride :attr:`extra` so the typed
    stream does not drop them.
    """

    prompt_tokens: int
    completion_tokens: int
    total_tokens: int
    extra: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def of(cls, prompt: int, completion: int) -> "ChatUsage":
        return cls(prompt_tokens=prompt, completion_tokens=completion,
                   total_tokens=prompt + completion)

    @classmethod
    def from_wire(cls, value: dict[str, Any]) -> "ChatUsage":
        known = {"prompt_tokens", "completion_tokens", "total_tokens"}
        return cls(
            prompt_tokens=value.get("prompt_tokens", 0),
            completion_tokens=value.get("completion_tokens", 0),
            total_tokens=value.get("total_tokens", 0),
            extra={k: v for k, v in value.items() if k not in known},
        )

    def to_wire(self) -> dict[str, Any]:
        wire: dict[str, Any] = {
            "prompt_tokens": self.prompt_tokens,
            "completion_tokens": self.completion_tokens,
            "total_tokens": self.total_tokens,
        }
        wire.update(self.extra)
        return wire


@dataclass(slots=True)
class ChatRequest:
    """A chat completion request after server-side validation.

    ``model``, ``messages``, ``stream``, ``stream_options``, and the sampling
    knobs are typed; everything else the model may care about (``tools``,
    ``response_format``, ``logprobs``, ...) rides :attr:`extra` unchanged.
    """

    model: str
    messages: list[ChatMessage]
    stream: bool = False
    stream_options: dict[str, Any] = field(default_factory=dict)
    temperature: float | None = None
    top_p: float | None = None
    max_tokens: int | None = None
    stop: str | list[str] | None = None
    seed: int | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_wire(cls, value: dict[str, Any]) -> "ChatRequest":
        known = {
            "model",
            "messages",
            "stream",
            "stream_options",
            "temperature",
            "top_p",
            "max_tokens",
            "max_completion_tokens",
            "stop",
            "seed",
        }
        max_tokens = value.get("max_tokens", value.get("max_completion_tokens"))
        return cls(
            model=value.get("model", ""),
            messages=[ChatMessage.from_wire(m) for m in value.get("messages", [])],
            stream=bool(value.get("stream", False)),
            stream_options=value.get("stream_options") or {},
            temperature=value.get("temperature"),
            top_p=value.get("top_p"),
            max_tokens=max_tokens,
            stop=value.get("stop"),
            seed=value.get("seed"),
            extra={k: v for k, v in value.items() if k not in known},
        )


@dataclass(slots=True)
class ChatChoice:
    index: int
    message: ChatMessage
    finish_reason: str | None = None
    logprobs: Any = None

    def to_wire(self) -> dict[str, Any]:
        wire: dict[str, Any] = {
            "index": self.index,
            "message": self.message.to_wire(),
            "finish_reason": self.finish_reason,
        }
        if self.logprobs is not None:
            wire["logprobs"] = self.logprobs
        return wire


@dataclass(slots=True)
class ChatResponse:
    """One complete chat completion. ``id``/``created`` are assigned by the
    backend so a streamed and a unary response share the same identity."""

    id: str
    created: int
    model: str
    choices: list[ChatChoice]
    usage: ChatUsage | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    def to_wire(self) -> dict[str, Any]:
        wire: dict[str, Any] = {
            "id": self.id,
            "object": "chat.completion",
            "created": self.created,
            "model": self.model,
            "choices": [choice.to_wire() for choice in self.choices],
        }
        if self.usage is not None:
            wire["usage"] = self.usage.to_wire()
        wire.update(self.extra)
        return wire


@dataclass(slots=True)
class ChatDelta:
    """Incremental content of one streamed chunk.

    Providers add delta fields the base contract does not type
    (``reasoning_content``, ``refusal``, ``audio``, ...); those ride
    :attr:`extra` so a typed stream keeps them instead of dropping them.
    """

    role: str | None = None
    content: str | None = None
    tool_calls: list[dict[str, Any]] | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_wire(cls, value: dict[str, Any]) -> "ChatDelta":
        known = {"role", "content", "tool_calls"}
        return cls(
            role=value.get("role"),
            content=value.get("content"),
            tool_calls=value.get("tool_calls"),
            extra={k: v for k, v in value.items() if k not in known},
        )

    def to_wire(self) -> dict[str, Any]:
        wire: dict[str, Any] = {}
        if self.role is not None:
            wire["role"] = self.role
        if self.content is not None:
            wire["content"] = self.content
        if self.tool_calls is not None:
            wire["tool_calls"] = self.tool_calls
        wire.update(self.extra)
        return wire


@dataclass(slots=True)
class ChatChunkChoice:
    index: int
    delta: ChatDelta
    finish_reason: str | None = None
    logprobs: Any = None
    extra: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_wire(cls, value: dict[str, Any]) -> "ChatChunkChoice":
        known = {"index", "delta", "finish_reason", "logprobs"}
        return cls(
            index=value.get("index", 0),
            delta=ChatDelta.from_wire(value.get("delta") or {}),
            finish_reason=value.get("finish_reason"),
            logprobs=value.get("logprobs"),
            extra={k: v for k, v in value.items() if k not in known},
        )

    def to_wire(self) -> dict[str, Any]:
        wire: dict[str, Any] = {
            "index": self.index,
            "delta": self.delta.to_wire(),
        }
        if self.finish_reason is not None:
            wire["finish_reason"] = self.finish_reason
        if self.logprobs is not None:
            wire["logprobs"] = self.logprobs
        wire.update(self.extra)
        return wire


@dataclass(slots=True)
class ChatChunk:
    """One SSE chunk of a streamed completion.

    ``usage`` is set on the final usage-only chunk when the request asked for
    ``stream_options.include_usage``.
    """

    id: str
    created: int
    model: str
    choices: list[ChatChunkChoice] = field(default_factory=list)
    usage: ChatUsage | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_wire(cls, value: dict[str, Any]) -> "ChatChunk":
        known = {"id", "object", "created", "model", "choices", "usage"}
        usage = value.get("usage")
        return cls(
            id=value.get("id", ""),
            created=value.get("created", 0),
            model=value.get("model", ""),
            choices=[
                ChatChunkChoice.from_wire(choice)
                for choice in value.get("choices") or []
            ],
            usage=ChatUsage.from_wire(usage) if usage is not None else None,
            extra={k: v for k, v in value.items() if k not in known},
        )

    def to_wire(self) -> dict[str, Any]:
        wire: dict[str, Any] = {
            "id": self.id,
            "object": "chat.completion.chunk",
            "created": self.created,
            "model": self.model,
            "choices": [choice.to_wire() for choice in self.choices],
        }
        if self.usage is not None:
            wire["usage"] = self.usage.to_wire()
        wire.update(self.extra)
        return wire


@dataclass(slots=True)
class CompletionRequest:
    """A validated ``/v1/completions`` request."""

    model: str
    prompt: Any
    stream: bool = False
    stream_options: dict[str, Any] = field(default_factory=dict)
    max_tokens: int | None = None
    temperature: float | None = None
    top_p: float | None = None
    stop: Any = None
    seed: int | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_wire(cls, value: dict[str, Any]) -> "CompletionRequest":
        known = {
            "model",
            "prompt",
            "stream",
            "stream_options",
            "max_tokens",
            "temperature",
            "top_p",
            "stop",
            "seed",
        }
        return cls(
            model=value.get("model", ""),
            prompt=value.get("prompt"),
            stream=bool(value.get("stream", False)),
            stream_options=value.get("stream_options") or {},
            max_tokens=value.get("max_tokens"),
            temperature=value.get("temperature"),
            top_p=value.get("top_p"),
            stop=value.get("stop"),
            seed=value.get("seed"),
            extra={k: v for k, v in value.items() if k not in known},
        )


@dataclass(slots=True)
class CompletionChoice:
    index: int
    text: str
    finish_reason: str | None = None
    logprobs: Any = None

    def to_wire(self) -> dict[str, Any]:
        wire: dict[str, Any] = {
            "index": self.index,
            "text": self.text,
        }
        if self.finish_reason is not None:
            wire["finish_reason"] = self.finish_reason
        if self.logprobs is not None:
            wire["logprobs"] = self.logprobs
        return wire


@dataclass(slots=True)
class CompletionResponse:
    id: str
    created: int
    model: str
    choices: list[CompletionChoice]
    usage: ChatUsage | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    def to_wire(self) -> dict[str, Any]:
        wire: dict[str, Any] = {
            "id": self.id,
            "object": "text_completion",
            "created": self.created,
            "model": self.model,
            "choices": [choice.to_wire() for choice in self.choices],
        }
        if self.usage is not None:
            wire["usage"] = self.usage.to_wire()
        wire.update(self.extra)
        return wire


@dataclass(slots=True)
class CompletionChunk:
    id: str
    created: int
    model: str
    choices: list[CompletionChoice] = field(default_factory=list)
    usage: ChatUsage | None = None

    def to_wire(self) -> dict[str, Any]:
        wire: dict[str, Any] = {
            "id": self.id,
            "object": "text_completion",
            "created": self.created,
            "model": self.model,
            "choices": [choice.to_wire() for choice in self.choices],
        }
        if self.usage is not None:
            wire["usage"] = self.usage.to_wire()
        return wire


@dataclass(slots=True)
class EmbeddingUsage:
    prompt_tokens: int
    total_tokens: int

    def to_wire(self) -> dict[str, int]:
        return {
            "prompt_tokens": self.prompt_tokens,
            "total_tokens": self.total_tokens,
        }


@dataclass(slots=True)
class EmbeddingRequest:
    """A validated ``/v1/embeddings`` request."""

    model: str
    input: Any
    extra: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_wire(cls, value: dict[str, Any]) -> "EmbeddingRequest":
        return cls(
            model=value.get("model", ""),
            input=value.get("input"),
            extra={
                k: v for k, v in value.items() if k not in {"model", "input"}
            },
        )


@dataclass(slots=True)
class EmbeddingObject:
    index: int
    embedding: Any

    def to_wire(self) -> dict[str, Any]:
        embedding = self.embedding
        if hasattr(embedding, "tolist"):
            embedding = embedding.tolist()
        return {"object": "embedding", "index": self.index, "embedding": embedding}


@dataclass(slots=True)
class EmbeddingResponse:
    model: str
    data: list[EmbeddingObject]
    usage: EmbeddingUsage | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    def to_wire(self) -> dict[str, Any]:
        wire: dict[str, Any] = {
            "object": "list",
            "data": [item.to_wire() for item in self.data],
            "model": self.model,
        }
        if self.usage is not None:
            wire["usage"] = self.usage.to_wire()
        wire.update(self.extra)
        return wire


class ChatAPI:
    """Optional mixin for models that implement the first-class OpenAI path.

    Both methods receive the typed request plus the ordinary request context
    (deadline, cancellation, logger). Implement at least one:

    - :meth:`chat` for unary completions;
    - :meth:`chat_stream` for SSE completions.

    A model MAY also inherit ``LitAPI`` and implement other inference methods;
    the worker advertises ``openai.chat`` only for the methods it overrides.
    """

    # Sub-capabilities beyond chat/stream/usage that this model supports.
    # They default to off: a model that parses tools or enforces a JSON schema
    # must say so, so the handshake cannot overstate what it handles.
    CHAT_CAPABILITIES: ClassVar[dict[str, bool]] = {
        "completions": False,
        "embeddings": False,
        "tools": False,
        "structured_outputs": False,
        "logprobs": False,
    }

    async def chat(
        self,
        request: ChatRequest,
        ctx: RequestContext | None = None,
    ) -> ChatResponse:
        raise NotImplementedError("chat is not implemented by this model")

    def chat_stream(
        self,
        request: ChatRequest,
        ctx: RequestContext | None = None,
    ) -> AsyncIterator[ChatChunk]:
        raise NotImplementedError("chat_stream is not implemented by this model")


class CompletionAPI:
    """Optional mixin for models that implement ``/v1/completions``."""

    async def completion(
        self,
        request: CompletionRequest,
        ctx: RequestContext | None = None,
    ) -> CompletionResponse:
        raise NotImplementedError("completion is not implemented by this model")

    def completion_stream(
        self,
        request: CompletionRequest,
        ctx: RequestContext | None = None,
    ) -> AsyncIterator[CompletionChunk]:
        raise NotImplementedError("completion_stream is not implemented by this model")


class EmbeddingAPI:
    """Optional mixin for models that implement ``/v1/embeddings``."""

    async def embeddings(
        self,
        request: EmbeddingRequest,
        ctx: RequestContext | None = None,
    ) -> EmbeddingResponse:
        raise NotImplementedError("embeddings is not implemented by this model")


def _overrides(lit_api: object, method: str, base: type = ChatAPI) -> bool:
    """Whether ``lit_api``'s class overrides ``method`` past ``base``.

    Mirrors ``pipeline._overrides`` without importing the pipeline: walk the
    MRO until the mixin that declares the stub and look for the method.
    """
    for klass in type(lit_api).__mro__:
        if klass is base:
            return False
        if method in klass.__dict__:
            return True
    return False


def implements_chat(lit_api: object) -> bool:
    """Whether ``lit_api`` overrides either chat method."""
    return _overrides(lit_api, "chat") or _overrides(lit_api, "chat_stream")


def as_wire_messages(messages: Iterable[ChatMessage]) -> list[dict[str, Any]]:
    """Serialize messages back to the OpenAI wire shape."""
    return [message.to_wire() for message in messages]


def _declared_capabilities(lit_api: object) -> dict[str, bool]:
    """The model's own ``CHAT_CAPABILITIES`` declaration.

    The mixins carry an all-off default; walking past them avoids reading that
    default as an explicit "off" that would override a derived, implemented
    surface.
    """
    for klass in type(lit_api).__mro__:
        if klass in (ChatAPI, CompletionAPI, EmbeddingAPI):
            break
        if "CHAT_CAPABILITIES" in klass.__dict__:
            return klass.__dict__["CHAT_CAPABILITIES"]
    return {}


def openai_capabilities(lit_api: object) -> dict[str, bool]:
    """Derive the handshake's ``openai`` block from the model's surface.

    The block claims only what the model implements plus what it explicitly
    declares in :attr:`ChatAPI.CHAT_CAPABILITIES`. A model without chat keeps
    every flag off; the legacy ``helpers/openai.py`` path still serves it.
    """
    flags = {
        "chat": False,
        "completions": False,
        "embeddings": False,
        "stream": False,
        "tools": False,
        "structured_outputs": False,
        "logprobs": False,
        "usage_reporting": False,
    }
    chat = _overrides(lit_api, "chat")
    chat_stream = _overrides(lit_api, "chat_stream")
    completion = _overrides(lit_api, "completion", CompletionAPI)
    completion_stream = _overrides(lit_api, "completion_stream", CompletionAPI)
    embeddings = _overrides(lit_api, "embeddings", EmbeddingAPI)
    if not (chat or chat_stream or completion or completion_stream or embeddings):
        return flags
    # Claim only the methods the model actually overrides. Generation surfaces
    # report token counts, so any of them requires usage_reporting.
    flags.update({
        "chat": chat,
        "stream": chat_stream,
        "completions": completion or completion_stream,
        "embeddings": embeddings,
        "usage_reporting": chat or chat_stream or completion or completion_stream,
    })
    declared = _declared_capabilities(lit_api)
    for name in flags:
        if name in declared:
            flags[name] = bool(declared[name])
    return flags
