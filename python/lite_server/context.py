"""Request-scoped context types for lite-server.

``RequestMeta`` is the immutable wire-level metadata created once per
request at the Rust→Python boundary.  ``RequestContext`` is the mutable
per-request working context flowing through the inference pipeline::

    before_decode_request → decode_request → after_decode_request → predict
    → after_predict → encode_response → after_encode_response

Callback hooks and LitAPI stages share the same ``RequestContext``
contract.
"""

from __future__ import annotations

import contextvars
import re
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any, Callable, Iterator, Optional

from lite_server.exceptions import RequestCancelled
from lite_server.response import Response


class Headers:
    """Case-insensitive HTTP headers mapping.

    Header keys are normalized to lowercase on storage and lookup.
    Read-only: no public mutation API, safe to share across batch items.
    """

    __slots__ = ("_data",)

    def __init__(self, raw: dict[str, str] | None = None) -> None:
        self._data: dict[str, list[str]] = {}
        if raw:
            for k, v in raw.items():
                self._data.setdefault(k.lower(), []).append(v)

    def get(self, key: str, default: str | None = None) -> str | None:
        values = self._data.get(key.lower())
        return values[0] if values else default

    def getlist(self, key: str) -> list[str]:
        return list(self._data.get(key.lower(), []))

    def items(self) -> list[tuple[str, str]]:
        return [(k, v[0]) for k, v in self._data.items()]

    def keys(self) -> list[str]:
        return list(self._data.keys())

    def values(self) -> list[str]:
        return [v[0] for v in self._data.values()]

    def __contains__(self, key: str) -> bool:
        return key.lower() in self._data

    def __getitem__(self, key: str) -> str:
        values = self._data.get(key.lower())
        if values:
            return values[0]
        raise KeyError(key)

    def __repr__(self) -> str:
        return f"Headers({dict(self.items())!r})"


@dataclass(frozen=True, slots=True)
class RequestMeta:
    """Immutable HTTP request metadata from the wire.

    Created once per request at the Rust→Python boundary.  Frozen because
    batch items share a single instance — a per-item hook mutating it
    would corrupt its siblings' view (and tracing/logging/metrics).

    The freeze is shallow by design: field assignment is blocked, but
    values reachable through fields (e.g. the decoded ``ctx.request``
    payload) stay mutable.
    """

    route: str
    headers: Headers
    client_ip: str
    request_id: str
    timestamp_ns: int
    method: str = "POST"                  # HTTP method; POST for inference, from wire for endpoints
    query: dict[str, str] = field(default_factory=dict)  # URL query parameters (endpoints only)
    # Absolute per-request deadline as UNIX ns, or
    # None when there is no deadline. Carried from the Rust server (client
    # x-lite-timeout / grpc-timeout, else server.timeout fallback). Models may
    # check it cooperatively to stop at the deadline; the framework also checks
    # it in the streaming consume loop. None = unbounded (behavior unchanged).
    deadline_unix_ns: Optional[int] = None
    # Typed sequence affinity: the normalized sequence id from the wire meta
    # (HTTP x-sequence-id / KServe parameters.sequence_id / gRPC field), or
    # None when the request carries no sequence. Batch items get their own
    # meta, so one item's sequence never leaks into a batchmate's view.
    sequence_id: Optional[str] = None
    # Triton sequence-lifecycle markers from the KServe unary
    # parameters.sequence_start / sequence_end booleans. None = the request
    # is not a sequence boundary; an explicit False means not-a-boundary,
    # which differs from the marker being absent on the wire.
    sequence_start: Optional[bool] = None
    sequence_end: Optional[bool] = None

    def __post_init__(self) -> None:
        # Coerce a plain dict into the declared Headers type at the single
        # construction point. Production (_meta_from_proto) already passes
        # Headers; tests and user code that pass a raw dict otherwise get an
        # object missing Headers' read-only contract (case-insensitive get,
        # getlist) — and dict-only methods like setdefault appear to work in
        # tests while crashing in production.
        if isinstance(self.headers, dict):
            object.__setattr__(self, "headers", Headers(self.headers))


@dataclass(slots=True)
class RequestContext:
    """Per-request state flowing through the inference pipeline.

    One instance per request (per stream in streaming mode, per batch item
    in batch mode, per session in bidi mode, per sequence in CB mode).
    Hooks pass data between stages via :attr:`state` — never via ``self``
    attributes, which are shared across concurrent requests.
    """

    meta: RequestMeta
    request: Any = None  # raw payload (pre-decode)
    # Triton Binary Tensor Data Extension: input name -> binary tail
    # memoryview view (np.frombuffer accepts it directly, zero-copy); None
    # for non-Triton requests.
    binary_data: dict[str, memoryview] | None = None
    input: Any = None  # decode_request output
    output: Any = None  # predict output
    response: Any = None  # encode_response output
    state: dict[str, Any] = field(default_factory=dict)
    early: Response | None = None  # set → pipeline short-circuits
    server: Any = None  # ServerProxy for @route handlers; None for inference
    response_headers: dict[str, str] = field(default_factory=dict)  # merged into final response
    mode: str | None = None  # scenario: "unary"|"stream"|"bidi"|"decoupled"|"batch"|"cb"; None for @route
    stage: str | None = None  # current pipeline stage (decode_request/predict/batch_predict/encode_response); on_error reads it to see which stage raised
    stream_stats: dict[str, int] | None = None  # {chunks, bytes} for a uni-stream run; set by _consume_stream, read at on_stream_close
    error_overridden: bool = False  # on_error returned a custom Response → stream fallback close reason "error" (not "done")
    background: Any = None  # Response.background selected by finalize; run after the response is sent
    # Cooperative cancellation probe bound by the worker dispatch path. None
    # means the request is not cancellable (health probes, standalone runs).
    _cancel_check: Callable[[], bool] | None = field(default=None, repr=False)

    def respond(
        self,
        body: Any,
        *,
        status_code: int = 200,
        headers: dict[str, str] | None = None,
        media_type: str = "application/json",
    ) -> Response:
        """Short-circuit the pipeline with an immediate response.

        Later stages (decode/predict/encode) and the remaining hooks of
        earlier chains are skipped; *body* is serialized and sent with the
        given status and headers.  In ``after_encode_response`` this is also
        the way to attach custom headers to the final response — there every
        registered hook still runs (no stages follow, so responding is
        header-attach, not short-circuit)::

            def after_encode_response(self, ctx):
                return ctx.respond(
                    ctx.response,
                    headers={"X-Request-ID": ctx.meta.request_id},
                )
        """
        self.early = Response(
            content=body,
            status_code=status_code,
            headers=dict(headers or {}),
            media_type=media_type,
        )
        return self.early

    def deadline_remaining_ms(self) -> float | None:
        """Milliseconds until the per-request deadline; None when unbounded.

        Negative once the deadline has passed.  Derived from
        ``meta.deadline_unix_ns`` (absolute UNIX ns); a callback checks this
        cooperatively (e.g. in ``after_predict`` per chunk) to stop work before the
        server hard-closes the stream.
        """
        ns = self.meta.deadline_unix_ns
        if ns is None:
            return None
        return (ns - time.time_ns()) / 1_000_000.0

    def elapsed_ms(self) -> float:
        """Milliseconds since the request started (``meta.timestamp_ns``).

        Replaces hand-rolled ``start_ns`` bookkeeping in timing/audit hooks.
        """
        return (time.time_ns() - self.meta.timestamp_ns) / 1_000_000.0

    def cancelled(self) -> bool:
        """Whether the core has asked this request to stop cooperatively.

        Always False when no cancellation probe is bound. A synchronous model
        call already running is never interrupted; the flag is observed at the
        next pipeline stage boundary.
        """
        return self._cancel_check is not None and self._cancel_check()

    def raise_if_cancelled(self) -> None:
        """Raise :class:`RequestCancelled` when the request was cancelled.

        Called at stage boundaries by the pipeline; on_error is not invoked
        for cancellation.
        """
        if self.cancelled():
            raise RequestCancelled()


class CBSequence:
    """One active sequence in continuous batching.

    Element type of ``LitAPI.step``'s ``active_sequences`` argument.

    Attributes:
        uid: Unique request identifier.
        input: Output of ``decode_request`` for this sequence.
        output: Tokens generated so far (engine appends one per step).
        meta: Immutable request metadata (same object as ``ctx.meta``).
        ctx: The full RequestContext, for advanced use.

    ``state`` (property) is the sequence's per-request user state bag —
    the same dict as ``ctx.state``; ``prefill``/hooks may write it and
    ``step`` may read it.  ``prefilled`` is engine-internal; user code
    must not rely on it.
    """

    __slots__ = ("uid", "ctx", "input", "output", "meta", "prefilled")

    def __init__(self, uid: str, ctx: RequestContext):
        self.uid = uid
        self.ctx = ctx
        self.input = ctx.input
        self.output: list[Any] = []
        self.meta = ctx.meta
        self.prefilled = False

    @property
    def state(self) -> dict[str, Any]:
        return self.ctx.state


# ---------------------------------------------------------------------------
# Request correlation
# ---------------------------------------------------------------------------

# W3C traceparent: version-trace_id-parent_id-flags, all lower-case hex.
# The trace and parent ids must not be all zero (W3C invalid-context rule).
_TRACEPARENT_RE = re.compile(
    r"^[0-9a-f]{2}-([0-9a-f]{32})-([0-9a-f]{16})-[0-9a-f]{2}$"
)


@dataclass(frozen=True, slots=True)
class RequestSnapshot:
    """Immutable request identity bound for logging and outbound propagation.

    ``request_id`` is the wire request id. ``trace_id`` is the 32-hex trace
    id parsed from the inbound W3C ``traceparent`` (empty when absent or
    invalid). ``traceparent``/``tracestate`` carry the validated raw values so
    loopback HTTP calls can forward the same trace context; they stay ``None``
    when the inbound request carried none.
    """

    request_id: str = ""
    trace_id: str = ""
    traceparent: str | None = None
    tracestate: str | None = None


def parse_traceparent(value: str | None) -> str | None:
    """Return the 32-hex trace id from a valid W3C ``traceparent``, else None.

    Only the documented shape (``00-<32hex>-<16hex>-<flags>``) is accepted;
    malformed values and all-zero trace/parent ids are rejected, matching the
    Rust extractor's W3C validation.
    """
    if not value:
        return None
    match = _TRACEPARENT_RE.match(value.strip())
    if match is None:
        return None
    trace_id, parent_id = match.group(1), match.group(2)
    if trace_id == "0" * 32 or parent_id == "0" * 16:
        return None
    return trace_id


def request_snapshot(meta: RequestMeta | None) -> RequestSnapshot:
    """Build the immutable correlation snapshot for *meta*."""
    if meta is None:
        return RequestSnapshot()
    raw_traceparent = meta.headers.get("traceparent")
    trace_id = parse_traceparent(raw_traceparent)
    traceparent = raw_traceparent.strip() if trace_id is not None else None
    tracestate = meta.headers.get("tracestate") or None
    return RequestSnapshot(
        request_id=meta.request_id or "",
        trace_id=trace_id or "",
        traceparent=traceparent,
        tracestate=tracestate,
    )


# Context-local, so concurrent asyncio tasks/streams each see their own
# snapshot; ``request_context`` resets the token in ``finally`` so a finished
# request cannot leak into the next one on the same task/thread.
_current_request: contextvars.ContextVar[RequestSnapshot | None] = (
    contextvars.ContextVar("lite_server_current_request", default=None)
)


def bind_request(meta: RequestMeta | None) -> contextvars.Token:
    """Bind *meta*'s correlation snapshot in the current context.

    Returns the reset token; callers that do not use
    :func:`request_context` must pass it to :func:`reset_request` in a
    ``finally`` block.
    """
    return _current_request.set(request_snapshot(meta))


def reset_request(token: contextvars.Token) -> None:
    """Restore the context to its state before :func:`bind_request`."""
    _current_request.reset(token)


def current_request() -> RequestSnapshot | None:
    """The request snapshot bound in the current context, or None."""
    return _current_request.get()


@contextmanager
def request_context(meta: RequestMeta | None) -> Iterator[RequestSnapshot]:
    """Bind *meta* for the duration of the ``with`` block.

    The token reset in ``finally`` makes the scope safe for concurrent
    requests: each asyncio task has its own context, and a task spawned inside
    the block inherits a copy at creation.
    """
    token = bind_request(meta)
    try:
        yield current_request()  # type: ignore[misc]
    finally:
        reset_request(token)


# ---------------------------------------------------------------------------
# Route cancellation
# ---------------------------------------------------------------------------


class RouteCancelSignal:
    """One-way, thread-safe cancellation flag for a single route call.

    The route task sets this when the core cancels the request. A synchronous
    handler runs on an ``asyncio.to_thread`` worker, which copies the current
    contextvars, so the handler thread sees the same signal and can abort
    blocking loopback work that the outer task cancellation cannot reach.
    """

    __slots__ = ("_event",)

    def __init__(self) -> None:
        self._event = threading.Event()

    def cancel(self) -> None:
        self._event.set()

    def is_cancelled(self) -> bool:
        return self._event.is_set()


_route_cancel: contextvars.ContextVar[RouteCancelSignal | None] = (
    contextvars.ContextVar("lite_server_route_cancel", default=None)
)


def bind_route_cancel(signal: RouteCancelSignal) -> contextvars.Token:
    """Bind *signal* as the active route-cancel signal in this context."""
    return _route_cancel.set(signal)


def reset_route_cancel(token: contextvars.Token) -> None:
    """Restore the context to its state before :func:`bind_route_cancel`."""
    _route_cancel.reset(token)


def current_route_cancel() -> RouteCancelSignal | None:
    """The route-cancel signal bound in the current context, or None."""
    return _route_cancel.get()


@contextmanager
def route_cancel_scope(signal: RouteCancelSignal) -> Iterator[RouteCancelSignal]:
    """Bind *signal* for the duration of the ``with`` block.

    The reset in ``finally`` only affects the task's own context; an executor
    thread that copied the context keeps its own reference.
    """
    token = bind_route_cancel(signal)
    try:
        yield signal
    finally:
        reset_route_cancel(token)
