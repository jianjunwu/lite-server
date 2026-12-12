"""Streaming responses (chunk sequences) and bidirectional sessions.

Split out of ``inference.py`` — pure move, no
behavior change. Public import paths through ``inference.py`` are preserved
via its bottom re-export block.
"""

import asyncio
import functools
import inspect
import logging
import time
from contextlib import nullcontext
from typing import Any, Callable

from lite_server import _json
from lite_server.api import LitAPI, _MetricScope, metric_scope
from lite_server.context import (
    Headers,
    RequestContext,
    RequestMeta,
    request_context,
)
from lite_server.exceptions import HTTPException
from lite_server.pipeline import (
    Pipeline,
    _is_json_content_type,
    collect_metrics,
    serialize_body,
    unwrap_response,
)
from lite_server.proto import Request, Response, StreamDone, StreamRequest, StreamResponse
from lite_server.response import _run_background_task
from lite_server.worker.common import (
    _format_exc_brief,
    _get_pipeline,
    _make_stream_chunk,
    _make_stream_done,
    _make_stream_error,
    _meta_from_proto,
    _parse_json_payload,
    _report_response_usage,
)

def _serialize_route_chunk(item) -> bytes:
    """One streamed item → wire bytes: bytes verbatim, str utf-8, else JSON."""
    return serialize_body(item)


def _scope_ctx(scope: "_MetricScope | None"):
    """Bind *scope* when the session carries one; otherwise a no-op.

    Sessions built by the open handler always have a scope. Doubles/tests
    that construct a session directly may not, and must keep the previous
    no-scope (instance fallback) behavior.
    """
    return metric_scope(scope) if scope is not None else nullcontext()


def _schedule_stream_close(awaitable, log: logging.Logger, stream_id: str,
                           label: str) -> None:
    """Run a close awaitable as a detached task and retrieve its exception.

    Retrieval matters: an unretrieved task exception logs the noisy
    "Task exception was never retrieved" at GC time and hides the real close
    failure.  Cancellation is expected (worker shutdown) and is not logged.
    """
    async def _run():
        await awaitable

    def _on_done(t: "asyncio.Task") -> None:
        if t.cancelled():
            return
        exc = t.exception()
        if exc is not None:
            log.warning("stream %s source %s failed: %s",
                        stream_id, label, _format_exc_brief(exc))

    asyncio.ensure_future(_run()).add_done_callback(_on_done)


def _close_stream_source(source, pipe, log: logging.Logger, stream_id: str) -> None:
    """Close a stream's content source deterministically on every exit
    (early return / error / deadline cut / cancel — close is idempotent on
    an exhausted source).

    Supported source shapes:

    - async generator / any object with an ``aclose()`` → detached
      ``aclose()`` task whose exception is retrieved;
    - SDK ``AsyncStream`` whose ``close()`` is async or returns a coroutine →
      the coroutine is scheduled and its exception retrieved;
    - sync generator / sync iterator → ``close()`` on the generator thread,
      fire-and-forget (awaiting ``close()`` behind a blocked ``next()`` on the
      single lite-gen thread would wedge this task). A sync ``close()`` that
      returns a coroutine (SDK wrapper shape) has that coroutine scheduled on
      the loop by ``submit_gen_close``;
    - plain iterables without ``close`` (lists, etc.) need no cleanup.
    """
    try:
        aclose = getattr(source, "aclose", None)
        if callable(aclose):
            result = aclose()
            if inspect.isawaitable(result):
                _schedule_stream_close(result, log, stream_id, "aclose")
            return
        close = getattr(source, "close", None)
        if not callable(close):
            return
        if inspect.iscoroutinefunction(close):
            _schedule_stream_close(close(), log, stream_id, "close")
            return
        pipe.submit_gen_close(source)
    except Exception as e:
        log.warning("stream %s source close scheduling failed: %s",
                    stream_id, _format_exc_brief(e))


#: h2 bidi transport framing type (mirrors BIDI_CONTENT_TYPE in
#: src/http/handlers/bidi.rs). It names the LPM frame protocol, NOT the
#: payload: bidi clients send it on the session POST regardless of what the
#: frames carry, so it must never switch payload dispatch to raw bytes
#: (pre-0.8.3 bidi payloads were always JSON-parsed).
_BIDI_FRAMING_CONTENT_TYPE = "application/x-lite-bidi"


def _payload_content_type(headers: Headers) -> str:
    """The Content-Type describing a stream's *payload*.

    The bidi framing type is treated as absent (JSON default); every other
    value (or a missing header) is the payload's own content type.
    """
    ct = headers.get("content-type", "application/json")
    if ct.split(";", 1)[0].strip().lower() == _BIDI_FRAMING_CONTENT_TYPE:
        return "application/json"
    return ct


async def _send_route_stream(socket, stream_id: str, resp, ctx: RequestContext,
                             pipe, log: logging.Logger, *,
                             active_streams: dict | None = None,
                             lit_api: LitAPI | None = None) -> None:
    """Stream a route handler's ``StreamingResponse`` over the worker channel.

    Frame sequence mirrors inference streaming, prefixed with a ``start``
    frame carrying the handler-chosen HTTP metadata (status / headers /
    media_type) so the Rust side can build the response head before the
    first body chunk. Sync iterators are pulled on the pipeline's single
    generator thread (``pipe.run_blocking``) so a slow ``next()`` never blocks
    the worker loop and ``close()`` is serialized after it rather than racing
    the same generator from another thread.

    Terminal contract: exactly one of Done (normal), Error (failure), or
    neither (cancel) goes out, and ``on_stream_close`` fires exactly once
    with "done"/"error"/"cancel". The stream is deregistered before the
    terminal frame so a racing StreamCancel cannot cancel a stream that is
    already terminating. The response background task runs only after the
    Done frame was actually sent.
    """
    from lite_server.exceptions import HTTPException
    from lite_server.proto.liteserver_pb2 import StreamStart

    # Merge ctx.response_headers (e.g. from Cors): explicit headers win,
    # same priority as Pipeline.finalize().
    headers = dict(ctx.response_headers or {})
    headers.update(resp.headers)
    start = StreamStart(status_code=resp.status_code,
                        media_type=resp.media_type or "text/event-stream")
    for k, v in headers.items():
        start.headers[str(k)] = str(v)

    content = resp.content
    hook_fired = False

    async def _fire_close(reason: str) -> None:
        nonlocal hook_fired
        if hook_fired:
            return
        hook_fired = True
        await pipe.run_on_stream_close(ctx, reason)

    def _reclaim() -> None:
        if active_streams is not None:
            active_streams.pop(stream_id, None)

    try:
        await socket.send(Response(
            uid=f"stream-start-{stream_id}",
            stream=StreamResponse(stream_id=stream_id, start=start),
        ).SerializeToString())
        try:
            if hasattr(content, "__aiter__"):
                async for item in content:
                    await socket.send(
                        _make_stream_chunk(stream_id, _serialize_route_chunk(item))
                        .SerializeToString())
            else:
                it = iter(content)
                while True:
                    item = await pipe.run_blocking(_next_or_sentinel, it)
                    if item is _SENTINEL:
                        break
                    await socket.send(
                        _make_stream_chunk(stream_id, _serialize_route_chunk(item))
                        .SerializeToString())
        except HTTPException as e:
            _reclaim()
            await socket.send(
                _make_stream_error(stream_id, e.detail, error_type=e.error_type,
                                   code=e.code, param=e.param).SerializeToString())
            await _fire_close("error")
            return
        except asyncio.CancelledError:
            # Worker shutdown / abandoned route / StreamCancel: the outer
            # handler below raises once and fires the hook exactly once.
            raise
        except Exception as e:
            _reclaim()
            log.warning("route stream %s failed mid-iteration: %s",
                        stream_id, _format_exc_brief(e))
            await socket.send(
                _make_stream_error(stream_id, str(e)).SerializeToString())
            await _fire_close("error")
            return

        # Normal end: deregister BEFORE the terminal frame. A cancel that
        # races this point finds no session and cannot fire a second hook.
        _reclaim()
        metrics = collect_metrics(lit_api) if lit_api is not None else None
        await socket.send(_make_stream_done(stream_id, metrics).SerializeToString())
        await _fire_close("done")
        await _run_background_task(getattr(resp, "background", None), log)
    except asyncio.CancelledError:
        _reclaim()
        await _fire_close("cancel")
        raise
    except Exception as e:
        # A transport failure while the head or a terminal frame was being
        # sent: the stream is terminal either way, so balance the close hook
        # exactly once instead of leaving it to the outer dispatch logger.
        _reclaim()
        log.warning("route stream %s transport failed: %s",
                    stream_id, _format_exc_brief(e))
        await _fire_close("error")
    finally:
        _reclaim()
        # Every terminal exit drains the shared metric buffer. The normal
        # path already collected the values into the Done frame; cancel and
        # error exits discard them so they cannot leak into a later request.
        if lit_api is not None:
            collect_metrics(lit_api)
        _close_stream_source(content, pipe, log, stream_id)


# ---------------------------------------------------------------------------
# Streaming Support
# ---------------------------------------------------------------------------

class _BidiSession:
    """Per-stream state for bidirectional streaming.

    ``closed`` is the terminal flag: set by the close/cancel path the moment
    the session is reclaimed. An on_chunk/encode call that was suspended at
    an await when the cancel landed checks it on resume and stops without
    sending frames, re-running on_close, or re-firing on_stream_close.
    """

    __slots__ = (
        "handler", "on_chunk", "on_close", "ctx", "closed", "chunk_count",
        "scope", "grace_handle", "hooks_fired",
    )

    def __init__(self, handler, on_chunk, on_close, ctx: RequestContext,
                 scope: "_MetricScope | None" = None):
        self.handler = handler
        self.on_chunk = on_chunk
        self.on_close = on_close
        self.ctx = ctx
        self.closed = False
        # Pending hard-cancel timer while the session sits in a grace window.
        self.grace_handle: asyncio.TimerHandle | None = None
        # One-shot ownership of the terminal hooks (on_close +
        # on_stream_close). The shutdown sweep and the grace timer can both
        # reach the same session, so the first claim wins.
        self.hooks_fired = False
        # Per-stream output chunk count (on_chunk outputs + final chunk,
        # reported at close).
        self.chunk_count = 0
        # Metric scope established at open. Later chunk/close actions run in
        # separate receive-loop iterations, so they re-bind this scope to keep
        # the session's reports on one buffer.
        self.scope = scope


class _DecoupledSession:
    """Per-stream state for decoupled (predict_decoupled) streaming.

    The channel stays open after predict_decoupled returns; the model pushes
    via ``sender`` and ends with ``sender.close()``. Outlives the open call,
    like :class:`_BidiSession`, so close/cancel (client disconnect) and
    shutdown can reach the sender.
    """

    __slots__ = ("sender", "ctx")

    def __init__(self, sender: "_ResponseSender", ctx: RequestContext):
        self.sender = sender
        self.ctx = ctx


def _bind_sender_context(method):
    """Bind the decoupled session's request context around a sender call.

    The model may push from a child task or a bare thread that did not inherit
    the open handler's context; binding from the sender's own ctx keeps those
    logs correlated regardless of where the push originates.
    """
    @functools.wraps(method)
    async def _wrapped(self, *args, **kwargs):
        with request_context(self._ctx.meta):
            with _scope_ctx(getattr(self, "_metric_scope", None)):
                return await method(self, *args, **kwargs)
    return _wrapped


class _ResponseSender:
    """Concrete :class:`lite_server.api.ResponseSender` handed to
    ``predict_decoupled``. The model pushes via :meth:`send` and ends with
    meth:`close`; after ``close()``/:meth:`cancel` the sender is closed and
    further calls are no-ops.

    Lives on the worker's single asyncio loop, so no locking is needed — but
    the model must not push concurrently from multiple tasks on one sender
    (``ctx`` is shared across sends).
    """

    def __init__(self, lit_api, pipe, stream_id, socket, log, ctx: RequestContext,
                 active_streams: dict, scope: "_MetricScope | None" = None):
        self._lit_api = lit_api
        self._pipe = pipe
        self._stream_id = stream_id
        self._socket = socket
        self._log = log
        self._ctx = ctx
        self._active_streams = active_streams
        # The model may push from a child task or thread that did not inherit
        # the open handler's context, so send()/close() re-bind the stream's
        # metric scope explicitly.
        self._metric_scope = scope
        self.closed = False
        # Grace cancel (rolling-recycle eviction): the model should wrap up
        # and close() itself within the window; hard cancel fires on expiry.
        self.closing = False
        self._hard_cancel_handle: asyncio.TimerHandle | None = None
        # Per-stream chunk count (approximate tokens_generated basis,
        # reported at close).
        self._chunk_count = 0

    @_bind_sender_context
    async def send(self, obj: Any) -> None:
        if self.closed:
            return
        # Mirror _process_stream_chunk: postprocess (after_predict → encode →
        # after_encode_response) then emit one StreamChunkResponse.
        self._ctx.output = obj
        self._ctx.early = None
        try:
            await self._pipe.postprocess(self._ctx)
        except HTTPException as e:
            self._log.warning("decoupled send rejected for %s: %s", self._stream_id, e.detail)
            if self.closed:
                return  # cancel/close landed mid-await: already terminalized
            # Terminal-first: reclaim the session before the terminal frames so
            # a server cleanup cancel interleaving the awaits finds nothing and
            # cannot double-fire on_stream_close.
            self.closed = True
            self._active_streams.pop(self._stream_id, None)
            await _handle_stream_error(self._pipe, self._ctx, e, self._socket,
                                        self._stream_id, self._lit_api, self._log,
                                        detail=e.detail, error_type=e.error_type,
                                        code=e.code, param=e.param)
            return
        except Exception as e:
            self._log.error("decoupled send failed for %s: %s", self._stream_id, _format_exc_brief(e))
            if self.closed:
                return  # cancel/close landed mid-await: already terminalized
            self.closed = True
            self._active_streams.pop(self._stream_id, None)
            await _handle_stream_error(self._pipe, self._ctx, e, self._socket,
                                        self._stream_id, self._lit_api, self._log,
                                        detail=f"send failed: {e}")
            return
        if self.closed:
            return  # cancel/close landed during postprocess: drop the late chunk
        if self._ctx.early is not None:
            # An early frame is also one chunk — report the emitted count + 1.
            # An early return ends the stream. _send_stream_early already
            # emits the terminal Done — close() would send a SECOND one
            # (dropped by the Rust actor with an "unknown uid" warn and
            # inconsistent metrics). Reclaim the session + fire the close
            # hook only. Terminal-first order (closed + pop BEFORE the
            # terminal awaits, same as the error paths above and close()
            # below): a server cancel interleaving _send_stream_early or the
            # hook must find nothing, or it double-fires on_stream_close
            # (cancel + done) for one stream.
            self.closed = True
            self._active_streams.pop(self._stream_id, None)
            await _send_stream_early(self._socket, self._stream_id, self._ctx.early,
                                     self._lit_api, tokens_generated=self._chunk_count + 1)
            await self._pipe.run_on_stream_close(self._ctx, "done")
            return
        body, _ = unwrap_response(self._ctx.response)
        await self._socket.send(_make_stream_chunk(self._stream_id, serialize_body(body), is_final=False).SerializeToString())
        self._chunk_count += 1

    @_bind_sender_context
    async def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        # A clean close within the grace window disarms the hard cancel —
        # the terminal already went out as a normal Done (single fire).
        if self._hard_cancel_handle is not None:
            self._hard_cancel_handle.cancel()
            self._hard_cancel_handle = None
        # Terminal-first: remove the session before awaiting; otherwise a
        # cancel landing while close is suspended would fire on_stream_close
        # a second time for the same stream (same pattern as the send() error
        # path; the server cancel path pops before firing, and popping first
        # here means it cannot find the session).
        self._active_streams.pop(self._stream_id, None)
        metrics = collect_metrics(self._lit_api, tokens_generated=self._chunk_count)
        await self._socket.send(_make_stream_done(self._stream_id, metrics).SerializeToString())
        await self._pipe.run_on_stream_close(self._ctx, "done")

    def cancel(self, reason: str | None = None, grace_ms: int = 0) -> None:
        """Cooperative cancel. ``grace_ms > 0`` (rolling-recycle eviction):
        flag ``closing`` and give the model a grace window to wrap up and
        close() itself — the client then sees a normal Done; the hard
        cancel fires on expiry. ``grace_ms == 0`` (default, e.g. client
        disconnect / shutdown): immediate — subsequent send()/close() are
        no-ops. No StreamDone is sent on a hard cancel (cancel semantics
        match bidi/uni streams)."""
        if self.closed:
            return
        if self.closing:
            if grace_ms and grace_ms > 0:
                return  # already inside a grace window
            # Immediate cancel inside the grace window: terminate now and
            # disarm the pending hard cancel — the caller (message path)
            # fires on_stream_close for this terminal transition, so the
            # timer must not fire a second one on expiry.
            self.closed = True
            if self._hard_cancel_handle is not None:
                self._hard_cancel_handle.cancel()
                self._hard_cancel_handle = None
            return
        if grace_ms and grace_ms > 0:
            self.closing = True
            loop = asyncio.get_running_loop()
            self._hard_cancel_handle = loop.call_later(
                grace_ms / 1000, self._expire_grace)
            return
        self.closed = True

    def _expire_grace(self) -> None:
        """Grace window elapsed without the model closing: hard cancel —
        same terminal shape as the immediate-cancel branch (session popped,
        on_stream_close("cancel") fired exactly once, no Done)."""
        if self.closed:
            return  # the model closed within the window
        self.closed = True
        self._active_streams.pop(self._stream_id, None)
        # Schedule inside the request context so the close hook's logs keep it.
        with request_context(self._ctx.meta):
            asyncio.ensure_future(self._pipe.run_on_stream_close(self._ctx, "cancel"))


async def _close_bidi_quietly(on_close, ctx, stream_id, log) -> Any:
    """Best-effort bidi ``on_close`` (exception-isolated): balances a
    completed ``on_open`` exactly once — close/cancel, worker shutdown,
    or an abandoned open.

    Returns the ``on_close`` output (or ``None`` on exception / when the
    handler returns ``None``) so the caller can deliver it as a final chunk,
    symmetric with ``on_open`` / ``on_chunk``.
    """
    try:
        return await on_close(ctx=ctx)
    except Exception:
        log.debug("bidi on_close error for %s", stream_id, exc_info=True)
        return None


def _claim_bidi_terminal(session: _BidiSession) -> bool:
    """Atomically claim a bidi session's terminal hooks.

    Returns True for the first caller and False for every later one. The
    claim must run synchronously before the caller's first await: the
    shutdown sweep awaits each session's hooks while grace timers keep
    firing, so a membership check alone cannot prevent the timer and the
    sweep from both terminalizing the same session. Claiming also disarms a
    pending grace timer, since the winner now owns the terminal transition.
    """
    if session.hooks_fired:
        return False
    session.hooks_fired = True
    handle = session.grace_handle
    if handle is not None:
        handle.cancel()
        session.grace_handle = None
    return True


async def _finish_bidi_cancel(pipe, session: _BidiSession, stream_id: str,
                              log: logging.Logger) -> None:
    """Complete a deferred hard cancel: balance on_close, then the
    on_stream_close hook — the same semantics as the immediate bidi cancel
    (no terminal frame is sent)."""
    with _scope_ctx(session.scope):
        await _close_bidi_quietly(session.on_close, session.ctx, stream_id, log)
        await pipe.run_on_stream_close(session.ctx, "cancel")


async def _send_bidi_final_chunk(
    lit_api, ctx: RequestContext, output: Any, stream_id: str, socket, log
) -> bool:
    """Encode ``on_close``'s output and send it as a bidi chunk (best-effort).

    Mirrors the ``on_open`` / ``on_chunk`` encode path (postprocess → encode
    → chunk).  Exception-isolated: a failure skips the chunk but the caller
    still sends ``StreamDone``.

    Returns True iff the chunk was actually sent — the caller counts it
    toward ``tokens_generated`` only for emitted chunks.
    """
    ctx.output = output
    ctx.early = None
    try:
        pipe = _get_pipeline(lit_api)
        await pipe.postprocess(ctx)
    except Exception as e:
        log.warning("bidi on_close encode failed for %s: %s", stream_id, _format_exc_brief(e))
        return False
    body, _headers = unwrap_response(ctx.response)
    await socket.send(
        _make_stream_chunk(stream_id, serialize_body(body), is_final=False).SerializeToString()
    )
    return True


async def _send_stream_early(socket, stream_id: str, early_response, lit_api: LitAPI,
                             tokens_generated: int | None = None) -> None:
    """Send an early-return response as a stream chunk + StreamDone.

    ``tokens_generated``: an early frame counts as 1 chunk; the call site
    supplies the emitted chunk count + 1 (this frame) when context is
    available, or 1 with no context (preprocess-early at open).
    """
    body, _headers = unwrap_response(early_response)
    resp_bytes = serialize_body(body)
    await socket.send(_make_stream_chunk(stream_id, resp_bytes, is_final=False).SerializeToString())
    metrics = collect_metrics(lit_api, tokens_generated=tokens_generated)
    await socket.send(_make_stream_done(stream_id, metrics).SerializeToString())


async def _handle_stream_error(
    pipe: Pipeline,
    ctx: RequestContext,
    exc: Exception,
    socket,
    stream_id: str,
    lit_api: LitAPI,
    log: logging.Logger,
    *,
    detail: str | None = None,
    error_type: str | None = None,
    code: str | None = None,
    param: str | None = None,
    extra_cleanup: Callable | None = None,
) -> None:
    """Run on_error hooks → send terminal stream frame → cleanup → close.

    If an on_error hook returned a Response, sends StreamChunk + StreamDone
    as a graceful custom error response; otherwise sends StreamError per
    the existing contract.  BOTH branches run extra_cleanup (bidi on_close
    stays balanced) and close with reason "error" (the request terminated
    because of an exception — reason describes why the stream ended, not
    which frame format was sent).
    """
    custom = await pipe.run_on_error(ctx, exc)
    if custom is not None:
        # _send_stream_early collects the buffer into the graceful Done frame.
        await _send_stream_early(socket, stream_id, custom, lit_api)
    else:
        if detail is None:
            detail = str(exc)
        await socket.send(_make_stream_error(
            stream_id, detail,
            error_type=error_type, code=code, param=param,
        ).SerializeToString())
    if extra_cleanup is not None:
        await extra_cleanup()
    await pipe.run_on_stream_close(ctx, "error")
    # A terminal error has no other metrics carrier; after the close hook runs,
    # discard whatever was reported so it cannot leak into the next request.
    collect_metrics(lit_api)


def _grace_ms(cancel) -> int:
    """StreamCancel.grace_ms with proto3 optional presence: absent = 0
    (immediate cancel, the legacy semantic every old server relies on)."""
    if cancel is not None and cancel.HasField("grace_ms"):
        return cancel.grace_ms
    return 0


def _stream_action_meta(stream_req: StreamRequest, active_streams: dict[str, Any]) -> RequestMeta:
    """Correlation meta for one stream action.

    ``open`` carries its own meta on the wire; later actions are bound to the
    live session's ctx meta (bidi/decoupled). A uni-stream's entry is only the
    consuming task, so those actions fall back to an empty meta — the task
    itself was spawned with the open request's context.
    """
    if stream_req.WhichOneof("action") == "open":
        open_req = stream_req.open
        if open_req is not None and open_req.HasField("meta"):
            return _meta_from_proto(open_req.meta)
    else:
        session = active_streams.get(stream_req.stream_id)
        ctx = getattr(session, "ctx", None)
        if isinstance(ctx, RequestContext):
            return ctx.meta
    return RequestMeta(
        route="", headers=Headers(), client_ip="", request_id="", timestamp_ns=0,
    )


async def _handle_stream_async(
    lit_api: LitAPI,
    request: Request,
    socket,
    active_streams: dict[str, Any],
    log: logging.Logger,
):
    """Handle stream open/chunk/close/cancel."""
    stream_req = request.stream
    stream_id = stream_req.stream_id
    action = stream_req.WhichOneof("action")

    # Each action is a separate event on the receive loop; binding here scopes
    # the correlation context to this stream only. Tasks created while
    # handling "open" inherit a copy, so consume/push logs stay correlated.
    with request_context(_stream_action_meta(stream_req, active_streams)):
        if action == "open":
            await _handle_stream_open_async(lit_api, stream_req, socket, active_streams, log)
        elif action == "chunk":
            # Chunks are separate receive-loop events: re-bind the session's
            # metric scope so on_chunk / encode reports stay on its buffer.
            entry = active_streams.get(stream_id)
            scope = entry.scope if isinstance(entry, _BidiSession) else None
            with _scope_ctx(scope):
                await _handle_stream_chunk_async(
                    lit_api, stream_req, socket, active_streams, log,
                )
        elif action in ("close", "cancel"):
            # Grace cancel (rolling-recycle eviction): do NOT pop/fire — the
            # stream gets a window to wrap up and end itself with a normal Done.
            # uni-stream: defer the task cancel; decoupled: flag sender.closing;
            # bidi: stop in-flight chunks now, hard-close after the window.
            if action == "cancel" and _grace_ms(stream_req.cancel) > 0:
                grace_ms = _grace_ms(stream_req.cancel)
                reason = stream_req.cancel.reason or "recycle"
                entry = active_streams.get(stream_id)
                if isinstance(entry, _DecoupledSession):
                    entry.sender.cancel(reason=reason, grace_ms=grace_ms)
                elif isinstance(entry, _BidiSession):
                    if entry.grace_handle is not None:
                        return  # already inside a grace window
                    # A bidi session has no sender to flag; mark it closed so
                    # a chunk/postprocess that resumes from an await drops its
                    # late output instead of writing to a recycled stream.
                    entry.closed = True
                    pipe = _get_pipeline(lit_api)
                    loop = asyncio.get_running_loop()

                    def _deferred_bidi_cancel(
                        sid=stream_id, session=entry, pipeline=pipe,
                    ):
                        # Normal close inside the window popped the session;
                        # then the hard close must not fire a second hook.
                        if active_streams.get(sid) is not session:
                            return
                        # The shutdown sweep may have claimed this session
                        # while awaiting another one; only one owner fires.
                        if not _claim_bidi_terminal(session):
                            active_streams.pop(sid, None)
                            return
                        active_streams.pop(sid, None)
                        _schedule_stream_close(
                            _finish_bidi_cancel(pipeline, session, sid, log),
                            log, sid, "grace cancel",
                        )

                    entry.grace_handle = loop.call_later(
                        grace_ms / 1000, _deferred_bidi_cancel)
                    log.info("bidi stream %s grace-cancel (%s, %dms)",
                             stream_id, reason, grace_ms)
                elif isinstance(entry, asyncio.Task):
                    def _deferred_uni_cancel(sid=stream_id, task=entry):
                        active_streams.pop(sid, None)
                        task.cancel()
                    asyncio.get_running_loop().call_later(
                        grace_ms / 1000, _deferred_uni_cancel)
                    log.info("uni-stream %s grace-cancel (%s, %dms)", stream_id, reason, grace_ms)
                return
            entry = active_streams.pop(stream_id, None)
            pipe = _get_pipeline(lit_api)
            if isinstance(entry, _BidiSession):
                entry.closed = True  # terminal flag: in-flight chunk processing stops
                # A grace timer may still be armed; the first terminal owner
                # fires the hooks, and claiming disarms that timer.
                if not _claim_bidi_terminal(entry):
                    return
                with _scope_ctx(entry.scope):
                    on_close_output = await _close_bidi_quietly(
                        entry.on_close, entry.ctx, stream_id, log
                    )
                    if action == "close":
                        # Deliver on_close's return as a final chunk (symmetric with
                        # on_open/on_chunk) before Done.  Encoding failures are
                        # isolated — Done is still sent below; tokens_generated counts
                        # only chunks actually emitted (encode failure → not counted).
                        final_chunk = 0
                        if on_close_output is not None and await _send_bidi_final_chunk(
                            lit_api, entry.ctx, on_close_output, stream_id, socket, log
                        ):
                            final_chunk = 1
                        # Per-stream chunk count = on_chunk outputs + final chunk.
                        metrics = collect_metrics(lit_api, tokens_generated=entry.chunk_count + final_chunk)
                        await socket.send(_make_stream_done(stream_id, metrics).SerializeToString())
                        await pipe.run_on_stream_close(entry.ctx, "done")
                    else:  # cancel — on_close balanced, no terminal frame sent
                        await pipe.run_on_stream_close(entry.ctx, "cancel")
            elif isinstance(entry, asyncio.Task):
                # Uni-stream cancel: on_stream_close("cancel") is driven inside the
                # task's _consume_stream CancelledError handler.
                entry.cancel()
                try:
                    await entry
                except asyncio.CancelledError:
                    pass
            elif isinstance(entry, _DecoupledSession):
                # Cooperative cancel — signal the sender so the model's push
                # loop stops. No StreamDone on cancel (matches bidi/uni semantics).
                entry.sender.cancel()
                await pipe.run_on_stream_close(entry.ctx, "cancel")


async def _consume_chat_stream(
    lit_api: LitAPI,
    stream_id: str,
    data: bytes,
    meta: RequestMeta,
    socket,
    log: logging.Logger,
):
    """Drive ``ChatAPI.chat_stream`` and emit one frame per ChatChunk.

    The Rust server owns identity, the role delta, the usage chunk, and the
    terminal ``[DONE]``; this loop only serializes the backend's typed chunks.
    on_stream_close fires exactly once per stream ('done' / 'error' /
    'cancel'), and the source stream is closed deterministically on every
    exit — not left to GC finalization.
    """
    from lite_server.chat import ChatRequest

    pipe = _get_pipeline(lit_api)
    ctx = RequestContext(meta=meta, mode="stream")
    stream = None
    try:
        request = ChatRequest.from_wire(_parse_json_payload(data))
        stream = lit_api.chat_stream(request, ctx)
        if inspect.isawaitable(stream):
            stream = await stream
        async for chunk in stream:
            # A backend may attach Usage to one chunk (or every chunk); mirror
            # it so the Done frame carries exact input/output tokens.
            _report_response_usage(lit_api, chunk)
            await socket.send(
                _make_stream_chunk(
                    stream_id, _json.dumps(chunk.to_wire()), is_final=False
                ).SerializeToString()
            )
        metrics = collect_metrics(lit_api)
        await socket.send(_make_stream_done(stream_id, metrics).SerializeToString())
        await pipe.run_on_stream_close(ctx, "done")
    except asyncio.CancelledError:
        await pipe.run_on_stream_close(ctx, "cancel")
        raise
    except HTTPException as e:
        collect_metrics(lit_api)
        log.warning("chat stream %s rejected: %s", stream_id, e.detail)
        await socket.send(
            _make_stream_error(
                stream_id, e.detail, error_type=e.error_type, code=e.code,
                param=e.param,
            ).SerializeToString()
        )
        await socket.send(_make_stream_done(stream_id).SerializeToString())
        await pipe.run_on_stream_close(ctx, "error")
    except Exception as e:
        collect_metrics(lit_api)
        log.error("chat stream %s failed: %s", stream_id, _format_exc_brief(e))
        await socket.send(
            _make_stream_error(
                stream_id, f"{type(e).__name__}: {e}"
            ).SerializeToString()
        )
        await socket.send(_make_stream_done(stream_id).SerializeToString())
        await pipe.run_on_stream_close(ctx, "error")
    finally:
        if stream is not None:
            _close_stream_source(stream, pipe, log, stream_id)


async def _consume_completion_stream(
    lit_api: LitAPI,
    stream_id: str,
    data: bytes,
    meta: RequestMeta,
    socket,
    log: logging.Logger,
):
    """Drive ``CompletionAPI.completion_stream`` and emit one frame per chunk.

    Same terminal contract as :func:`_consume_chat_stream`: one
    on_stream_close per stream and a deterministic source close on exit.
    """
    from lite_server.chat import CompletionRequest

    pipe = _get_pipeline(lit_api)
    ctx = RequestContext(meta=meta, mode="stream")
    stream = None
    try:
        request = CompletionRequest.from_wire(_parse_json_payload(data))
        stream = lit_api.completion_stream(request, ctx)
        if inspect.isawaitable(stream):
            stream = await stream
        async for chunk in stream:
            _report_response_usage(lit_api, chunk)
            await socket.send(
                _make_stream_chunk(
                    stream_id, _json.dumps(chunk.to_wire()), is_final=False
                ).SerializeToString()
            )
        metrics = collect_metrics(lit_api)
        await socket.send(_make_stream_done(stream_id, metrics).SerializeToString())
        await pipe.run_on_stream_close(ctx, "done")
    except asyncio.CancelledError:
        await pipe.run_on_stream_close(ctx, "cancel")
        raise
    except HTTPException as e:
        collect_metrics(lit_api)
        log.warning("completion stream %s rejected: %s", stream_id, e.detail)
        await socket.send(
            _make_stream_error(
                stream_id, e.detail, error_type=e.error_type, code=e.code,
                param=e.param,
            ).SerializeToString()
        )
        await socket.send(_make_stream_done(stream_id).SerializeToString())
        await pipe.run_on_stream_close(ctx, "error")
    except Exception as e:
        collect_metrics(lit_api)
        log.error("completion stream %s failed: %s", stream_id, _format_exc_brief(e))
        await socket.send(
            _make_stream_error(
                stream_id, f"{type(e).__name__}: {e}"
            ).SerializeToString()
        )
        await socket.send(_make_stream_done(stream_id).SerializeToString())
        await pipe.run_on_stream_close(ctx, "error")
    finally:
        if stream is not None:
            _close_stream_source(stream, pipe, log, stream_id)


async def _handle_stream_open_async(
    lit_api: LitAPI,
    stream_req: StreamRequest,
    socket,
    active_streams: dict[str, Any],
    log: logging.Logger,
):
    """Open a stream under a fresh per-stream metric scope.

    The scope belongs to the logical stream/session, not to this action:
    consumer tasks created here inherit it, bidi sessions store it, and the
    decoupled sender re-binds it on every push. That keeps each stream's
    ``report_metric`` / ``report_token_usage`` reports isolated from
    concurrent streams and from the following request.
    """
    with metric_scope() as scope:
        await _handle_stream_open_scoped(
            lit_api, stream_req, socket, active_streams, log, scope,
        )


async def _handle_stream_open_scoped(
    lit_api: LitAPI,
    stream_req: StreamRequest,
    socket,
    active_streams: dict[str, Any],
    log: logging.Logger,
    scope: _MetricScope,
):
    """Open a stream: bidi handler, stream_predict generator, or predict fallback."""
    stream_id = stream_req.stream_id
    open_req = stream_req.open
    data = open_req.data if open_req else b""
    # Meta fallback is unified across bidi / predict-fallback /
    # uni-stream — RequestContext.meta is never None.
    meta = _meta_from_proto(open_req.meta) if open_req and open_req.HasField("meta") else RequestMeta(
        route="", headers=Headers(), client_ip="", request_id="", timestamp_ns=0,
    )
    pipe = _get_pipeline(lit_api)

    # --- Typed OpenAI chat streaming --------------------------------------
    # The server sets the `chat` operation when the model advertises
    # `openai.stream`; it owns the SSE framing and the terminal marker.
    operation = (
        open_req.meta.operation
        if open_req is not None
        and open_req.HasField("meta")
        and open_req.meta.HasField("operation")
        else ""
    )
    if operation in ("chat", "completions"):
        consumer = (
            _consume_chat_stream if operation == "chat"
            else _consume_completion_stream
        )
        task = asyncio.create_task(
            consumer(lit_api, stream_id, data, meta, socket, log)
        )
        active_streams[stream_id] = task
        return

    # --- Decoupled streaming (predict_decoupled) --------------------------
    # The additive StreamOpen.decoupled flag is set by the Rust DecoupledInfer
    # handler. Distinct from stream_predict: the channel stays open after
    # predict_decoupled returns — the model pushes via sender and ends with
    # close() (or the server reclaims via idle timeout / client disconnect).
    # Checked before bidi/fallback/stream_predict because the flag is the
    # explicit path signal.
    is_decoupled = bool(open_req.decoupled) if open_req else False
    if is_decoupled:
        if not pipe.has_predict_decoupled:
            log.warning("decoupled stream %s: model does not implement predict_decoupled", stream_id)
            await socket.send(_make_stream_error(
                stream_id, "predict_decoupled is not implemented by this model",
                error_type="not_implemented").SerializeToString())
            return
        ctx = RequestContext(meta=meta, request={}, mode="decoupled")
        sender = _ResponseSender(
            lit_api, pipe, stream_id, socket, log, ctx, active_streams, scope=scope,
        )
        # Register the session BEFORE any await (preprocess / predict_decoupled
        # both suspend): a cancel arriving while the model runs must find the
        # sender instead of being silently dropped — previously the session
        # was only registered after predict_decoupled returned, so a mid-open
        # cancel was lost and the model's later send()/close() misreported a
        # terminal. Every abnormal exit below reclaims terminal-first
        # (closed + pop before the terminal frames) so the early registration
        # cannot introduce a double on_stream_close.
        active_streams[stream_id] = _DecoupledSession(sender, ctx)
        try:
            if _is_json_content_type(_payload_content_type(meta.headers)):
                ctx.request = _parse_json_payload(data)
            else:
                ctx.request = data
            await pipe.preprocess(ctx)
        except HTTPException as e:
            if sender.closed:
                return  # cancel landed mid-await: already terminalized
            log.warning("decoupled preprocess rejected for %s: %s", stream_id, e.detail)
            sender.closed = True
            active_streams.pop(stream_id, None)
            await _handle_stream_error(pipe, ctx, e, socket, stream_id, lit_api, log,
                                        detail=e.detail, error_type=e.error_type,
                                        code=e.code, param=e.param)
            return
        except Exception as e:
            if sender.closed:
                return  # cancel landed mid-await: already terminalized
            log.warning("decoupled preprocess failed for %s: %s", stream_id, _format_exc_brief(e))
            sender.closed = True
            active_streams.pop(stream_id, None)
            await _handle_stream_error(pipe, ctx, e, socket, stream_id, lit_api, log,
                                        detail=str(e))
            return
        if sender.closed:
            return  # cancel landed during preprocess: do not invoke the model
        if ctx.early is not None:
            # preprocess-early at open — the early response is the only
            # output, so count 1 chunk. Early termination must fire
            # on_stream_close too (both the uni-stream and bidi early paths
            # fire "done"; decoupled is no exception). Reclaim terminal-first
            # so a racing cancel cannot double-fire.
            sender.closed = True
            active_streams.pop(stream_id, None)
            await _send_stream_early(socket, stream_id, ctx.early, lit_api, tokens_generated=1)
            await pipe.run_on_stream_close(ctx, "done")
            return

        try:
            await pipe.predict_decoupled(ctx.input, sender, ctx=ctx)
        except HTTPException as e:
            if sender.closed:
                return  # cancel landed mid-await: already terminalized
            log.warning("predict_decoupled rejected for %s: %s", stream_id, e.detail)
            sender.closed = True
            active_streams.pop(stream_id, None)
            await _handle_stream_error(pipe, ctx, e, socket, stream_id, lit_api, log,
                                        detail=e.detail, error_type=e.error_type,
                                        code=e.code, param=e.param)
            return
        except Exception as e:
            if sender.closed:
                return  # cancel landed mid-await: already terminalized
            log.error("predict_decoupled failed for %s: %s", stream_id, _format_exc_brief(e))
            sender.closed = True
            active_streams.pop(stream_id, None)
            await _handle_stream_error(pipe, ctx, e, socket, stream_id, lit_api, log,
                                        detail=f"predict_decoupled failed: {e}")
            return
        # The model may have returned without closing (background pushing) or
        # terminalized the stream inside the call (close()/send-early/cancel
        # pop the session themselves). Only a still-open sender needs its
        # session present — re-registration is a no-op overwrite otherwise.
        if not sender.closed:
            active_streams[stream_id] = _DecoupledSession(sender, ctx)
        return

    # --- Bidirectional streaming ------------------------------------------
    if pipe.has_bidi_stream:
        ctx = RequestContext(meta=meta, request={}, mode="bidi")
        try:
            if _is_json_content_type(_payload_content_type(meta.headers)):
                ctx.request = _parse_json_payload(data)
            else:
                ctx.request = data
            await pipe.preprocess(ctx)
        except HTTPException as e:
            log.warning("bidi preprocess rejected for %s: %s", stream_id, e.detail)
            await _handle_stream_error(pipe, ctx, e, socket, stream_id, lit_api, log,
                                        detail=e.detail, error_type=e.error_type,
                                        code=e.code, param=e.param)
            return
        except Exception as e:
            log.warning("bidi preprocess failed for %s: %s", stream_id, _format_exc_brief(e))
            await _handle_stream_error(pipe, ctx, e, socket, stream_id, lit_api, log,
                                        detail=str(e))
            return
        if ctx.early is not None:
            await _send_stream_early(socket, stream_id, ctx.early, lit_api)
            # preprocess-early termination must also fire on_stream_close —
            # decoupled preprocess early and bidi on_open-early both fire
            # "done"; only this branch used to miss it (cleanup/billing
            # hooks were silently lost).
            await pipe.run_on_stream_close(ctx, "done")
            return

        try:
            handler = await pipe.bidi_stream(ctx=ctx)
        except HTTPException as e:
            log.warning("bidi_stream rejected for %s: %s", stream_id, e.detail)
            await _handle_stream_error(pipe, ctx, e, socket, stream_id, lit_api, log,
                                        detail=e.detail, error_type=e.error_type,
                                        code=e.code, param=e.param)
            return
        except Exception as e:
            log.error("bidi_stream failed for %s: %s", stream_id, _format_exc_brief(e))
            await _handle_stream_error(pipe, ctx, e, socket, stream_id, lit_api, log,
                                        detail=f"bidi_stream failed: {e}")
            return

        on_open, on_chunk, on_close = pipe.adapt_handler(handler)

        try:
            output = await on_open(ctx.input, ctx=ctx)
        except HTTPException as e:
            log.warning("bidi on_open rejected for %s: %s", stream_id, e.detail)
            await _handle_stream_error(pipe, ctx, e, socket, stream_id, lit_api, log,
                                        detail=e.detail, error_type=e.error_type,
                                        code=e.code, param=e.param)
            return
        except Exception as e:
            log.error("bidi on_open failed for %s: %s", stream_id, _format_exc_brief(e))
            await _handle_stream_error(pipe, ctx, e, socket, stream_id, lit_api, log,
                                        detail=f"on_open failed: {e}")
            return

        if output is not None:
            ctx.output = output
            try:
                await pipe.postprocess(ctx)
            except HTTPException as e:
                log.warning("bidi on_open encode rejected for %s: %s", stream_id, e.detail)
                await _handle_stream_error(
                    pipe, ctx, e, socket, stream_id, lit_api, log,
                    detail=e.detail, error_type=e.error_type, code=e.code, param=e.param,
                    extra_cleanup=lambda: _close_bidi_quietly(on_close, ctx, stream_id, log),
                )
                return
            except Exception as e:
                log.error("bidi on_open encode failed for %s: %s", stream_id, _format_exc_brief(e))
                await _handle_stream_error(
                    pipe, ctx, e, socket, stream_id, lit_api, log,
                    detail=f"encode failed: {e}",
                    extra_cleanup=lambda: _close_bidi_quietly(on_close, ctx, stream_id, log),
                )
                return
            if ctx.early is not None:
                await _send_stream_early(socket, stream_id, ctx.early, lit_api)
                await _close_bidi_quietly(on_close, ctx, stream_id, log)
                await pipe.run_on_stream_close(ctx, "done")
                return
            body, _ = unwrap_response(ctx.response)
            # Register only after the open fully succeeded — a failed open
            # must not leave a half-open session behind.
            active_streams[stream_id] = _BidiSession(
                handler, on_chunk, on_close, ctx, scope=scope,
            )
            await socket.send(_make_stream_chunk(stream_id, serialize_body(body), is_final=False).SerializeToString())
            return
        active_streams[stream_id] = _BidiSession(
            handler, on_chunk, on_close, ctx, scope=scope,
        )
        return

    # --- Fallback: predict() once, send as single chunk -------------------
    if not pipe.has_stream_predict:
        # Build the stream ctx here (not inside run_single) so the terminal
        # can drive on_stream_close on it — keeps "ctx exists ↔ on_stream_close
        # fires" uniform across all stream paths.
        ctx = RequestContext(meta=meta, request={}, mode="stream")
        try:
            resp_bytes, status, metrics, _ = await pipe.run_single(data, meta, ctx=ctx)
            await socket.send(_make_stream_chunk(stream_id, resp_bytes, is_final=True).SerializeToString())
            await socket.send(_make_stream_done(stream_id, metrics).SerializeToString())
            await pipe.run_on_stream_close(ctx, "error" if ctx.error_overridden else "done")
        except HTTPException as e:
            log.warning("stream fallback predict rejected for %s: %s", stream_id, e.detail)
            await socket.send(_make_stream_error(stream_id, e.detail, error_type=e.error_type, code=e.code, param=e.param).SerializeToString())
            await pipe.run_on_stream_close(ctx, "error")
        except Exception as e:
            log.error("stream fallback predict failed for %s: %s", stream_id, _format_exc_brief(e))
            await socket.send(_make_stream_error(stream_id, str(e)).SerializeToString())
            await pipe.run_on_stream_close(ctx, "error")
        return

    # --- Uni-directional streaming -----------------------------------------
    ctx = RequestContext(meta=meta, request={}, mode="stream")
    try:
        if _is_json_content_type(_payload_content_type(meta.headers)):
            ctx.request = _parse_json_payload(data)
        else:
            ctx.request = data
        await pipe.preprocess(ctx)
    except HTTPException as e:
        log.warning("stream preprocess rejected for %s: %s", stream_id, e.detail)
        await _handle_stream_error(pipe, ctx, e, socket, stream_id, lit_api, log,
                                    detail=e.detail, error_type=e.error_type,
                                    code=e.code, param=e.param)
        return
    except Exception as e:
        log.warning("stream preprocess failed for %s: %s", stream_id, _format_exc_brief(e))
        await _handle_stream_error(pipe, ctx, e, socket, stream_id, lit_api, log,
                                    detail=str(e))
        return
    if ctx.early is not None:
        await _send_stream_early(socket, stream_id, ctx.early, lit_api)
        await pipe.run_on_stream_close(ctx, "done")
        return

    try:
        generator = await pipe.stream_predict(ctx.input, ctx=ctx)
    except HTTPException as e:
        log.warning("stream_predict rejected for %s: %s", stream_id, e.detail)
        await _handle_stream_error(pipe, ctx, e, socket, stream_id, lit_api, log,
                                    detail=e.detail, error_type=e.error_type,
                                    code=e.code, param=e.param)
        return
    except Exception as e:
        log.error("stream_predict failed for %s: %s", stream_id, _format_exc_brief(e))
        await _handle_stream_error(pipe, ctx, e, socket, stream_id, lit_api, log,
                                    detail=f"stream_predict failed: {e}")
        return

    task = asyncio.create_task(
        _consume_stream(lit_api, pipe, generator, stream_id, socket, log, ctx)
    )
    active_streams[stream_id] = task


async def _handle_stream_chunk_async(
    lit_api: LitAPI,
    stream_req: StreamRequest,
    socket,
    active_streams: dict[str, Any],
    log: logging.Logger,
):
    """Handle a mid-stream chunk for bidirectional streaming."""
    stream_id = stream_req.stream_id
    session = active_streams.get(stream_id)
    if not isinstance(session, _BidiSession):
        await socket.send(_make_stream_error(stream_id, "bidi stream not found").SerializeToString())
        return

    pipe = _get_pipeline(lit_api)
    data = stream_req.chunk.data if stream_req.chunk else b""

    try:
        # Same Content-Type dispatch as the open path — a stream opened
        # with a non-JSON content-type receives mid-stream chunks as raw
        # bytes; the content-type is locked at open time via the session ctx.
        if _is_json_content_type(_payload_content_type(session.ctx.meta.headers)):
            raw = _parse_json_payload(data)
        else:
            raw = data
        output = await session.on_chunk(raw, ctx=session.ctx)
    except HTTPException as e:
        log.warning("bidi on_chunk rejected for %s: %s", stream_id, e.detail)
        if session.closed:
            return  # cancel landed mid-await: already terminalized
        # Terminal: reclaim the session up front (the stream ends here) so a
        # later server cancel is a no-op; extra_cleanup keeps on_close balanced.
        session.closed = True
        active_streams.pop(stream_id, None)
        await _handle_stream_error(pipe, session.ctx, e, socket, stream_id, lit_api, log,
                                    detail=e.detail, error_type=e.error_type,
                                    code=e.code, param=e.param,
                                    extra_cleanup=lambda: _close_bidi_quietly(
                                        session.on_close, session.ctx, stream_id, log))
        return
    except Exception as e:
        log.error("bidi on_chunk failed for %s: %s", stream_id, _format_exc_brief(e))
        if session.closed:
            return  # cancel landed mid-await: already terminalized
        session.closed = True
        active_streams.pop(stream_id, None)
        await _handle_stream_error(pipe, session.ctx, e, socket, stream_id, lit_api, log,
                                    detail=f"on_chunk failed: {e}",
                                    extra_cleanup=lambda: _close_bidi_quietly(
                                        session.on_close, session.ctx, stream_id, log))
        return

    if session.closed:
        return  # cancel landed during on_chunk: drop the late output
    if output is None:
        return

    ctx = session.ctx
    ctx.output = output
    ctx.early = None
    try:
        await pipe.postprocess(ctx)
    except HTTPException as e:
        log.warning("bidi encode rejected for %s: %s", stream_id, e.detail)
        if session.closed:
            return  # cancel landed mid-await: already terminalized
        # Terminal: same reclaim + on_close balance as the on_chunk error path.
        session.closed = True
        active_streams.pop(stream_id, None)
        await _handle_stream_error(pipe, ctx, e, socket, stream_id, lit_api, log,
                                    detail=e.detail, error_type=e.error_type,
                                    code=e.code, param=e.param,
                                    extra_cleanup=lambda: _close_bidi_quietly(
                                        session.on_close, ctx, stream_id, log))
        return
    except Exception as e:
        log.error("bidi encode failed for %s: %s", stream_id, _format_exc_brief(e))
        if session.closed:
            return  # cancel landed mid-await: already terminalized
        session.closed = True
        active_streams.pop(stream_id, None)
        await _handle_stream_error(pipe, ctx, e, socket, stream_id, lit_api, log,
                                    detail=f"encode failed: {e}",
                                    extra_cleanup=lambda: _close_bidi_quietly(
                                        session.on_close, ctx, stream_id, log))
        return
    if session.closed:
        return  # cancel landed during postprocess: drop the late chunk
    if ctx.early is not None:
        # An early frame counts as 1 output chunk. Symmetric with the
        # on_open early path and the error paths above: reclaim terminal-
        # first (closed + pop BEFORE the terminal awaits) so a client
        # close/cancel racing _send_stream_early cannot double-fire
        # on_close or on_stream_close for one stream.
        session.closed = True
        active_streams.pop(stream_id, None)
        await _send_stream_early(socket, stream_id, ctx.early, lit_api,
                                 tokens_generated=session.chunk_count + 1)
        await _close_bidi_quietly(session.on_close, ctx, stream_id, log)
        await pipe.run_on_stream_close(ctx, "done")
        return
    body, _ = unwrap_response(ctx.response)
    await socket.send(_make_stream_chunk(stream_id, serialize_body(body), is_final=False).SerializeToString())
    session.chunk_count += 1


_SENTINEL = object()

# Event-loop yield policy for the async-generator consume loop. A
# no-await async generator would otherwise monopolize the loop (every awaited
# op in the loop body completes synchronously for a plain model). The clock
# is checked only every N chunks (amortized ~2.5ns/chunk), and the loop
# yields only when it has run longer than the threshold without suspending.
_LOOP_YIELD_CHECK_CHUNKS = 16
_LOOP_YIELD_INTERVAL_SECS = 0.001


def _next_or_sentinel(generator):
    try:
        return next(generator)
    except StopIteration:
        return _SENTINEL


async def _process_stream_chunk(
    lit_api: LitAPI, pipe: Pipeline, ctx: RequestContext, output: Any,
    stream_id: str, socket, log: logging.Logger,
    stats: dict[str, int] | None = None,
) -> bool:
    """Run postprocess for one chunk and send it.  Returns False if the
    stream should stop (early return sent, or an error was emitted)."""
    ctx.output = output
    ctx.early = None
    try:
        await pipe.postprocess(ctx)
    except HTTPException as e:
        log.warning("stream encode rejected for %s: %s", stream_id, e.detail)
        await _handle_stream_error(pipe, ctx, e, socket, stream_id, lit_api, log,
                                    detail=e.detail, error_type=e.error_type,
                                    code=e.code, param=e.param)
        return False
    except Exception as e:
        log.error("encode failed for stream %s: %s", stream_id, _format_exc_brief(e))
        await _handle_stream_error(pipe, ctx, e, socket, stream_id, lit_api, log,
                                    detail=f"encode failed: {e}")
        return False
    if ctx.early is not None:
        # An early frame counts as 1 chunk (stats not yet incremented).
        await _send_stream_early(socket, stream_id, ctx.early, lit_api,
                                 tokens_generated=stats["chunks"] + 1 if stats else None)
        await pipe.run_on_stream_close(ctx, "done")
        return False
    body, _ = unwrap_response(ctx.response)
    chunk_bytes = serialize_body(body)
    if stats is not None:
        stats["chunks"] += 1
        stats["bytes"] += len(chunk_bytes)
    await socket.send(_make_stream_chunk(stream_id, chunk_bytes, is_final=False).SerializeToString())
    return True


def _deadline_passed(ctx: RequestContext) -> bool:
    """True when the per-request deadline (UNIX ns) has passed.

    ``None`` (no deadline) → False (unbounded, behavior unchanged). Wall-clock
    comparison because ``deadline_unix_ns`` is an absolute UNIX timestamp.
    """
    ns = ctx.meta.deadline_unix_ns
    return ns is not None and time.time_ns() >= ns


async def _consume_stream(
    lit_api: LitAPI,
    pipe: Pipeline,
    generator,
    stream_id: str,
    socket,
    log: logging.Logger,
    ctx: RequestContext,
):
    """Consume a sync or async generator; sends chunks + a terminal frame.

    Drives on_stream_close once: 'done' (normal end), 'error' (stage failure
    or a server deadline cut), or 'cancel' (client disconnect / cancel).
    ``ctx.stream_stats`` accumulates chunk count / total bytes for the run.
    """
    stats = {"chunks": 0, "bytes": 0}
    ctx.stream_stats = stats
    deadline_cut = False
    try:
        # Async generators and custom async iterators both expose __aiter__;
        # anything else is consumed as a sync iterator on the gen thread.
        if hasattr(generator, "__aiter__"):
            loop = asyncio.get_running_loop()
            last_yield = loop.time()
            since_check = 0
            async for output in generator:
                if not await _process_stream_chunk(lit_api, pipe, ctx, output, stream_id, socket, log, stats):
                    return
                # Cooperative check between chunks — stop
                # emitting once the deadline has passed (best-effort resource
                # release; the server also hard-closes the stream).
                if _deadline_passed(ctx):
                    log.info("stream %s stopping: deadline reached", stream_id)
                    deadline_cut = True
                    break
                # Bounded loop yield — a no-await generator must not
                # starve recv / heartbeat / watchdog / task.cancel().
                since_check += 1
                if since_check >= _LOOP_YIELD_CHECK_CHUNKS:
                    since_check = 0
                    if loop.time() - last_yield > _LOOP_YIELD_INTERVAL_SECS:
                        await asyncio.sleep(0)
                        last_yield = loop.time()
        else:
            while True:
                output = await pipe.run_blocking(_next_or_sentinel, generator)
                if output is _SENTINEL:
                    break
                if not await _process_stream_chunk(lit_api, pipe, ctx, output, stream_id, socket, log, stats):
                    return
                if _deadline_passed(ctx):
                    log.info("stream %s stopping: deadline reached", stream_id)
                    deadline_cut = True
                    break
    except asyncio.CancelledError:
        # Propagate cancellation; the source is closed in the finally below
        # (fire-and-forget: awaiting close behind a blocked next() on
        # the single lite-gen thread would wedge this task).
        await pipe.run_on_stream_close(ctx, "cancel")
        # Cancelled streams emit no terminal metrics carrier; discard the
        # buffer after the close hook so it cannot leak into a later request.
        collect_metrics(lit_api)
        raise
    except HTTPException as e:
        log.warning("stream_predict rejected for %s: %s", stream_id, e.detail)
        await _handle_stream_error(pipe, ctx, e, socket, stream_id, lit_api, log,
                                    detail=e.detail, error_type=e.error_type,
                                    code=e.code, param=e.param)
        return
    except Exception as e:
        log.error("stream_predict error for %s: %s", stream_id, _format_exc_brief(e))
        await _handle_stream_error(pipe, ctx, e, socket, stream_id, lit_api, log,
                                    detail=str(e))
        return
    finally:
        # Every exit — early return, error, deadline cut, cancel, or normal
        # exhaustion — closes the source deterministically (idempotent once
        # exhausted), not just the cancel path.
        _close_stream_source(generator, pipe, log, stream_id)

    if deadline_cut:
        # A deadline cut is an abnormal termination (server-imposed time
        # limit), not normal completion → StreamError + reason='error'.
        # (Previously this fell through to StreamDone, hiding the cut as
        # success — fixed alongside the on_stream_close deadline→error map.)
        await socket.send(_make_stream_error(
            stream_id, "deadline exceeded", error_type="deadline_exceeded").SerializeToString())
        await pipe.run_on_stream_close(ctx, "error")
        # No terminal metrics carrier on a cut stream; drain after the close
        # hook so the values cannot leak into a later request.
        collect_metrics(lit_api)
        return
    metrics = collect_metrics(lit_api, tokens_generated=stats["chunks"])
    await socket.send(_make_stream_done(stream_id, metrics).SerializeToString())
    await pipe.run_on_stream_close(ctx, "done")


