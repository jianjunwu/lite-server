"""Single / batch / custom-route / file-change request dispatch.

Split out of ``inference.py`` — pure move, no
behavior change. Public import paths through ``inference.py`` are preserved
via its bottom re-export block.
"""

import asyncio
import logging
import time
import traceback
from dataclasses import replace
from typing import Any

from lite_server import _json
from lite_server.api import LitAPI, metric_scope
from lite_server.chat import ChatRequest, CompletionRequest, EmbeddingRequest
from lite_server.context import (
    Headers,
    RequestContext,
    RequestMeta,
    RouteCancelSignal,
    request_context,
    route_cancel_scope,
)
from lite_server.exceptions import HTTPException, RequestCancelled
from lite_server.pipeline import (
    Pipeline,
    _is_json_content_type,
    collect_metrics,
    extract_response_meta,
    serialize_body,
    unwrap_response,
)
from lite_server.proto import (
    BatchItemResponse,
    BatchRequest,
    BatchResponse,
    Request,
    Response,
    SingleResponse,
    Status,
)
from lite_server.response import _run_background_task
from lite_server.worker.cancel import CANCEL_REGISTRY
from lite_server.worker.common import (
    _build_single_response,
    _error_origin,
    _format_exc_brief,
    _format_exc_full,
    _get_pipeline,
    _is_health_probe,
    _make_error_response,
    _make_status,
    _merge_err_headers,
    _meta_from_proto,
    _parse_json_payload,
    _report_response_usage,
)
from lite_server.worker.streaming import _send_route_stream

async def _handle_route_call(
    lit_api: LitAPI, uid: str, request: Request, meta: RequestMeta, socket,
    log: logging.Logger, active_streams: dict | None = None,
) -> Response | None:
    """Dispatch a ``route_call`` to its discovered ``@route`` handler.

    Reuses ``Pipeline.run_route`` (before_decode_request → handler → after_encode_response, with
    on_error on failure). The handler result is encoded as a ``SingleResponse``
    (routes and inference share the response shape).
    ``ctx.server`` carries the worker-level ``ServerProxy`` (built at startup
    from ``--server-http``); ``None`` when the server did not pass one (e.g.
    unix-socket HTTP deployments or standalone runs).

    A handler returning ``StreamingResponse`` instead streams inline over
    ``socket`` (start → chunks → done, stream_id == uid) and this returns
    ``None`` — the caller must not send a further reply. The streaming task
    is registered in *active_streams* (when given) so a StreamCancel can
    terminate the generator.
    """
    response, _background = await _dispatch_route_call(
        lit_api, uid, request, meta, socket, log,
        active_streams=active_streams,
    )
    return response


async def _dispatch_route_call(
    lit_api: LitAPI, uid: str, request: Request, meta: RequestMeta, socket,
    log: logging.Logger, active_streams: dict | None = None,
) -> tuple[Response | None, Any]:
    """Route dispatch returning ``(response, background)`` for the caller.

    The background task is only non-None for a unary route response; the
    streaming path runs its own background after the Done frame.
    """
    from lite_server.response import StreamingResponse

    rc = request.route_call
    handlers = getattr(lit_api, "_route_handlers", {})
    route_pipe = getattr(lit_api, "_route_pipeline", None)
    entry = handlers.get(meta.route)
    if entry is None or route_pipe is None:
        return _make_error_response(
            uid, f"No route handler for {meta.route!r}", status_code=404
        ), None
    handler, _methods = entry
    # Route bodies are JSON by contract (ctx.request is the parsed body — see
    # examples/06_custom_route). The Rust edge forwards the route body as raw
    # bytes with no JSON validation (src/http/handlers/custom_routes.rs), so
    # this is the only parser: a malformed body must be a client error, not a
    # 500. _parse_json_payload raises HTTPException(400) on bad JSON; a
    # declared non-JSON content type is delivered as raw bytes, mirroring
    # Pipeline.run_single, and a missing content type defaults to JSON.
    if rc.data and not _is_json_content_type(meta.headers.get("content-type", "application/json")):
        body = rc.data
    else:
        body = _parse_json_payload(rc.data)
    ctx = RequestContext(meta=meta, request=body)
    # Route requests are cancellable like the inference paths: the probe lets
    # a handler observe the core's cancel, and the signal below carries that
    # cancellation into a sync handler's worker thread.
    ctx._cancel_check = lambda: CANCEL_REGISTRY.is_cancelled(uid)
    ctx.state["path_params"] = (
        dict(request.meta.path_params) if request.HasField("meta") else {}
    )
    ctx.server = getattr(lit_api, "_server_proxy", None)
    cancel_signal = RouteCancelSignal()
    try:
        # The scope must cover stream consumption as well as the handler call:
        # sync StreamingResponse generators are pulled on a context-copying
        # thread, so they only see the signal if it is still bound here.
        with route_cancel_scope(cancel_signal):
            await route_pipe.run_route(ctx, handler)
            if isinstance(ctx.early, StreamingResponse):
                # Register BEFORE the start frame: a cancel arriving while the
                # handler yields must find the consuming task, not be dropped.
                if active_streams is not None:
                    task = asyncio.current_task()
                    if task is not None:
                        active_streams[uid] = task
                try:
                    await _send_route_stream(
                        socket, uid, ctx.early, ctx, route_pipe, log,
                        active_streams=active_streams, lit_api=lit_api,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    # The response head is already on the wire; a transport
                    # failure during streaming cannot be recovered by sending
                    # a unary error reply (that would corrupt the stream). Log
                    # and terminate.
                    log.warning("route stream %s transport failed: %s",
                                uid, _format_exc_brief(e))
                finally:
                    if active_streams is not None:
                        active_streams.pop(uid, None)
                return None, None
    except asyncio.CancelledError:
        # The handler and generator threads cannot be cancelled directly;
        # signal them so a blocking loopback inference can abort its socket.
        cancel_signal.cancel()
        raise
    return _build_route_response(uid, ctx, lit_api), ctx.background


def _build_route_response(uid: str, ctx: RequestContext,
                          lit_api: LitAPI | None = None) -> Response:
    """Encode a route handler's result (ctx.early / ctx.response) as a
    ``SingleResponse``. Mirrors how inference packs SingleResponse, but the
    route handler's ``Response`` (status_code / media_type / headers) is
    honored directly rather than extracted from header conventions.

    ``lit_api`` lets the success path carry the request-scoped metrics the
    handler reported (``report_metric``). It is optional for callers that
    only encode a context (e.g. unit tests) and have no worker buffer.
    """
    from lite_server.response import Response as LiteResponse

    early = ctx.early
    if isinstance(early, LiteResponse):
        status_code = early.status_code
        media_type = early.media_type or "application/json"
        headers = dict(early.headers)
        content = early.content
        ctx.background = early.background
    else:
        # Bare return value → JSON body, 200.
        status_code = 200
        media_type = "application/json"
        headers = {}
        content = ctx.response
        ctx.background = None
    # Merge ctx.response_headers (e.g. from Cors): explicit headers win,
    # same priority as Pipeline.finalize().
    merged = dict(ctx.response_headers or {})
    merged.update(headers)
    headers = merged

    data = serialize_body(content)
    # Status.code reflects pipeline execution ("Ok" = no exception), separate
    # from the HTTP status_code the handler chose (may be 4xx/5xx).
    single = SingleResponse(
        data=data,
        status=_make_status(True),
        status_code=status_code,
        media_type=media_type,
    )
    for k, v in headers.items():
        single.headers[str(k)] = str(v)
    metrics = collect_metrics(lit_api) if lit_api is not None else None
    return Response(uid=uid, single=single, metrics=metrics)


async def _handle_chat(
    lit_api: LitAPI, uid: str, data: bytes, meta: RequestMeta
) -> Response:
    """Dispatch a typed OpenAI chat request to ``ChatAPI.chat``.

    The Rust server owns validation, response framing, and usage formatting;
    the model returns a :class:`ChatResponse`. Exceptions bubble up to the
    shared exception mapping in :func:`_handle_request_async`.
    """
    request = ChatRequest.from_wire(_parse_json_payload(data))
    ctx = RequestContext(meta=meta)
    # The uid was registered by the dispatcher; bind the cooperative cancel
    # probe so the model sees the same ctx.cancelled() contract as the native
    # unary path.
    ctx._cancel_check = lambda: CANCEL_REGISTRY.is_cancelled(uid)
    response = await lit_api.chat(request, ctx)
    _report_response_usage(lit_api, response)
    return Response(
        uid=uid,
        single=SingleResponse(
            data=_json.dumps(response.to_wire()),
            status=_make_status(True),
        ),
        metrics=collect_metrics(lit_api),
    )


async def _handle_openai_typed(
    lit_api: LitAPI,
    uid: str,
    data: bytes,
    meta: RequestMeta,
    request_type,
    method: str,
) -> Response:
    """Dispatch one typed OpenAI request whose surface takes a single result.

    ``request_type`` is the wire contract (completion/embedding) and
    ``method`` is the model method; both halves are serialized by the server.
    """
    request = request_type.from_wire(_parse_json_payload(data))
    ctx = RequestContext(meta=meta)
    # Same cooperative cancel binding as chat / native unary.
    ctx._cancel_check = lambda: CANCEL_REGISTRY.is_cancelled(uid)
    response = await getattr(lit_api, method)(request, ctx)
    _report_response_usage(lit_api, response)
    return Response(
        uid=uid,
        single=SingleResponse(
            data=_json.dumps(response.to_wire()),
            status=_make_status(True),
        ),
        metrics=collect_metrics(lit_api),
    )


def _deadline_elapsed(meta: RequestMeta) -> bool:
    """True when the attempt's absolute deadline has already passed."""
    return (
        meta.deadline_unix_ns is not None
        and time.time_ns() >= meta.deadline_unix_ns
    )


async def _handle_request_async(lit_api: LitAPI, request: Request, socket,
                                log: logging.Logger,
                                active_streams: dict | None = None):
    """Process a single request (single / batch) asynchronously.

    *active_streams* (when given) gains the consuming task for every
    ``route_call`` so a StreamCancel — client disconnect / server reclaim —
    reaches the handler, including the window before the reply shape is
    known. The entry is removed before the response is sent.

    The caller runs this as one task per request, so binding the request's
    correlation snapshot here covers the whole unary/batch/route path without
    leaking into concurrent requests. A fresh metric scope is installed for
    the same lifetime: one logical request (a batch stays one aggregate)
    owns its ``report_metric`` / ``report_token_usage`` reports, so
    concurrent requests cannot drain each other's usage.
    """
    uid = request.uid
    meta = _meta_from_proto(request.meta) if request.HasField("meta") else RequestMeta(
        route="", headers=Headers(), client_ip="", request_id="", timestamp_ns=0,
    )
    with request_context(meta):
        with metric_scope():
            await _handle_request_in_context(
                lit_api, request, socket, log, uid, meta, active_streams,
            )


async def _handle_request_in_context(lit_api: LitAPI, request: Request, socket,
                                     log: logging.Logger, uid: str,
                                     meta: RequestMeta,
                                     active_streams: dict | None = None):
    """Process one request with its correlation context already bound."""
    # The server has already returned to the client at this point; running the
    # model would only burn compute whose result nobody can receive.
    if _deadline_elapsed(meta):
        await socket.send(
            _make_error_response(
                uid,
                "request deadline elapsed before dispatch",
                status_code=504,
                error_type="server_error",
                code="deadline_exceeded",
                origin="cancel",
            ).SerializeToString()
        )
        return
    pipe = _get_pipeline(lit_api)
    background = None

    # Health probes are answered directly below; they must not enter the
    # cancellation registry (no model work to stop). Every other path is
    # registered before dispatch so a cancel frame arriving mid-flight finds
    # the uid, and unregistered in the finally.
    is_health_probe = request.HasField("single") and _is_health_probe(meta)
    registered_uid = not is_health_probe
    if registered_uid:
        CANCEL_REGISTRY.register(uid)

    try:
        if request.HasField("route_call"):
            # Register the request task before the handler runs: the Rust
            # route path can send StreamCancel while the handler is still
            # producing its first frame. The streaming path re-registers the
            # same task (no-op) and deregisters terminal-first.
            if active_streams is not None:
                task = asyncio.current_task()
                if task is not None:
                    active_streams[uid] = task
            try:
                response, background = await _dispatch_route_call(
                    lit_api, uid, request, meta, socket, log,
                    active_streams=active_streams,
                )
            finally:
                if active_streams is not None:
                    active_streams.pop(uid, None)
            if response is None:
                return  # streaming route already replied inline over socket

        elif request.HasField("single"):
            operation = (
                request.meta.operation
                if request.HasField("meta") and request.meta.HasField("operation")
                else ""
            )
            if operation == "chat":
                # Typed OpenAI path: the payload is a serialized ChatRequest
                # and the model implements ChatAPI.chat. Exceptions propagate
                # to the shared HTTPException/Exception mapping below.
                response = await _handle_chat(
                    lit_api, uid, request.single.data, meta
                )
            elif operation == "completions":
                response = await _handle_openai_typed(
                    lit_api, uid, request.single.data, meta,
                    CompletionRequest, "completion",
                )
            elif operation == "embeddings":
                response = await _handle_openai_typed(
                    lit_api, uid, request.single.data, meta,
                    EmbeddingRequest, "embeddings",
                )
            # Health check: explicit probe marker → skip predict
            # pipeline. An empty body alone is NOT a probe signal — real
            # empty-body requests (e.g. gRPC Infer with no data) run the
            # pipeline and get the model's actual answer/error.
            elif _is_health_probe(meta):
                response = Response(
                    uid=uid,
                    single=SingleResponse(data=b"{}", status=_make_status(True)),
                )
            else:
                # Pass a ctx so finalize can hand back the Response.background
                # selected for this request.
                ctx = RequestContext(meta=meta, request={}, mode="unary")
                ctx._cancel_check = lambda: CANCEL_REGISTRY.is_cancelled(uid)
                resp_bytes, status, metrics, resp_headers = await pipe.run_single(
                    request.single.data, meta, ctx=ctx
                )
                response = _build_single_response(uid, resp_bytes, status, resp_headers, metrics)
                background = ctx.background

        elif request.HasField("batch"):
            response = await _handle_batch(pipe, uid, request.batch, meta, lit_api, log)

        elif request.HasField("file_changed"):
            response = _handle_file_changed(lit_api, uid, request.file_changed, log)

        else:
            response = _make_error_response(
                uid, "Unsupported payload type", origin="worker"
            )

    except HTTPException as e:
        log.warning("async request %s rejected: %s", uid, e.detail)
        background = None
        # Error responses have no metrics carrier; drain the shared per-worker
        # buffer so values reported before the failure (unary / route / typed
        # exits all funnel here) cannot pile up or leak into the next success.
        collect_metrics(lit_api)
        # Merge response headers: ctx.response_headers (threaded onto the
        # exception by run_single as _response_headers) first, then
        # the exception's own headers (e.g. Retry-After) win.
        hdrs = dict(getattr(e, "_response_headers", None) or {})
        if e.headers:
            hdrs.update(e.headers)
        response = _make_error_response(
            uid, e.detail, status_code=e.status_code, error_type=e.error_type,
            code=e.code, param=e.param, headers=hdrs or None,
            origin=_error_origin(e),
        )
    except Exception as e:
        # One ERROR line: message + where it raised (deepest frame) plus the
        # newline-escaped full traceback. The escape keeps the whole failure in
        # one event for the Rust stderr forwarder, which splits on newlines.
        log.error(
            "async request %s failed: %s traceback=%s",
            uid, _format_exc_brief(e), _format_exc_full(e),
        )
        background = None
        collect_metrics(lit_api)
        hdrs = dict(getattr(e, "_response_headers", None) or {})
        response = _make_error_response(
            uid, f"{type(e).__name__}: {e}", headers=hdrs or None,
            origin="internal",
        )
    finally:
        if registered_uid:
            CANCEL_REGISTRY.unregister(uid)

    # The response is on the wire only once this returns; a failed or
    # cancelled send propagates and skips the background task.
    await socket.send(response.SerializeToString())
    await _run_background_task(background, log)


def _handle_file_changed(lit_api: LitAPI, uid: str, fc, log: logging.Logger) -> Response:
    """Dispatch a FILE_CHANGED notification to the model's on_file_changed hook.

    Reply contract: data = {"handled": bool}; the server falls back to a
    full worker restart unless every worker of the version replies
    handled=true. A hook exception is logged and reported as handled=false —
    never an error status: the restart fallback IS the error handling.

    The hook runs synchronously on the worker event loop (same as sync
    predict stages): heavy refresh work blocks inference for its duration,
    and refreshing weights while requests are in flight is the model
    author's responsibility.
    """
    # Python source cannot be replaced in a live interpreter. A source change
    # is restart-only by contract, even if the model hook claims it handled
    # the change; weight/config reloads keep the in-process path.
    source_changed = any(path.endswith(".py") for path in fc.paths)
    if source_changed:
        log.info("source change detected; restarting the worker instead of hot reload")
        handled = False
    else:
        try:
            handled = lit_api.on_file_changed(list(fc.paths)) is not None
        except Exception as e:
            log.error("on_file_changed failed: %s", _format_exc_brief(e))
            handled = False
    return Response(
        uid=uid,
        single=SingleResponse(
            data=_json.dumps({"handled": handled}),
            status=_make_status(True),
        ),
    )


def _make_batch_item_error(item_uid: str, err: Exception,
                           headers: dict[str, str] | None) -> BatchItemResponse:
    """Failed batch item, unary parity: carry the numeric HTTP status
    code in BOTH the ``status_code`` field and ``Status.message`` — the Rust
    side restores it via ``msg.parse::<u16>()``, and a non-numeric message
    (the raw exception text) falls into the sanitized-500 branch. Body shape
    matches ``_make_error_response`` (code/param always present, null when
    unset)."""
    if isinstance(err, HTTPException):
        status_code = err.status_code
        error_type = err.error_type
        message = err.detail
        code, param = err.code, err.param
    else:
        status_code = 500
        error_type = "server_error"
        message = str(err)
        code = param = None
    error_dict = {
        "type": error_type or "model_error",
        "message": message,
        "code": code,
        "param": param,
    }
    bir = BatchItemResponse(
        uid=item_uid,
        data=_json.dumps({"error": error_dict}),
        status=_make_status(False, str(status_code)),
        status_code=status_code,
    )
    bir.error_origin = _error_origin(err)
    if headers:
        bir.headers.update(headers)
    return bir


async def _handle_batch(pipe: Pipeline, uid: str, batch: BatchRequest,
                        meta: RequestMeta, lit_api: LitAPI,
                        log: logging.Logger) -> Response:
    """Register the batch item uids, then run the per-item pipeline.

    Every item uid enters the cancellation registry for the duration of the
    batch so a cancel frame can mark individual items; siblings keep running.
    """
    item_uids = [item.uid for item in batch.items]
    for item_uid in item_uids:
        CANCEL_REGISTRY.register(item_uid)
    try:
        return await _handle_batch_inner(pipe, uid, batch, meta, lit_api, log)
    finally:
        for item_uid in item_uids:
            CANCEL_REGISTRY.unregister(item_uid)


async def _handle_batch_inner(pipe: Pipeline, uid: str, batch: BatchRequest,
                              meta: RequestMeta, lit_api: LitAPI,
                              log: logging.Logger) -> Response:
    """Batch request: per-item preprocess → batched predict → per-item postprocess.

    Each item carries its own status_code, media_type, and headers via
    class:`BatchItemResponse` fields — no batch-level header merging.
    """
    error_map: dict[str, Exception] = {}
    # item_uid → response headers to attach to a failed item
    err_headers_map: dict[str, dict[str, str] | None] = {}
    # (item_uid → (body_bytes, status_code, media_type, headers))
    final_map: dict[str, tuple[bytes, int, str, dict[str, str] | None]] = {}
    ctx_map: dict[str, RequestContext] = {}

    def _store_result(item_uid: str, body: Any, headers: dict[str, str] | None) -> None:
        sc, mt, clean = extract_response_meta(headers)
        final_map[item_uid] = (serialize_body(body), sc, mt, clean)

    # per-item before_decode_request → decode → after_decode_request
    # Missing Content-Type defaults to JSON via .get's default;
    # meta.headers is the read-only Headers class — no mutation.
    # An item carrying its own wire meta (sequence identity/lifecycle markers)
    # gets a ctx built from that meta; items without one share the outer batch
    # meta, exactly as before the per-item field existed. The item uid always
    # wins as the request id (Rust handle_batch parity): the meta's own
    # request_id names the logical request, while ctx attribution is per item.
    content_type = meta.headers.get("content-type", "application/json")
    for item in batch.items:
        item_meta = _meta_from_proto(item.meta) if item.HasField("meta") else meta
        ctx = RequestContext(
            meta=replace(item_meta, request_id=item.uid),
            request={},
            mode="batch",
        )
        ctx._cancel_check = lambda item_uid=item.uid: CANCEL_REGISTRY.is_cancelled(item_uid)
        # A cancellation that landed before preprocess fails only this item;
        # its siblings keep their worker slot.
        if CANCEL_REGISTRY.is_cancelled(item.uid):
            error_map[item.uid] = RequestCancelled()
            continue
        try:
            if _is_json_content_type(content_type):
                ctx.request = _parse_json_payload(item.data)
            else:
                ctx.request = item.data  # raw bytes
            await pipe.preprocess(ctx)
        except RequestCancelled as e:
            error_map[item.uid] = e
            continue
        except Exception as e:
            log.error(
                "batch item %s preprocess failed: %s traceback=%s",
                item.uid, _format_exc_brief(e), _format_exc_full(e),
            )
            await pipe.run_on_error(ctx, e)
            err_headers_map[item.uid] = _merge_err_headers(ctx, e)
            error_map[item.uid] = e
            continue
        if ctx.early is not None:
            body, headers = unwrap_response(ctx.early)
            _store_result(item.uid, body, headers)
            continue
        ctx_map[item.uid] = ctx

    # batch → predict → unbatch (or per-item fallback)
    if ctx_map and pipe.has_batch_methods:
        decoded_uids = list(ctx_map.keys())
        try:
            # ctx_list items are the same ctx_map objects, so per-item state
            # set inside batch/predict/unbatch stays visible to postprocess.
            ctx_list = [ctx_map[u] for u in decoded_uids]
            outputs = await pipe.batch_predict(
                [ctx_map[u].input for u in decoded_uids], ctx_list
            )
            for u, out in zip(decoded_uids, outputs):
                ctx_map[u].output = out
            # A cancel that landed mid-predict overrides that item with the
            # cancellation error; the other items still return their results.
            for u in decoded_uids:
                if CANCEL_REGISTRY.is_cancelled(u):
                    error_map[u] = RequestCancelled()
        except Exception as e:
            log.error(
                "batch predict failed: %s traceback=%s",
                _format_exc_brief(e), _format_exc_full(e),
            )
            for u in decoded_uids:
                await pipe.run_on_error(ctx_map[u], e)
                err_headers_map[u] = _merge_err_headers(ctx_map[u], e)
                error_map[u] = e
    else:
        results = await asyncio.gather(
            *(pipe.predict_value(ctx_map[u]) for u in ctx_map),
            return_exceptions=True,
        )
        for u, result in zip(list(ctx_map.keys()), results):
            if isinstance(result, RequestCancelled):
                # Cancellation is control flow; on_error must not run.
                error_map[u] = result
            elif isinstance(result, Exception):
                log.error(
                    "predict failed for %s: %s traceback=%s",
                    u, _format_exc_brief(result), _format_exc_full(result),
                )
                await pipe.run_on_error(ctx_map[u], result)
                err_headers_map[u] = _merge_err_headers(ctx_map[u], result)
                error_map[u] = result

    # per-item after_predict → encode → after_encode_response
    for item_uid, ctx in ctx_map.items():
        if item_uid in error_map:
            continue
        try:
            if ctx.early is None:
                await pipe.postprocess(ctx)
        except RequestCancelled as e:
            error_map[item_uid] = e
            continue
        except Exception as e:
            log.error(
                "batch item %s postprocess failed: %s traceback=%s",
                item_uid, _format_exc_brief(e), _format_exc_full(e),
            )
            await pipe.run_on_error(ctx, e)
            err_headers_map[item_uid] = _merge_err_headers(ctx, e)
            error_map[item_uid] = e
            continue
        value = ctx.early if ctx.early is not None else ctx.response
        body, headers = unwrap_response(value)
        _store_result(item_uid, body, headers)

    # assemble BatchResponse — per-item fields, no batch headers
    items = []
    for item in batch.items:
        item_uid = item.uid
        if item_uid in final_map:
            body_bytes, sc, mt, hdrs = final_map[item_uid]
            bir = BatchItemResponse(
                uid=item_uid,
                data=body_bytes,
                status=_make_status(True),
                status_code=sc,
                media_type=mt or "",
            )
            if hdrs:
                bir.headers.update(hdrs)
            items.append(bir)
        else:
            err = error_map.get(item_uid, Exception("unknown error"))
            items.append(_make_batch_item_error(item_uid, err, err_headers_map.get(item_uid)))

    metrics = collect_metrics(lit_api)
    # BatchResponse.headers is retained for wire compatibility but no
    # longer populated — per-item headers carry everything.
    batch_resp = BatchResponse(items=items)
    return Response(uid=uid, batch=batch_resp, metrics=metrics)


