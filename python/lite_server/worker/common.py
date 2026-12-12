"""Shared helpers for the worker request path: protobuf frame builders,
JSON payload parsing, error formatting, and pipeline lookup.

Split out of ``inference.py`` as the leaf module
of the worker package — ``inference`` / ``dispatch`` / ``streaming`` /
``cb_loop`` all import from here, so there are no import cycles.
"""

import json
import traceback
from typing import Any

from lite_server import _json
from lite_server.api import LitAPI
from lite_server.context import Headers, RequestContext, RequestMeta
from lite_server.exceptions import HTTPException, RequestCancelled
from lite_server.pipeline import Pipeline, extract_response_meta

# Single implementation lives in pipeline; re-exported under the
# historical worker-side name so dispatch/streaming/inference imports are
# unchanged.
from lite_server.pipeline import _parse_request_json as _parse_json_payload  # noqa: F401
from lite_server.proto import (
    Response,
    SingleResponse,
    Status,
    StreamChunkResponse,
    StreamDone,
    StreamError,
    StreamResponse,
)

def _get_pipeline(lit_api: LitAPI) -> Pipeline:
    """Return the instance's Pipeline, building an empty one on demand.

    ``load_litapi`` always builds the pipeline; the fallback keeps tests and
    direct handler use working without the full loader.
    """
    pipe = getattr(lit_api, "_pipeline", None)
    if pipe is None:
        pipe = Pipeline.build(lit_api, [])
        lit_api._pipeline = pipe
    return pipe




def _report_response_usage(lit_api: LitAPI, response: Any) -> None:
    """Mirror a typed OpenAI response's Usage into the worker metrics channel.

    A backend that returns ``usage`` (``prompt_tokens`` / ``completion_tokens``
    on chat/completion responses, ``prompt_tokens`` on embeddings) has already
    counted tokens; report them as exact input/output usage so the core can
    export them. Responses without a Usage object contribute nothing — absence
    stays absence. A model that reports usage explicitly should not also attach
    a Usage object to the same response.
    """
    usage = getattr(response, "usage", None)
    if usage is None:
        return
    report = getattr(lit_api, "report_token_usage", None)
    if report is None:  # ChatAPI-only test doubles keep working
        return
    report(
        input_tokens=getattr(usage, "prompt_tokens", None),
        output_tokens=getattr(usage, "completion_tokens", None),
    )


def _make_status(ok: bool, message: str = "") -> Status:
    return Status(code="Ok" if ok else "Error", message=message)


# Health probes are identified by this explicit meta marker (set by the
# Rust health checker), NOT inferred from an empty body — an empty-body real
# request (e.g. gRPC Infer with no data) runs the pipeline like any other.
PROBE_HEADER = "x-lite-probe"
PROBE_VALUE = "health-check"


def _is_health_probe(meta: RequestMeta) -> bool:
    """True iff the request is a server health probe (explicit marker)."""
    return meta.headers.get(PROBE_HEADER) == PROBE_VALUE


def _make_error_response(uid: str, message: str,
                         status_code: int | None = None,
                         error_type: str | None = None,
                         code: str | None = None,
                         param: str | None = None,
                         headers: dict[str, str] | None = None,
                         origin: str | None = None) -> Response:
    # Default unexpected worker exceptions to a structured 500 server_error.
    # The numeric HTTP status code in both Status.message and status_code lets
    # the Rust side rebuild a model-level error, while ``origin`` tells it
    # whether that detail may reach the client and whether retrying the
    # identical request can help. WorkerCrashed stays reserved for cases where
    # the worker process is actually dead.
    if status_code is None:
        status_code = 500
        if error_type is None:
            error_type = "server_error"
    # Four-field error body contract: code/param are always present (null
    # when unset), matching the Rust HTTP error response shape.
    error_dict: dict = {
        "type": error_type or "model_error",
        "message": message,
        "code": code,
        "param": param,
    }
    data = _json.dumps({"error": error_dict})
    status = Status(code="Error", message=str(status_code))
    # Unary parity with the batch path (_make_batch_item_error): the
    # numeric HTTP status code also goes in the ``status_code`` field. The
    # Rust classifier keys on that field to forward a 4xx verbatim (no retry,
    # not counted as a worker error); ``Status.message`` alone left it at 0.
    single = SingleResponse(data=data, status=status, status_code=status_code)
    if origin is not None:
        single.error_origin = origin
    if headers:
        single.headers.update({str(k): str(v) for k, v in headers.items()})
    return Response(uid=uid, single=single)


def _error_origin(exc: BaseException) -> str:
    """Classify an exception for the core's retry/ejection policy.

    Cancellation is cooperative control flow, an explicit ``HTTPException`` is
    the author declaring the failure, and anything else is an unexpected
    exception in model code. Infrastructure failures are classified at their
    own call sites as ``"worker"``.
    """
    if isinstance(exc, RequestCancelled):
        return "cancel"
    if isinstance(exc, HTTPException):
        return "model"
    return "internal"


def _merge_err_headers(ctx: RequestContext, e: Exception) -> dict[str, str] | None:
    """Headers to attach to an error frame: ctx.response_headers (e.g. from a
    Cors callback) first, then the exception's own headers (e.g. Retry-After
    on 429/503) win. Returns None when neither is set."""
    hdrs = dict(ctx.response_headers)
    extra = getattr(e, "headers", None)
    if extra:
        hdrs.update(extra)
    return hdrs or None


def _format_exc_brief(exc: BaseException) -> str:
    """Exception type, message, and where it raised — on one short line.

    Used alongside :func:`_format_exc_full` so a failure can be located (the
    deepest frame is almost always the user's model.py). The full traceback
    stays separate because the Rust stderr forwarder splits on newlines: it is
    newline-escaped and bounded before it joins the same single log event.
    """
    frames = traceback.extract_tb(exc.__traceback__) if exc.__traceback__ else []
    if frames:
        fr = frames[-1]
        return f"{type(exc).__name__}: {exc} @ {fr.filename}:{fr.lineno} in {fr.name}"
    return f"{type(exc).__name__}: {exc}"


def _format_exc_full(exc: BaseException, limit: int = 8192) -> str:
    """The full traceback as one bounded line.

    Newlines are escaped as ``\\n`` because the Rust stderr forwarder splits
    on newlines — an unescaped traceback would become many log events. The
    result is truncated to *limit* characters so one pathological stack cannot
    flood the log pipeline.
    """
    try:
        # Format the exception passed in, not the one currently being handled:
        # collected failures (asyncio.gather with return_exceptions=True) are
        # formatted outside any except block, where format_exc() renders
        # "NoneType: None" and loses the diagnostic.
        if exc.__traceback__ is not None:
            text = "".join(
                traceback.format_exception(type(exc), exc, exc.__traceback__))
        else:
            text = "".join(traceback.format_exception_only(type(exc), exc))
    except Exception:  # pragma: no cover - traceback formatting is robust
        text = f"{type(exc).__name__}: {exc}"
    text = text.rstrip("\n")
    if len(text) > limit:
        text = text[:limit] + "...<truncated>"
    return text.replace("\n", "\\n")


def _make_stream_error(stream_id: str, message: str,
                       error_type: str | None = None,
                       code: str | None = None,
                       param: str | None = None) -> Response:
    if error_type is not None:
        # Structured error for model-level HTTPException in streaming.
        # The StreamError.message contains a JSON object that the Rust/tonic
        # side parses to produce a structured error event.
        # code/param are always present (null when unset) — see _make_error_response.
        error_dict: dict = {
            "type": error_type,
            "message": message,
            "code": code,
            "param": param,
        }
        msg = json.dumps({"error": error_dict})
    else:
        msg = message
    return Response(
        uid=f"stream-error-{stream_id}",
        stream=StreamResponse(
            stream_id=stream_id,
            error=StreamError(message=msg),
        ),
    )


def _make_stream_chunk(stream_id: str, data: bytes, is_final: bool = False) -> Response:
    return Response(
        uid=f"stream-chunk-{stream_id}",
        stream=StreamResponse(
            stream_id=stream_id,
            chunk=StreamChunkResponse(data=data, is_final=is_final),
        ),
    )


def _make_stream_done(stream_id: str, metrics=None) -> Response:
    return Response(
        uid=f"stream-done-{stream_id}",
        stream=StreamResponse(
            stream_id=stream_id,
            done=StreamDone(metrics=metrics),
        ),
    )


def _meta_from_proto(meta_pb) -> RequestMeta:
    # meta.payload is not decoded: nothing in the framework reads it, and
    # the body is already decoded once from item data. Current Rust cores
    # leave this legacy field empty; older cores may still populate it.
    # method defaults to POST when unset (inference never sets it; routes do).
    # deadline_unix_ns is an optional field — present only when the
    # Rust server resolved a deadline (client x-lite-timeout / grpc-timeout, or
    # the server.timeout fallback).
    deadline_unix_ns = (
        meta_pb.deadline_unix_ns if meta_pb.HasField("deadline_unix_ns") else None
    )
    # The sequence fields are optional on the wire and mapped by presence:
    # an explicit sequence_start=False is a real value (not-a-boundary) and
    # must survive as False, not collapse into None.
    sequence_id = (
        meta_pb.sequence_id if meta_pb.HasField("sequence_id") else None
    )
    sequence_start = (
        meta_pb.sequence_start if meta_pb.HasField("sequence_start") else None
    )
    sequence_end = (
        meta_pb.sequence_end if meta_pb.HasField("sequence_end") else None
    )
    return RequestMeta(
        route=meta_pb.route,
        headers=Headers(dict(meta_pb.headers)),
        client_ip=meta_pb.client_ip,
        request_id=meta_pb.request_id,
        timestamp_ns=meta_pb.timestamp_ns,
        method=meta_pb.method or "POST",
        query=dict(meta_pb.query),
        deadline_unix_ns=deadline_unix_ns,
        sequence_id=sequence_id,
        sequence_start=sequence_start,
        sequence_end=sequence_end,
    )


def _build_single_response(uid: str, resp_bytes: bytes, status: Status,
                           resp_headers: dict[str, str] | None, metrics) -> Response:
    """Assemble a SingleResponse proto, unpacking embedded status/media type."""
    sc, mt, clean_headers = extract_response_meta(resp_headers)
    single_resp = SingleResponse(data=resp_bytes, status=status,
                                 status_code=sc, media_type=mt)
    if clean_headers:
        single_resp.headers.update(clean_headers)
    return Response(uid=uid, single=single_resp, metrics=metrics)


# ---------------------------------------------------------------------------
# Main Loop (unified async)
# ---------------------------------------------------------------------------

