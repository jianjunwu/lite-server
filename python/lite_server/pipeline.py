"""Unified inference pipeline engine for lite-server.

Every request type — single, batch, streaming, bidirectional, continuous
batching — flows through the same :class:`Pipeline`: callback hook chains
wrapped around the three model stages::

    before_decode_request → decode_request → after_decode_request → predict
    → after_predict → encode_response → after_encode_response

Design rules:

- **Load-time adaptation.**  All ``iscoroutinefunction`` / override detection
  happens once in :meth:`Pipeline.build`; the hot path is a plain iteration
  of pre-wrapped async callables.
- **Unified async.**  Sync stages always run inline on the event loop
  (0.6.x semantics — CPU-bound sync work is serialized by the GIL anyway,
  so an executor only adds handoff cost).  Async methods/hooks are awaited
  natively.  Two exceptions: sync *generator* consumption in the stream
  paths runs on a dedicated thread via meth:`Pipeline.run_blocking`, and
  sync *route handlers* run on a worker thread via ``asyncio.to_thread``
  (they may block on ``ctx.server``) — neither can freeze the loop.
- **Engine-level control flow.**  Early return (``ctx.respond(...)`` or a
  hook/stage returning a ``Response``) and error mapping live here exactly
  once — not at every call site.
"""

from __future__ import annotations

import asyncio
import contextvars
import inspect
import json
import logging

from lite_server import _json
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Awaitable, Callable

from lite_server.api import LitAPI, _metric_scope
from lite_server.callbacks._base import (
    _BATCH_HOOKS,
    _DATA_HOOKS,
    _ERROR_HOOKS,
    _LIFECYCLE_HOOKS,
    _STREAM_HOOKS,
    Callback,
    _check_single_ctx_param,
    _overrides,
)
from lite_server.context import RequestContext, RequestMeta
from lite_server.exceptions import HTTPException, RequestCancelled
from lite_server.proto import AcceleratorReading, Metrics, MetricValue, Status
from lite_server.response import Response as LiteResponse

logger = logging.getLogger("lite_server.pipeline")

_HOOK_FIELD = {
    "before_decode_request": "request",
    "after_decode_request": "input",
    "after_predict": "output",
    "after_encode_response": "response",
}


# ---------------------------------------------------------------------------
# Callable adaptation (sync → async)
# ---------------------------------------------------------------------------


def _parse_request_json(data: bytes | None) -> dict:
    """Parse request JSON, raising HTTPException(400) on invalid JSON so the
    failure flows through run_single's error handling. Empty body → {}."""
    if not data:
        return {}
    try:
        return _json.loads(data)
    except json.JSONDecodeError as e:
        raise HTTPException(
            400, f"invalid JSON in request body: {e}",
            error_type="invalid_request_error", code="invalid_json",
        ) from e


def _split_binary_inputs(request: dict, tail: memoryview) -> dict[str, memoryview]:
    """Split the binary tail in ``inputs[]`` order by declared
    ``binary_data_size``.

    The return value is a memoryview **view** (np.frombuffer accepts it
    directly, zero-copy — avoids the second copy a bytes slice would make;
    use ``bytes(mv)`` when bytes are needed). Mixed inputs are valid: inputs
    without a declared size use JSON ``data``, and Σ only counts the
    declared ones. Σ mismatch / duplicate names / invalid size ->
    HTTPException(400) (double-checked on the Rust side). Structural
    garbage (a non-dict head / non-list inputs / non-dict parameters) is
    also 400 — gRPC/custom paths can carry this header straight here
    without Rust edge validation.
    """
    if not isinstance(request, dict):
        raise HTTPException(
            400, "Triton Binary request head must be a JSON object",
            error_type="invalid_request_error", code="invalid_triton_binary_head",
        )
    inputs = request.get("inputs") or []
    if not isinstance(inputs, list):
        raise HTTPException(
            400, "inputs must be a JSON array",
            error_type="invalid_request_error", code="invalid_triton_binary_head",
        )
    sizes: list[tuple[str, int]] = []
    names: set[str] = set()
    for inp in inputs:
        if not isinstance(inp, dict):
            raise HTTPException(
                400, "invalid input entry in Triton Binary request head",
                error_type="invalid_request_error", code="invalid_triton_binary_head",
            )
        params = inp.get("parameters") or {}
        if not isinstance(params, dict):
            raise HTTPException(
                400, "input parameters must be a JSON object",
                error_type="invalid_request_error", code="invalid_triton_binary_head",
            )
        size = params.get("binary_data_size")
        if size is None:
            continue  # mixed input: undeclared inputs use JSON data
        if not isinstance(size, int) or isinstance(size, bool) or size < 0:
            raise HTTPException(
                400, f"invalid binary_data_size: {size!r}",
                error_type="invalid_request_error", code="invalid_triton_binary_head",
            )
        name = inp.get("name")
        if not isinstance(name, str) or not name:
            raise HTTPException(
                400, "input with binary_data_size must declare a name",
                error_type="invalid_request_error", code="invalid_triton_binary_head",
            )
        if name in names:
            raise HTTPException(
                400, f"duplicate input name: {name}",
                error_type="invalid_request_error", code="invalid_triton_binary_head",
            )
        names.add(name)
        sizes.append((name, size))
    total = sum(s for _, s in sizes)
    if total != len(tail):
        raise HTTPException(
            400,
            f"binary_data_size sum {total} does not match binary tail length {len(tail)}",
            error_type="invalid_request_error", code="invalid_triton_binary_head",
        )
    result: dict[str, memoryview] = {}
    offset = 0
    for name, size in sizes:
        result[name] = tail[offset:offset + size]
        offset += size
    return result


def _is_json_content_type(content_type: str) -> bool:
    """Mirror the Rust-side ``is_json_content_type``:
    ``application/json`` and ``application/*+json``, case-insensitive,
    ignores parameters. Everything else (including text/json, garbage)
    returns False.

    Parameter lists are validated with the same strictness as the Rust
    ``mime`` crate: whitespace
    inside the type/subtype, empty parameter segments (``a;;b``), parameters
    without ``=``, and unterminated quoted values all make the whole header
    unparseable → raw dispatch. A single trailing semicolon
    (``application/json;``) stays valid, matching the mime crate.
    """
    type_part, _, params = content_type.partition(";")
    mime = type_part.strip().lower()
    # The mime crate rejects any whitespace inside/around the type-subtype
    # tokens (e.g. "application/json ;charset=..."); .strip() alone would
    # mask it.
    if type_part != type_part.strip() or any(c.isspace() for c in mime):
        return False
    if not mime.startswith("application/"):
        return False
    subtype = mime[len("application/"):]
    if subtype != "json" and not subtype.endswith("+json"):
        return False
    if not params:
        return True  # no params, or a single trailing ";" (mime crate: ok)
    # Parameter grammar mirrors the mime crate exactly (probed matrix locked
    # by api_body_tests::test_audit_mime_malformed_params_rust_verdict):
    # after each ';' only SP (' ') is skipped (tab is rejected); a param is
    # token "=" value with no whitespace around '='; an unquoted value is a
    # whitespace-free token, a quoted value must be terminated; an empty
    # segment is allowed only as the final one (trailing ";" / "; ").
    segments = params.split(";")
    for i, segment in enumerate(segments):
        seg = segment.lstrip(" ")
        if not seg:
            if i == len(segments) - 1:
                continue  # trailing ";" or "; "
            return False  # empty mid-list segment ("a;;b")
        name, eq, value = seg.partition("=")
        if not eq or not name or name != name.strip():
            return False
        if any(c.isspace() for c in name):
            return False
        if not value or value != value.strip():
            return False
        if value.startswith('"'):
            if len(value) < 2 or not value.endswith('"'):
                return False  # unterminated quoted-string
        elif any(c.isspace() for c in value):
            return False
    return True


def _adapt(fn: Callable) -> Callable[..., Awaitable]:
    """Wrap *fn* (sync or async) into an async callable.

    Sync functions run inline on the event loop (0.6.x semantics).  The two
    exceptions — sync generator consumption in stream paths (see
    meth:`Pipeline.run_blocking`) and sync route handlers (offloaded by
    meth:`Pipeline.run_route`) — do not go through here.
    """
    if inspect.iscoroutinefunction(fn):
        return fn

    async def call_inline(*args, **kwargs):
        result = fn(*args, **kwargs)
        # Runtime check — not redundant with the iscoroutinefunction
        # guard above.  A sync function may return a coroutine object
        # (e.g. a sync wrapper that delegates to an async inner), and
        # a callable object with async __call__ is invisible to
        # iscoroutinefunction.
        if inspect.iscoroutine(result):
            return await result
        return result

    return call_inline


def _adapt_producer(fn: Callable) -> Callable[..., Awaitable]:
    """Wrap ``stream_predict`` — may be a sync/async generator function or a
    coroutine function returning a generator.  Returns an async callable that
    yields the (sync or async) generator itself."""
    if inspect.isasyncgenfunction(fn):

        async def call(*args, **kwargs):
            return fn(*args, **kwargs)

        return call
    inner = _adapt(fn)

    async def call(*args, **kwargs):
        return await inner(*args, **kwargs)

    return call


def _is_asyncish(fn: Callable) -> bool:
    return inspect.iscoroutinefunction(fn) or inspect.isasyncgenfunction(fn)


# ---------------------------------------------------------------------------
# Ctx injection infrastructure (0.7.0 context unification)
# ---------------------------------------------------------------------------

# Methods operating across sequences — declaring ``ctx`` is a load-time error.
# batch / unbatch / predict DO receive ctx in batch mode (a list[RequestContext]
# aligned with the inputs); only step is forbidden — its active_sequences
# already carry per-sequence ctx via CBSequence.
_CTX_FORBIDDEN = ("step",)


def _ctx_param(fn: Callable) -> inspect.Parameter | None:
    """Return the parameter named ``ctx`` declared by *fn*, or None."""
    try:
        return inspect.signature(fn).parameters.get("ctx")
    except (TypeError, ValueError):
        return None


def _validate_ctx_injection(lit_api: LitAPI) -> None:
    """Reject ctx declarations on methods that have no per-item context."""
    for name in _CTX_FORBIDDEN:
        if _ctx_param(getattr(lit_api, name)) is not None:
            raise RuntimeError(
                f"LitAPI.{name} declares a 'ctx' parameter, but {name} "
                f"operates across sequences and has no single per-request "
                f"context. Remove the parameter; read per-sequence data "
                f"from CBSequence.state / .meta (each active_sequence "
                f"carries its own ctx)."
            )


def _wrap_ctx_method(fn: Callable, name: str) -> Callable:
    """Adapt *fn* into an async callable with optional ctx injection.

    *fn* receives its declared arguments by default; declaring a parameter
    named exactly ``ctx`` opts into receiving the current RequestContext
    as a keyword argument.  Detection happens once here — never on the
    hot path.  The returned callable always accepts a ``ctx=`` keyword
    (ignored when *fn* didn't declare it).
    """
    call = _adapt(fn)
    p = _ctx_param(fn)
    if p is None:

        async def wrapped(*args, ctx=None):
            return await call(*args)

        return wrapped
    if p.kind is inspect.Parameter.POSITIONAL_ONLY:
        raise RuntimeError(
            f"{name}: 'ctx' must be a normal or keyword-only parameter, "
            f"not positional-only."
        )

    async def wrapped(*args, ctx=None):
        return await call(*args, ctx=ctx)

    return wrapped


def _wrap_ctx_producer(fn: Callable) -> Callable:
    """Same as _wrap_ctx_method but for ``stream_predict`` (generator)."""
    inner = _adapt_producer(fn)
    if _ctx_param(fn) is None:

        async def wrapped(*args, ctx=None):
            return await inner(*args)

        return wrapped

    async def wrapped(*args, ctx=None):
        return await inner(*args, ctx=ctx)

    return wrapped


# ---------------------------------------------------------------------------
# Response unwrapping / metrics (moved here from worker.inference)
# ---------------------------------------------------------------------------


def unwrap_response(encoded: Any) -> tuple[Any, dict[str, str] | None]:
    """Extract ``(body, headers)`` from a pipeline value.

    A :class:`Response` contributes its status_code / media_type via the
    private ``_sc`` / ``_mt`` header keys for downstream extraction; plain
    values pass through with no headers.
    """
    if isinstance(encoded, LiteResponse):
        body = encoded.content
        hdrs = dict(encoded.headers) if encoded.headers else {}
        if encoded.status_code != 200:
            hdrs["_sc"] = str(encoded.status_code)
        media_type = encoded.media_type or ""
        if media_type and media_type != "application/json":
            hdrs["_mt"] = media_type
        return body, hdrs if hdrs else None
    return encoded, None


def serialize_body(body: Any) -> bytes:
    """One response body → wire bytes.

    bytes/str go out verbatim — JSON is only for structured data. This is
    THE serialization rule for every response path (single, batch,
    streaming, routes); call this instead of ``_json.dumps`` on bodies.
    """
    if isinstance(body, (bytes, bytearray)):
        return bytes(body)
    if isinstance(body, str):
        return body.encode()
    return _json.dumps(body)


def extract_response_meta(headers: dict[str, str] | None) -> tuple[int, str, dict[str, str] | None]:
    """Extract ``(status_code, media_type, clean_headers)`` from headers
    embedded by :func:`unwrap_response`."""
    if not headers:
        return 0, "", None
    sc = int(headers.get("_sc", "0") or "0")
    mt = headers.get("_mt", "")
    clean = {k: v for k, v in headers.items() if k not in ("_sc", "_mt")}
    return sc, mt, clean if clean else None


def _drain_device_metrics_locked(lit_api: LitAPI):
    """Drain device-scoped readings; caller holds ``lit_api._metric_lock``."""
    accel_readings = list(getattr(lit_api, "_accelerator_readings", {}).values())
    if accel_readings:
        lit_api._accelerator_readings = {}
    kv_cache_utilization = getattr(lit_api, "_kv_cache_utilization", None)
    if hasattr(lit_api, "_kv_cache_utilization"):
        lit_api._kv_cache_utilization = None
    return accel_readings, kv_cache_utilization


def collect_metrics(lit_api: LitAPI, tokens_generated: int | None = None) -> Metrics | None:
    """Collect custom metrics for the current request/stream.

    When a metric scope is active (installed per request, stream, or
    session), only that scope is drained: its metric values and exact token
    usage belong to exactly one logical request, so concurrent requests
    cannot account for each other. With no scope (continuous batching,
    standalone calls) the per-worker instance buffer is drained instead.

    The swap (read + reset) is protected by the scope's lock / ``_metric_lock``
    so concurrent ``report_metric`` calls from the executor thread cannot land
    in the window between iteration-end and reset.

    ``tokens_generated``: approximate per-stream chunk count — passed only
    on the streaming path (at Done/close), fed directly into Metrics as a
    parameter, and ``not`` through the metric buffer (that buffer is now
    request-scoped, but the chunk count is still tracked by the stream
    consumer so a fallback path cannot misattribute it). Unary does not pass
    it (defaults to None -> 0): there is no chunk concept, and exact counting
    depends on the tokenizer (future work).

    Accelerator readings are drained in the same call: latest-per-device, so
    an idle model (no responses to piggyback on) simply keeps its buffer
    until traffic resumes — it cannot grow without bound. KV-cache
    utilization is device-scoped for the same reason.

    Exact token usage and KV-cache utilization are emitted with protobuf
    optional presence only when the model actually reported them; absence is
    preserved (the core must not fabricate zeros).
    """
    scope = _metric_scope.get()
    if scope is not None:
        with scope.lock:
            values = scope.values
            scope.values = []
            input_tokens = scope.input_tokens
            output_tokens = scope.output_tokens
            scope.input_tokens = None
            scope.output_tokens = None
        with lit_api._metric_lock:
            accel_readings, kv_cache_utilization = _drain_device_metrics_locked(lit_api)
    else:
        with lit_api._metric_lock:
            values = getattr(lit_api, "_metric_values", None) or []
            lit_api._metric_values = []
            input_tokens = getattr(lit_api, "_reported_input_tokens", None)
            output_tokens = getattr(lit_api, "_reported_output_tokens", None)
            if hasattr(lit_api, "_reported_input_tokens"):
                lit_api._reported_input_tokens = None
            if hasattr(lit_api, "_reported_output_tokens"):
                lit_api._reported_output_tokens = None
            accel_readings, kv_cache_utilization = _drain_device_metrics_locked(lit_api)
    specs = lit_api._metric_specs
    gauges, counters, histograms = [], [], []
    for mid, val in values:
        if mid < len(specs):
            spec = specs[mid]
            mv = MetricValue(id=spec.metric_id, value=val)
            if spec.metric_type == "gauge":
                gauges.append(mv)
            elif spec.metric_type == "counter":
                counters.append(mv)
            elif spec.metric_type == "histogram":
                histograms.append(mv)
    accelerator = [AcceleratorReading(**r) for r in accel_readings]
    has_token_usage = input_tokens is not None or output_tokens is not None
    if (
        not gauges
        and not counters
        and not histograms
        and not tokens_generated
        and not accelerator
        and not has_token_usage
        and kv_cache_utilization is None
    ):
        return None
    # Optional proto fields: set only what was reported so presence survives.
    optional: dict[str, int | float] = {}
    if input_tokens is not None:
        optional["input_tokens"] = input_tokens
    if output_tokens is not None:
        optional["output_tokens"] = output_tokens
    if kv_cache_utilization is not None:
        optional["kv_cache_utilization"] = kv_cache_utilization
    return Metrics(gauges=gauges, counters=counters, histograms=histograms,
                   tokens_generated=tokens_generated or 0, accelerator=accelerator,
                   **optional)


# ---------------------------------------------------------------------------
# Pipeline
# ---------------------------------------------------------------------------


class Pipeline:
    """Per-model inference pipeline: hooks + stages, built once at load.

    Use :meth:`build` to construct.  Request entry points:

    - :meth:`run_single` — full decode → predict → encode for one payload
    - :meth:`preprocess` / :meth:`predict_value` / :meth:`postprocess` —
      composable halves for batch / streaming / CB paths
    - :meth:`finalize` — serialize the terminal ctx value + collect metrics
    """

    def __init__(self, lit_api: LitAPI, callbacks: list[Callback]):
        self.lit_api = lit_api
        self.callbacks = list(callbacks)

        # --- Load-time introspection: async detection ---------------------
        candidate_fns: list[Callable] = [
            lit_api.decode_request,
            lit_api.predict,
            lit_api.encode_response,
            lit_api.batch,
            lit_api.unbatch,
        ]
        if self.has_stream_predict:
            candidate_fns.append(lit_api.stream_predict)
        for cb in self.callbacks:
            for name in _DATA_HOOKS:
                candidate_fns.append(getattr(cb, name))
            for name in _ERROR_HOOKS:
                candidate_fns.append(getattr(cb, name))
            for name in _BATCH_HOOKS:
                candidate_fns.append(getattr(cb, name))
            for name in _STREAM_HOOKS:
                candidate_fns.append(getattr(cb, name))

        # Sync stages always run inline on the event loop (0.6.x semantics):
        # CPU-bound sync work is serialized by the GIL anyway, so an executor
        # only adds handoff cost. Sync *generator* consumption (stream paths)
        # is the one exception here — see run_blocking; sync *route handlers*
        # are offloaded by run_route instead.
        self.any_async = any(_is_asyncish(f) for f in candidate_fns)
        # Lazily-created dedicated thread for run_blocking (sync generator
        # next/close) so blocking generator consumption never freezes the loop.
        self._gen_executor: ThreadPoolExecutor | None = None

        # --- Ctx injection validation (load-time) -------------------------
        _validate_ctx_injection(lit_api)
        # predict may declare ctx in BOTH modes: single-request mode injects
        # one RequestContext, batch mode injects a list[RequestContext] aligned
        # with the batch (see batch_predict). No load-time guard needed.

        # --- Model stages (adapted once) ----------------------------------
        self._decode = _wrap_ctx_method(lit_api.decode_request, "decode_request")
        self._predict = _wrap_ctx_method(lit_api.predict, "predict")
        self._encode = _wrap_ctx_method(lit_api.encode_response, "encode_response")
        # batch / unbatch use the same ctx-injecting wrapper: in batch mode
        # the caller passes a list[RequestContext] aligned with the inputs.
        self._batch_fn = _wrap_ctx_method(lit_api.batch, "batch")
        self._unbatch_fn = _wrap_ctx_method(lit_api.unbatch, "unbatch")
        self._stream_producer = (
            _wrap_ctx_producer(lit_api.stream_predict)
            if self.has_stream_predict
            else None
        )
        self._bidi_factory = (
            _wrap_ctx_method(lit_api.bidi_stream, "bidi_stream")
            if self.has_bidi_stream
            else None
        )
        # DecoupledInfer: predict_decoupled(data, sender) — adapted with
        # the same ctx-injecting wrapper (sender is passed positionally).
        self._predict_decoupled = (
            _wrap_ctx_method(lit_api.predict_decoupled, "predict_decoupled")
            if self.has_predict_decoupled
            else None
        )

        # --- Hook chains (Callback hooks only; LitAPI has no hooks) -------
        self._chains: dict[str, list[Callable]] = {name: [] for name in _DATA_HOOKS}
        # 0.8.0 removed request hooks from LitAPI — hook logic lives on Callback
        # subclasses.  Defining one on the model is a loud load-time error:
        # a silent no-op would mean auth/validation that never runs.
        api_cls = type(lit_api)
        for _name in (
            "before_decode_request", "after_decode_request", "after_predict",
            "after_encode_response", "after_batch", "after_unbatch",
            "on_request", "on_response",
        ):
            if _overrides(api_cls, _name, LitAPI):
                raise RuntimeError(
                    f"LitAPI {api_cls.__name__} defines '{_name}', but request "
                    f"hooks were removed from LitAPI in 0.8.0. Implement a "
                    f"Callback subclass instead and register it via the "
                    f"'callbacks:' key in config.yaml or the LitAPI.callbacks "
                    f"class attribute."
                )
        for cb in self.callbacks:
            for name in _DATA_HOOKS:
                if _overrides(type(cb), name, Callback):
                    self._chains[name].append(
                        self._wrap_hook(getattr(cb, name), name)
                    )

        # Lifecycle hooks: exception-isolated, run outside the event loop.
        self._lifecycle: dict[str, list[Callback]] = {name: [] for name in _LIFECYCLE_HOOKS}
        for cb in self.callbacks:
            for name in _LIFECYCLE_HOOKS:
                if _overrides(type(cb), name, Callback):
                    self._lifecycle[name].append(cb)

        # Error hooks: exception-isolated, driven when a request fails.
        self._error_hooks = []
        for cb in self.callbacks:
            for name in _ERROR_HOOKS:
                if _overrides(type(cb), name, Callback):
                    self._error_hooks.append(_adapt(getattr(cb, name)))

        # Batch hooks: whole-batch view, driven inside batch_predict.
        self._batch_hooks: dict[str, list[Callable]] = {name: [] for name in _BATCH_HOOKS}
        for cb in self.callbacks:
            for name in _BATCH_HOOKS:
                if _overrides(type(cb), name, Callback):
                    self._batch_hooks[name].append(_adapt(getattr(cb, name)))

        # Stream-close hooks: driven once when a stream terminates (streaming.py).
        self._stream_hooks: list[Callable] = []
        for cb in self.callbacks:
            if _overrides(type(cb), "on_stream_close", Callback):
                self._stream_hooks.append(_adapt(cb.on_stream_close))

    # ---- Construction ----------------------------------------------------

    @classmethod
    def build(cls, lit_api: LitAPI, callbacks: list[Callback]) -> "Pipeline":
        return cls(lit_api, callbacks)

    @classmethod
    def for_route(cls, callbacks: list[Callback]) -> "Pipeline":
        """Build a hook-only pipeline for custom routes.

        Loud rejection (load time): routes have no decode/predict/encode
        stages, so after_decode_request/after_predict hooks would silently never run.
        """
        for cb in callbacks:
            from lite_server.callbacks._base import validate_callback as _vc
            _vc(cb)
            cls_type = type(cb)
            if _overrides(cls_type, "after_decode_request", Callback):
                raise RuntimeError(
                    f"Callback {cls_type.__name__} defines 'after_decode_request', but "
                    f"routes have no decode stage — only before_decode_request, "
                    f"after_encode_response, and on_error run. Move the logic into "
                    f"one of those hooks."
                )
            if _overrides(cls_type, "after_predict", Callback):
                raise RuntimeError(
                    f"Callback {cls_type.__name__} defines 'after_predict', but "
                    f"routes have no encode stage — only before_decode_request, "
                    f"after_encode_response, and on_error run. Move the logic into "
                    f"one of those hooks."
                )
            for _bname in _BATCH_HOOKS:
                if _overrides(cls_type, _bname, Callback):
                    raise RuntimeError(
                        f"Callback {cls_type.__name__} defines '{_bname}', but "
                        f"routes have no batch stage — only before_decode_request, "
                        f"after_encode_response, and on_error run."
                    )

        pipe = cls.__new__(cls)
        pipe.lit_api = None                      # route has no model
        pipe.callbacks = list(callbacks)

        # Async detection: only hooks, no model stages.
        candidate_fns: list[Callable] = []
        for cb in callbacks:
            for name in _DATA_HOOKS:
                candidate_fns.append(getattr(cb, name))
            for name in _ERROR_HOOKS:
                candidate_fns.append(getattr(cb, name))
            for name in _STREAM_HOOKS:
                candidate_fns.append(getattr(cb, name))

        pipe.any_async = any(_is_asyncish(f) for f in candidate_fns)
        # Hook chains (like model stages) keep the inline-on-the-loop rule;
        # only the route handler itself is offloaded — see run_route.
        pipe._gen_executor = None

        # Hook chains: before_decode_request → handler → after_encode_response
        pipe._chains = {name: [] for name in _DATA_HOOKS}
        for cb in callbacks:
            for name in _DATA_HOOKS:
                if _overrides(type(cb), name, Callback):
                    pipe._chains[name].append(
                        pipe._wrap_hook(getattr(cb, name), name)
                    )
        pipe._error_hooks = []
        for cb in callbacks:
            for name in _ERROR_HOOKS:
                if _overrides(type(cb), name, Callback):
                    pipe._error_hooks.append(_adapt(getattr(cb, name)))
        pipe._batch_hooks = {name: [] for name in _BATCH_HOOKS}
        pipe._stream_hooks = []
        for cb in callbacks:
            if _overrides(type(cb), "on_stream_close", Callback):
                pipe._stream_hooks.append(_adapt(cb.on_stream_close))
        pipe._lifecycle = {name: [] for name in _LIFECYCLE_HOOKS}
        return pipe

    async def run_route(self, ctx: RequestContext, handler: Callable) -> None:
        """before_decode_request → handler(ctx) → after_encode_response; on_error on failure.

        A sync handler is offloaded to a worker thread (``asyncio.to_thread``):
        route handlers commonly block on ``ctx.server`` (stdlib urllib
        registry/metrics calls), and running inline would freeze every other
        request, stream cancel, and health probe on the worker loop.  Async
        handlers are awaited on the loop unchanged.
        """
        try:
            await self._run_chain("before_decode_request", ctx)
            if ctx.early is not None:
                return
            if inspect.iscoroutinefunction(handler):
                result = await handler(ctx)
            else:
                result = await asyncio.to_thread(handler, ctx)
                # Runtime guard (mirror of _adapt): a sync callable may still
                # return a coroutine — e.g. an object with async __call__ is
                # invisible to iscoroutinefunction.
                if inspect.iscoroutine(result):
                    result = await result
            from lite_server.response import Response as LiteResponse
            if isinstance(result, LiteResponse):
                ctx.early = result
            else:
                ctx.response = result
            if ctx.early is None:
                await self._run_chain("after_encode_response", ctx)
        except Exception as e:
            custom = await self.run_on_error(ctx, e)
            if custom is not None:
                ctx.early = custom
                return  # caller (_handle_route_call) reads ctx.early via _build_route_response
            # Thread accumulated response headers onto the exception so the
            # unary handler can merge them into the error response (parity
            # with run_single).
            if ctx.response_headers:
                e._response_headers = dict(ctx.response_headers)  # type: ignore[attr-defined]
            raise

    async def run_on_error(self, ctx: RequestContext, exc: Exception) -> LiteResponse | None:
        """Drive on_error hooks, exception-isolated (never masks *exc*).

        Returns the last Response returned by a hook (registration order),
        or None.  The caller decides delivery (finalize for unary,
        _send_stream_early for streaming) and sets ctx.early itself —
        ctx.early is never touched here, so an early response left by an
        earlier data hook (e.g. after_encode_response, which runs all hooks
        even when early is set) can never masquerade as an on_error
        override and swallow the exception.
        """
        custom: LiteResponse | None = None
        for hook in self._error_hooks:
            try:
                result = await hook(ctx, exc)
                if isinstance(result, LiteResponse):
                    custom = result
            except Exception:
                logger.warning("on_error hook failed", exc_info=True)
        return custom

    async def run_on_stream_close(self, ctx: RequestContext, reason: str) -> None:
        """Drive on_stream_close hooks once; exception-isolated (stream is terminal)."""
        for hook in self._stream_hooks:
            try:
                await hook(ctx, reason)
            except Exception:
                logger.warning("on_stream_close hook failed", exc_info=True)

    # ---- Capability detection (override-based, resolved at load) ---------

    @property
    def has_stream_predict(self) -> bool:
        """True only when the subclass actually overrides ``stream_predict``."""
        return _overrides(type(self.lit_api), "stream_predict", LitAPI)

    @property
    def has_bidi_stream(self) -> bool:
        return _overrides(type(self.lit_api), "bidi_stream", LitAPI)

    @property
    def has_predict_decoupled(self) -> bool:
        """True only when the subclass actually overrides predict_decoupled
."""
        return _overrides(type(self.lit_api), "predict_decoupled", LitAPI)

    @property
    def has_batch_methods(self) -> bool:
        # The worker batch-predicts (batch → predict → unbatch) when EITHER
        # the server is configured to group requests (max_batch_size > 1) OR
        # the model overrides batch()/unbatch() to reshape the batch.
        #   - max_batch_size > 1: a list-aware predict() receives the batch via
        #     the default batch() (returns the list) / unbatch() (list(output)),
        #     without forcing authors to override the defaults.
        #   - overrides: preserves the explicit opt-in for custom reshaping,
        #     even at max_batch_size == 1 (e.g. a model that packs the batch
        #     into tensors itself).
        cls = type(self.lit_api)
        return (
            self.lit_api.max_batch_size > 1
            or (_overrides(cls, "batch", LitAPI) and _overrides(cls, "unbatch", LitAPI))
        )

    # ---- Hook wrapping ---------------------------------------------------

    def _wrap_hook(self, hook: Callable, name: str) -> Callable:
        field = _HOOK_FIELD[name]
        call = _adapt(hook)

        async def wrapped(ctx: RequestContext) -> None:
            self._assign(ctx, field, await call(ctx))

        return wrapped

    @staticmethod
    def _assign(ctx: RequestContext, field: str, result: Any) -> None:
        """Normalize a hook return value: Response → early return, non-None
        → replace the field, None → pass through."""
        if result is None:
            return
        if isinstance(result, LiteResponse):
            ctx.early = result
        else:
            setattr(ctx, field, result)

    async def _run_chain(self, name: str, ctx: RequestContext) -> None:
        # The terminal chain always runs every hook: no stages follow
        # after_encode_response, so a respond() there is the header-attach
        # idiom, not a short-circuit — stopping would silently skip later
        # hooks (validation, audit) purely by registration order.
        stop_on_early = name != "after_encode_response"
        for hook in self._chains[name]:
            if stop_on_early and ctx.early is not None:
                return
            await hook(ctx)

    async def _run_batch_chain(
        self, name: str, ctx_list: list[RequestContext], value: Any
    ) -> Any:
        """Drive a batch hook chain: each hook may replace *value* (None = pass)."""
        for hook in self._batch_hooks.get(name, ()):
            result = await hook(ctx_list, value)
            if result is not None:
                value = result
        return value

    async def _stage(self, fn: Callable, value: Any, ctx: RequestContext, field: str) -> None:
        result = await fn(value, ctx=ctx)
        if isinstance(result, LiteResponse):
            ctx.early = result
        else:
            setattr(ctx, field, result)

    # ---- Pipeline halves -------------------------------------------------

    async def preprocess(self, ctx: RequestContext) -> None:
        """before_decode_request hooks → decode_request → after_decode_request hooks."""
        ctx.raise_if_cancelled()
        ctx.stage = "decode_request"
        await self._run_chain("before_decode_request", ctx)
        if ctx.early is not None:
            return
        await self._stage(self._decode, ctx.request, ctx, "input")
        if ctx.early is not None:
            return
        await self._run_chain("after_decode_request", ctx)

    async def predict_value(self, ctx: RequestContext) -> None:
        """predict (single-item).  Batch/stream paths drive predict themselves."""
        ctx.raise_if_cancelled()
        ctx.stage = "predict"
        await self._stage(self._predict, ctx.input, ctx, "output")

    async def postprocess(self, ctx: RequestContext) -> None:
        """after_predict hooks → encode_response → after_encode_response hooks."""
        ctx.raise_if_cancelled()
        ctx.stage = "encode_response"
        await self._run_chain("after_predict", ctx)
        if ctx.early is not None:
            return
        await self._stage(self._encode, ctx.output, ctx, "response")
        if ctx.early is not None:
            return
        await self._run_chain("after_encode_response", ctx)

    # ---- Entry points ----------------------------------------------------

    async def run_single(
        self, data: bytes, meta: RequestMeta, *, mode: str = "unary",
        ctx: RequestContext | None = None,
    ) -> tuple[bytes, Status, Metrics | None, dict[str, str] | None]:
        """Full pipeline for one request payload.

        Returns ``(body_bytes, status, metrics, headers)`` — same shape as
        the pre-0.7 ``_run_predict*`` functions.  *mode* tags the scenario
        (default ``"unary"``; the stream predict-fallback passes ``"stream"``)
        so callbacks can branch on ``ctx.mode``.  Callers that already hold a
        ctx (e.g. the stream fallback, which needs it to drive on_stream_close)
        pass *ctx*; then *mode* is ignored.
        """
        if ctx is None:
            ctx = RequestContext(meta=meta, request={}, mode=mode)
        try:
            # Triton Binary Tensor Data Extension: header > 0 -> JSON head
            # plus concatenated binary tail (the Rust edge already validated
            # N>0 before this branch; the defensive try/except here handles
            # garbage values from gRPC/custom paths, falling back to the
            # existing split below).
            raw_header = meta.headers.get("inference-header-content-length")
            header_len = 0
            if raw_header is not None:
                try:
                    header_len = int(raw_header)
                except ValueError:
                    header_len = 0  # garbage value -> existing split, no 500
            if header_len > 0:
                json_head, tail = data[:header_len], memoryview(data)[header_len:]
                ctx.request = _parse_request_json(json_head)
                ctx.binary_data = _split_binary_inputs(ctx.request, tail)
            else:
                # Missing Content-Type defaults to JSON (the Rust extractor
                # applies the same default). meta.headers is the read-only
                # Headers class — .get's default carries the fallback, no
                # mutation needed (or possible). header=0 / no header /
                # garbage value all fall through to here.
                content_type = meta.headers.get("content-type", "application/json")
                if _is_json_content_type(content_type):
                    ctx.request = _parse_request_json(data)
                else:
                    ctx.request = data  # raw bytes — user's decode_request handles it
            ctx.raise_if_cancelled()
            await self.preprocess(ctx)
            ctx.raise_if_cancelled()
            if ctx.early is None:
                await self.predict_value(ctx)
            ctx.raise_if_cancelled()
            if ctx.early is None:
                await self.postprocess(ctx)
            ctx.raise_if_cancelled()
        except RequestCancelled:
            # Cancellation is control flow, not a model error: on_error must
            # not fabricate a response for a waiter that is already gone.
            raise
        except Exception as e:
            custom = await self.run_on_error(ctx, e)
            if custom is not None:                  # on_error custom response
                ctx.early = custom
                ctx.error_overridden = True         # basis for the stream fallback close reason
                return self.finalize(ctx)
            # Thread accumulated response headers onto the exception so the
            # unary handler can merge them into the error response. The
            # ctx itself is internal to the pipeline and not visible there.
            if ctx.response_headers:
                e._response_headers = dict(ctx.response_headers)  # type: ignore[attr-defined]
            raise
        return self.finalize(ctx)

    def finalize(
        self, ctx: RequestContext
    ) -> tuple[bytes, Status, Metrics | None, dict[str, str] | None]:
        """Serialize the terminal value (early response or ctx.response)."""
        value = ctx.early if ctx.early is not None else ctx.response
        # The caller sends the serialized body; carry the background task on
        # the ctx so it can run *after* that send (never before).
        ctx.background = value.background if isinstance(value, LiteResponse) else None
        body, headers = unwrap_response(value)
        # Merge ctx.response_headers (e.g. from Cors): explicit headers win.
        merged = dict(ctx.response_headers)
        if headers:
            merged.update(headers)
        # bytes/str bodies go out verbatim — JSON is only for structured
        # data. Matches _build_route_response / _serialize_route_chunk.
        resp_bytes = serialize_body(body)
        return (
            resp_bytes,
            Status(code="Ok"),
            collect_metrics(self.lit_api) if self.lit_api is not None else None,
            merged if merged else None,
        )

    # ---- Model stage access (batch / stream / CB paths) ------------------

    async def batch_predict(
        self, decodeds: list[Any], ctx_list: list[RequestContext]
    ) -> list[Any]:
        """batch → predict → unbatch with arity check.

        *ctx_list* is a per-item RequestContext list aligned positionally
        with *decodeds*.  It is forwarded to batch / predict / unbatch when
        they declare a ``ctx`` parameter (injected as a list); methods that
        don't declare ``ctx`` ignore it (backward compatible).
        """
        for ctx in ctx_list:
            ctx.stage = "batch_predict"
        batched = await self._batch_fn(decodeds, ctx=ctx_list)
        batched = await self._run_batch_chain("after_batch", ctx_list, batched)
        output = await self._predict(batched, ctx=ctx_list)
        outputs = await self._unbatch_fn(output, ctx=ctx_list)
        outputs = await self._run_batch_chain("after_unbatch", ctx_list, outputs)
        if len(outputs) != len(decodeds):
            raise ValueError(
                f"unbatch returned {len(outputs)} outputs, expected {len(decodeds)}"
            )
        return list(outputs)

    async def stream_predict(self, x: Any, ctx: RequestContext):
        """Return the user's (sync or async) generator for streaming."""
        return await self._stream_producer(x, ctx=ctx)

    async def predict_decoupled(self, data: Any, sender, ctx: RequestContext) -> None:
        """Invoke predict_decoupled(data, sender). The model may return
        before closing; the channel stays open until sender.close()."""
        await self._predict_decoupled(data, sender, ctx=ctx)

    def adapt_handler(self, handler: Any) -> tuple[Callable, Callable, Callable]:
        """Adapt a BidiStreamHandler's hooks; each may optionally declare ctx."""
        return (
            _wrap_ctx_method(handler.on_open, "on_open"),
            _wrap_ctx_method(handler.on_chunk, "on_chunk"),
            _wrap_ctx_method(handler.on_close, "on_close"),
        )

    async def bidi_stream(self, ctx: RequestContext) -> Any:
        return await self._bidi_factory(ctx=ctx)

    # ---- Lifecycle hooks (sync context, exception-isolated) ---------------

    def trigger_lifecycle(self, name: str, *args: Any) -> None:
        """Run a lifecycle hook on all registered callbacks.

        Must be called from a synchronous context.  Sync hooks run inline;
        async hooks are collected and drained in a single ``asyncio.run``
        call rather than one event loop per hook.

        Lifecycle failures are logged, never propagated — teardown must not
        crash shutdown, and setup hooks must not mask the real setup error.
        """
        pending: list = []
        for cb in self._lifecycle.get(name, ()):
            try:
                result = getattr(cb, name)(*args)
                if inspect.iscoroutine(result):
                    pending.append(result)
            except Exception:
                logger.warning(
                    "Callback %s.%s failed", type(cb).__name__, name, exc_info=True
                )
        if pending:

            async def _drain() -> None:
                for coro in pending:
                    try:
                        await coro
                    except Exception:
                        logger.warning(
                            "Async lifecycle %s failed", name, exc_info=True
                        )

            asyncio.run(_drain())

    async def run_blocking(self, fn: Callable, *args: Any) -> Any:
        """Run a potentially-blocking sync callable on a dedicated thread.

        Used for sync-generator ``next()``/``close()`` in the stream paths:
        unlike sync *stages* (which run inline on the loop), generator
        consumption may block arbitrarily long and must never freeze the
        event loop. The thread is created lazily on first use.

        ``run_in_executor`` does not propagate the caller's contextvars, but
        the generator's ``report_metric`` / ``report_token_usage`` calls must
        land in this stream's metric scope. Copy the calling context and run
        the callable inside it on the executor thread; the copied scope
        reference is shared, so reports accumulate in the same buffer.
        """
        if self._gen_executor is None:
            self._gen_executor = ThreadPoolExecutor(
                max_workers=1, thread_name_prefix="lite-gen"
            )
        loop = asyncio.get_running_loop()
        context = contextvars.copy_context()
        result = await loop.run_in_executor(self._gen_executor, context.run, fn, *args)
        # Sync callable may still return a coroutine (e.g. an object with
        # async __call__) — same runtime guard as _adapt.
        if inspect.iscoroutine(result):
            result = await result
        return result

    def submit_gen_close(self, generator: Any) -> None:
        """Schedule ``generator.close()`` on the generator thread, fire-and-forget.

        The stream cancel path must NOT await this — with
        ``max_workers=1`` the close would queue behind a blocked ``next()``
        and wedge the consuming task. The close runs as soon as the in-flight
        ``next()`` returns. If the generator is still executing at that
        point, CPython raises ``ValueError`` (closing a running generator is
        impossible), which is swallowed here: reference-count GC runs the
        generator's ``finally`` once the executing frame releases it. This
        queueing is the semantic ceiling — no scheme can close a generator
        whose ``next()`` never returns.
        """
        loop = asyncio.get_running_loop()

        def _quiet_close() -> None:
            try:
                result = generator.close()
            except Exception:
                return
            # A sync close may return a coroutine (SDK AsyncStream wrapper).
            # Create it off-loop but await it on the loop, retrieving any
            # exception so asyncio never reports it as unretrieved.
            if not inspect.isawaitable(result):
                return

            def _schedule_await() -> None:
                async def _await_result() -> None:
                    await result

                task = asyncio.ensure_future(_await_result())

                def _on_done(t: "asyncio.Task") -> None:
                    if t.cancelled():
                        return
                    exc = t.exception()
                    if exc is not None:
                        logger.warning("stream source close failed: %s", exc)

                task.add_done_callback(_on_done)

            try:
                loop.call_soon_threadsafe(_schedule_await)
            except RuntimeError:
                # Loop already closed (worker teardown): nothing to await on.
                pass

        if self._gen_executor is None:
            self._gen_executor = ThreadPoolExecutor(
                max_workers=1, thread_name_prefix="lite-gen"
            )
        # Same context propagation as run_blocking: a generator's finally
        # block may report metrics and must see this stream's scope.
        self._gen_executor.submit(contextvars.copy_context().run, _quiet_close)

    def close(self) -> None:
        """Shut down the generator-consumption thread (worker teardown)."""
        if self._gen_executor is not None:
            self._gen_executor.shutdown(wait=False, cancel_futures=True)
            self._gen_executor = None
