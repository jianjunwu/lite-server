"""LitAPI base class for lite-server.

Model authors subclass ``lite_server.LitAPI`` and implement ``setup`` /
``predict`` (plus optional ``decode_request`` / ``encode_response`` /
``batch`` / ``unbatch`` / streaming and lifecycle hooks).

Since 0.7.0 this class is self-contained (no litserve dependency) and every
model runs on the worker's unified async loop: sync and async methods are
adapted automatically at load time.  ``setup`` stays synchronous.
"""

from __future__ import annotations

import contextvars
import logging
import threading
import warnings
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, ClassVar, Dict, Iterator, List, Protocol, Tuple

from lite_server.context import RequestContext

# Mirror of the server's MAX_ACCELERATOR_DEVICES (src/metrics/accelerator.rs):
# bound the per-worker accelerator buffer against model-code-controlled
# (device, accel) strings.
_MAX_ACCELERATOR_DEVICES = 64


_METRIC_TYPES = frozenset({"gauge", "counter", "histogram"})


@dataclass
class _MetricSpec:
    """Internal: pre-registered metric specification."""

    name: str
    metric_type: str  # "gauge" | "counter" | "histogram"
    metric_id: int = 0  # per-type index for Rust-side Vec lookup


class _MetricScope:
    """Per-request/stream custom-metric buffer.

    Concurrent requests and streams run as separate asyncio tasks, so a
    ContextVar-backed scope gives each one its own ``report_metric`` /
    ``report_token_usage`` buffer. Without this, one response could drain
    another request's values (billing/usage cross-accounting).

    Only custom metric values and token usage are request-scoped. Device
    readings (accelerator, KV-cache utilization) intentionally stay on the
    LitAPI instance: they describe the whole device, not one request.
    """

    __slots__ = ("values", "input_tokens", "output_tokens", "lock")

    def __init__(self) -> None:
        self.values: List[Tuple[int, float]] = []
        self.input_tokens: int | None = None
        self.output_tokens: int | None = None
        # Sync model generators run on the executor thread; a concurrent
        # collect on the loop thread must not observe a half-swapped buffer.
        self.lock = threading.Lock()


_metric_scope: contextvars.ContextVar[_MetricScope | None] = contextvars.ContextVar(
    "lite_server_metric_scope", default=None
)


@contextmanager
def metric_scope(scope: _MetricScope | None = None) -> Iterator[_MetricScope]:
    """Enter *scope* (or a fresh one) for the current context.

    The worker wraps every logical request/stream in a scope. Reports from
    the model then land in that scope and ``collect_metrics`` drains only
    it, so concurrent tasks cannot account for each other's usage. The
    token reset in ``finally`` keeps the scope from leaking into the next
    action handled by the same task.

    Callers without a scope (e.g. continuous batching, which has no
    per-item metrics carrier, or standalone model calls) keep working:
    reports and collection fall back to the instance buffer.
    """
    if scope is None:
        scope = _MetricScope()
    token = _metric_scope.set(scope)
    try:
        yield scope
    finally:
        _metric_scope.reset(token)


def current_metric_scope() -> _MetricScope | None:
    """The scope active in the current context, or None."""
    return _metric_scope.get()


class ResponseSender(Protocol):
    """Push handle handed to :meth:`LitAPI.predict_decoupled`.

    The model calls ``await send(obj)`` per chunk and ``await close()`` to
    end the stream. After ``close()`` or a server-side cancel, ``closed`` is
    True and further ``send``/``close`` calls are no-ops. The concrete worker
    implementation lives in ``lite_server.worker.streaming``.

    ``closing`` is set by a grace cancel (rolling-recycle eviction): the
    server asks the model to wrap up within a grace window — keep pushing
    any final chunks and ``close()`` itself, and the client still sees a
    normal stream end. Models driving long streams should poll it in their
    push loop. After the window the stream is hard-cancelled.
    """

    closed: bool
    closing: bool

    async def send(self, obj: Any) -> None: ...
    async def close(self) -> None: ...
    def cancel(self) -> None: ...


class BidiStreamHandler:
    """Handler for bidirectional streaming (e.g. ASR, real-time dialogue).

    Override :meth:`on_open`, :meth:`on_chunk`, and :meth:`on_close`
    to process client input and optionally produce output chunks.
    All three may be sync or async.

    Each hook may declare a parameter named exactly ``ctx`` to receive the
    per-session :class:`RequestContext` (detected once when the session is
    established)::

        def on_chunk(self, chunk, ctx):
            count = ctx.state.get("chunks", 0)
            ctx.state["chunks"] = count + 1

    ``ctx.state`` is shared across ``on_open`` / ``on_chunk`` / ``on_close``
    of the same session; ``ctx.meta`` is the request metadata from the
    stream-open request.

    A successfully completed ``on_open`` is always balanced by exactly one
    ``on_close`` — on normal close/cancel, at worker shutdown, or when the
    open is abandoned (post-open failure or early return).  A failed
    ``on_open`` never creates a session and never triggers ``on_close``.
    """

    def on_open(self, initial_data: Any) -> Any | None:
        """Called with the initial payload when the stream opens.

        May declare a ``ctx`` parameter for the session context (see class
        docstring).

        Args:
            initial_data: Decoded output of ``decode_request`` for the open
                payload.

        Returns:
            A response chunk (sent immediately to the client), or None.
        """
        return None

    def on_chunk(self, chunk: Any) -> Any | None:
        """Called with each incoming chunk from the client.

        May declare a ``ctx`` parameter for the session context (see class
        docstring).

        Args:
            chunk: Decoded chunk data (JSON dict from the client).

        Returns:
            A response chunk (sent to the client), or None if no output.
        """
        return None

    def on_close(self) -> None:
        """Called when the stream is closed by the client or server.

        May declare a ``ctx`` parameter for the session context (see class
        docstring).
        """
        pass


class LitAPI:
    """Base class for lite-server inference APIs.

    Minimal usage::

        from lite_server import LitAPI

        class MyModel(LitAPI):
            def setup(self, device):
                self.model = load_model()

            def predict(self, x):
                return self.model(x)

    ``predict`` (and any other method except ``setup``) may be ``async def``;
    the worker adapts automatically — no separate base class is needed.
    """

    # Callbacks declared on the class support constructor arguments and
    # take priority over config.yaml entries.  Use a *tuple* — never a
    # mutable list — to avoid sharing state across instances.
    callbacks: ClassVar[tuple[Any, ...]] = ()

    def __init__(
        self,
        max_batch_size: int = 1,
        batch_timeout: float = 0.0,
        stream: bool = False,
        enable_async: bool = False,
    ):
        if max_batch_size <= 0:
            raise ValueError("max_batch_size must be greater than 0")
        if batch_timeout < 0:
            raise ValueError("batch_timeout must be greater than or equal to 0")

        batch_overridden = type(self).batch.__code__ is not LitAPI.batch.__code__
        unbatch_overridden = type(self).unbatch.__code__ is not LitAPI.unbatch.__code__
        if batch_overridden and unbatch_overridden and max_batch_size == 1:
            warnings.warn(
                "Both batch and unbatch are implemented, but max_batch_size "
                "was not set (default 1 — batching disabled)."
            )

        self.max_batch_size = max_batch_size
        self.batch_timeout = batch_timeout
        self.stream = stream
        # Accepted for backward compatibility; ignored — every model runs on
        # the unified async loop since 0.7.0.
        self.enable_async = enable_async
        self.config: dict[str, Any] = {}
        self._logger: logging.Logger | None = None
        self._metric_specs: List[_MetricSpec] = []
        # Instance-level fallback buffer. Requests/streams report into their
        # own ContextVar-backed scope (see metric_scope); this buffer serves
        # paths without a scope (continuous batching, standalone calls).
        self._metric_values: List[Tuple[int, float]] = []
        self._metric_lock = threading.Lock()
        # Latest accelerator reading per (device, accel); drained into the
        # next response's Metrics proto (see report_accelerator_metrics).
        self._accelerator_readings: Dict[Tuple[str, str], Dict[str, Any]] = {}
        # Exact token usage (see report_token_usage). Request/stream-scoped
        # via metric_scope; these instance fields are the no-scope fallback
        # (continuous batching, standalone calls). Input keeps the latest
        # value; output accumulates per-chunk reports into a total.
        self._reported_input_tokens: int | None = None
        self._reported_output_tokens: int | None = None
        # Latest model-reported KV-cache utilization in [0, 1]. Device-scoped
        # (not request-scoped) like accelerator readings, drained into the
        # next Metrics proto.
        self._kv_cache_utilization: float | None = None

    @property
    def logger(self) -> logging.Logger:
        """Lazy logger bound to the model class name."""
        if self._logger is None:
            self._logger = logging.getLogger(
                self.__class__.__module__ + "." + self.__class__.__name__
            )
        return self._logger

    # ===== Core inference methods =====

    def setup(self, device: str) -> None:
        """Load the model and resources. Called once per worker, synchronously."""
        pass

    def decode_request(self, request: Any) -> Any:
        """Convert the raw request payload to your model input.

        To access per-request context, declare a second parameter named
        exactly ``ctx`` — detected once at load time::

            def decode_request(self, request, ctx):
                return {"prompt": request["prompt"],
                        "user_id": ctx.state.get("user_id")}
        """
        return request

    def batch(self, inputs: list) -> Any:
        """Convert a list of decoded inputs to a batched input.

        To access each request's context, declare a parameter named
        exactly ``ctx`` — detected once at load time and injected as a
        ``list[RequestContext]`` aligned positionally with *inputs*
        (one per item)::

            def batch(self, inputs, ctx):
                for c in ctx:
                    self.logger.info("batching %s", c.meta.request_id)
                return torch.stack(inputs)

        Keep ``ctx[i]`` aligned with ``inputs[i]`` — do not reorder the
        inputs, or results will be written back to the wrong requests.
        """
        if hasattr(inputs[0], "__torch_function__"):
            import torch

            return torch.stack(inputs)
        if inputs[0].__class__.__name__ == "ndarray":
            import numpy

            return numpy.stack(inputs)
        return inputs

    def predict(self, x: Any) -> Any:
        """Run the model on the input and return the output.

        To access per-request context, declare a second parameter named
        exactly ``ctx``.  In single-request mode ``ctx`` is one
        class:`RequestContext`; in batch mode (when ``batch`` /
        ``unbatch`` are overridden) it is a ``list[RequestContext]``
        aligned with the batch, and ``x`` is the batched input.
        """
        raise NotImplementedError("predict is not implemented")

    def unbatch(self, output: Any) -> list:
        """Convert a batched output back to a list of per-input outputs.

        To access each request's context, declare a parameter named exactly
        ``ctx`` — injected as a ``list[RequestContext]`` aligned with the
        original inputs (same order ``batch`` received).  The returned list
        must match that order one-for-one::

            def unbatch(self, output, ctx):
                return list(output)
        """
        return list(output)

    def encode_response(self, output: Any) -> Any:
        """Convert the model output to a response payload.

        To access per-request context, declare a second parameter named
        exactly ``ctx`` — detected once at load time::

            def encode_response(self, output, ctx):
                return {"result": output, "request_id": ctx.meta.request_id}
        """
        return output

    # ===== Custom Metrics =====

    def register_metric(self, name: str, metric_type: str) -> int:
        """Pre-register a custom metric during ``setup()``.

        Returns a numeric ID for use with :meth:`report_metric`.
        Pre-registration lets the server pre-allocate Prometheus objects,
        keeping the hot path zero-allocation.

        The exported Prometheus family is ``liteserver_<name>``. A counter
        named ``<name>`` exports as ``liteserver_<name>_total``; the suffix is
        idempotent, so a declared name already ending in ``_total`` is not
        doubled.

        Args:
            name: Metric name (e.g. ``"cache_hit_rate"``); exported as
                ``liteserver_<name>``.
            metric_type: One of ``"gauge"``, ``"counter"``, or ``"histogram"``.

        Returns:
            Numeric metric ID.

        Raises:
            ValueError: If ``metric_type`` is not one of the three above.
                Validated here because nothing downstream rejects it: the
                Python collector and the Rust registrar both *skip* an
                unknown type silently, so a typo (``"counters"``) returns an
                id, ``report_metric`` keeps accepting values, and the metric
                just never appears anywhere.
        """
        if metric_type not in _METRIC_TYPES:
            raise ValueError(
                f"unknown metric_type {metric_type!r}: must be one of "
                + ", ".join(repr(t) for t in sorted(_METRIC_TYPES))
            )
        idx = len(self._metric_specs)
        per_type_id = sum(
            1 for s in self._metric_specs if s.metric_type == metric_type
        )
        self._metric_specs.append(_MetricSpec(name, metric_type, per_type_id))
        return idx

    def report_metric(self, metric_id: int, value: float) -> None:
        """Report a metric value by pre-registered ID.

        Request/stream-scoped: the worker installs a fresh scope per request
        (and per stream/session), so reported values accumulate in that
        request's buffer and are collected once at its end. In streaming mode
        values from all chunks are aggregated into the single Metrics proto
        sent with ``StreamDone``. Concurrent requests never share the buffer.

        Paths without a scope (continuous batching, standalone calls) fall
        back to the per-worker instance buffer, which is drained as a whole.

        Thread-safe: the scope and fallback each use a lock so reports from
        the executor thread and collects from the loop thread are serialized.

        Args:
            metric_id: ID returned by :meth:`register_metric`.
            value: Metric value.
        """
        scope = _metric_scope.get()
        if scope is not None:
            with scope.lock:
                scope.values.append((metric_id, value))
            return
        with self._metric_lock:
            self._metric_values.append((metric_id, value))

    def report_token_usage(
        self,
        input_tokens: int | None = None,
        output_tokens: int | None = None,
    ) -> None:
        """Report exact token usage for the current request or stream.

        Request/stream-scoped like :meth:`report_metric`: the values ride the
        Metrics proto of this request's response (or the stream's Done frame)
        and are drained when it is collected. With no scope active (e.g.
        continuous batching) the per-worker fallback buffer is used instead.

        ``input_tokens`` keeps the latest value — models report it once per
        request. ``output_tokens`` accumulates, so a streaming model may call
        this per chunk and the Done frame carries the total. ``None`` and
        negative values are ignored; absence means "not reported" and the core
        never fabricates a value.

        Thread-safe: shares the active scope's lock with the other metric
        reports (or ``_metric_lock`` on the fallback path).

        Args:
            input_tokens: Prompt/input token count, or None to leave unchanged.
            output_tokens: Generated token count for this chunk/request.
        """
        scope = _metric_scope.get()
        if scope is not None:
            with scope.lock:
                if input_tokens is not None and input_tokens >= 0:
                    scope.input_tokens = int(input_tokens)
                if output_tokens is not None and output_tokens >= 0:
                    base = scope.output_tokens or 0
                    scope.output_tokens = base + int(output_tokens)
            return
        with self._metric_lock:
            if input_tokens is not None and input_tokens >= 0:
                self._reported_input_tokens = int(input_tokens)
            if output_tokens is not None and output_tokens >= 0:
                base = self._reported_output_tokens or 0
                self._reported_output_tokens = base + int(output_tokens)

    def report_kv_cache_utilization(self, value: float | None) -> None:
        """Report the latest KV-cache utilization as a fraction in [0, 1].

        Device-scoped, not request-scoped: like accelerator readings, the
        latest value rides the next response's Metrics proto and is drained
        when collected. Values are clamped to [0, 1]; ``None`` and NaN are
        ignored. Thread-safe: shares ``_metric_lock``.

        Args:
            value: KV-cache utilization (used capacity / capacity).
        """
        if value is None:
            return
        utilization = float(value)
        if utilization != utilization:  # NaN — no meaningful reading
            return
        utilization = min(1.0, max(0.0, utilization))
        with self._metric_lock:
            self._kv_cache_utilization = utilization

    def flush_metrics(self):
        """Immediately collect and clear the current metric buffer.

        Drains the active request/stream scope when one is installed, else
        the instance fallback buffer. Returns the Metrics proto (or None if
        empty). Useful in streaming hooks when you want per-chunk metrics
        instead of waiting for the stream to finish.
        """
        from lite_server.pipeline import collect_metrics

        return collect_metrics(self)

    def report_accelerator_metrics(
        self,
        device: str,
        accel: str,
        *,
        utilization_percent: float | None = None,
        memory_used_bytes: float | None = None,
        memory_total_bytes: float | None = None,
        temperature_celsius: float | None = None,
    ) -> None:
        """Report a vendor-neutral accelerator reading.

        Readings are device-scoped, not request-scoped: each call overwrites
        the buffered reading for its ``(device, accel)`` pair, and the latest
        reading per device rides the next response's Metrics proto (the same
        piggyback channel as ``tokens_generated``). With no inference traffic
        nothing is sent until the next response — report from your own timer
        (e.g. a background thread started in ``setup()``) at a modest period
        (~10s); the server keeps the latest value per device.

        The server side exports the ``liteserver_accelerator_*`` Prometheus
        families and serves ``GET /metrics/accelerator``; the core never links
        a vendor SDK, so read the values with whatever your accelerator stack
        provides (pynvml, torch.mlu, torch_npu, ...). Fields left as ``None``
        are reported as absent (some accelerators expose no temperature).

        Thread-safe: shares ``_metric_lock`` with :meth:`report_metric`.

        Args:
            device: Device identifier (e.g. ``"0"`` or ``"cuda:0"``).
            accel: Accelerator kind — ``"cuda"``/``"mlu"``/``"npu"``/...
                (bounded cardinality; one tag per vendor stack).
            utilization_percent: Compute utilization, 0-100.
            memory_used_bytes: Device memory in use.
            memory_total_bytes: Device memory capacity.
            temperature_celsius: Device temperature.
        """
        reading: Dict[str, Any] = {"device": device, "accel": accel}
        if utilization_percent is not None:
            reading["utilization_percent"] = float(utilization_percent)
        if memory_used_bytes is not None:
            reading["memory_used_bytes"] = float(memory_used_bytes)
        if memory_total_bytes is not None:
            reading["memory_total_bytes"] = float(memory_total_bytes)
        if temperature_celsius is not None:
            reading["temperature_celsius"] = float(temperature_celsius)
        with self._metric_lock:
            # Bound the buffer by the server-side cap: (device, accel) keys
            # are model-code-controlled strings, so without a limit a buggy
            # model grows per-worker memory without bound between responses.
            if (
                (device, accel) not in self._accelerator_readings
                and len(self._accelerator_readings) >= _MAX_ACCELERATOR_DEVICES
            ):
                return
            self._accelerator_readings[(device, accel)] = reading

    # ===== Streaming Hooks (optional) =====

    def stream_predict(self, request: Any) -> Iterator[Any]:
        """Generator for server-side streaming (sync or async).

        Override to enable streaming output. Each yielded value is sent
        as a chunk to the client via SSE/WebSocket/gRPC.

        If not overridden, the worker automatically falls back to
        predict() and sends the result as a single chunk.

        To access the per-stream context, declare a second parameter named
        exactly ``ctx`` — detected once at load time::

            def stream_predict(self, request, ctx):
                for token in self.model.stream(request):
                    yield {"token": token, "request_id": ctx.meta.request_id}
        """
        raise NotImplementedError

    def bidi_stream(self) -> "BidiStreamHandler":
        """Return a handler for bidirectional streaming (e.g. ASR).

        To access the per-session context (metadata, state, decoded open
        payload), declare a parameter named exactly ``ctx``::

            def bidi_stream(self, ctx):
                return MyHandler(ctx.state.get("session_config"))

        The handler must implement ``on_open``, ``on_chunk``, and
        ``on_close`` — each may also declare ``ctx``.
        """
        raise NotImplementedError

    async def predict_decoupled(self, data: Any, sender: "ResponseSender") -> None:
        """Decoupled 1:N inference.

        Unlike :meth:`stream_predict` (a generator the worker *pulls* from),
        the model receives a push ``sender`` handle and may **return before
        the stream is done** — pushing N responses asynchronously
        (token-by-token, multiple candidates, progress) and ending with
        ``await sender.close()``. The channel stays open after this method
        returns; its lifetime is controlled explicitly by the model (or
        reclaimed by the server via idle timeout / client disconnect).

        Must be ``async`` (the sender is async). Override to enable;
        otherwise a ``DecoupledInfer`` request fails with FailedPrecondition.

        Example::

            async def predict_decoupled(self, data, sender):
                for tok in self.model.generate(data):
                    await sender.send({"token": tok})
                await sender.close()

        To access the per-stream context, declare a parameter named exactly
        ``ctx`` (after ``sender``)::

            async def predict_decoupled(self, data, sender, ctx):
                ...
        """
        raise NotImplementedError

    # ===== Continuous Batching Hooks (optional) =====

    def prefill(self, uid: str, decoded_input: Any) -> None:
        """Add a new sequence to the continuous batching state.

        Called when a new request arrives in CB mode.  Implement this to
        perform the initial forward pass (e.g. KV-cache prefill).

        To access per-request context, declare a fourth parameter named
        exactly ``ctx`` — detected once at session build time::

            def prefill(self, uid, decoded_input, ctx):
                ctx.state["kv_cache"] = allocate_cache(decoded_input)

        Args:
            uid: Unique request identifier.
            decoded_input: Output of decode_request.
        """
        pass

    def step(self, active_sequences: list) -> list[Any]:
        """Run one generation step for all active sequences.

        Each element in ``active_sequences`` is a :class:`CBSequence`
        with attributes ``uid``, ``input``, ``output`` (list of tokens so
        far), ``state`` (per-sequence user data), ``meta`` (request
        metadata), and ``ctx`` (full RequestContext).

        Declaring ``ctx`` on ``step`` is a load-time error — it operates
        across sequences and has no single per-request context.  Read
        per-sequence data from ``CBSequence.state`` / ``.meta`` instead.

        Returns:
            A list of new tokens, one per active sequence.
        """
        pass

    def has_finished(
        self, uid: str, token: Any, generated_sequence: list[Any]
    ) -> bool:
        """Check whether a sequence has finished generating.

        To access per-sequence context, declare a fifth parameter named
        exactly ``ctx``::

            def has_finished(self, uid, token, generated_sequence, ctx):
                return len(generated_sequence) >= ctx.state.get("max_tokens", 100)

        Returns True when the sequence should be removed from the active
        batch and its final response sent to the client.
        """
        return False

    # ===== Lifecycle Hooks =====

    def metadata(self) -> dict[str, Any]:
        """Declare the model's input/output tensors for the worker handshake.

        The declaration is advertised in the v2 handshake (mirroring the Rust
        SDK's ``WorkerBuilder::metadata``) and surfaced by the KServe
        model-metadata endpoints (``GET /v2/models/{model}``) as
        ``inputs``/``outputs``. Each tensor is a dict with exactly ``name``,
        ``datatype`` and ``shape`` keys::

            def metadata(self):
                return {
                    "inputs": [
                        {"name": "input", "datatype": "FP32", "shape": [-1, 4]},
                    ],
                    "outputs": [
                        {"name": "output", "datatype": "FP32", "shape": [-1, 1]},
                    ],
                }

        Default: no declaration — the endpoints report empty inputs/outputs.
        """
        return {"inputs": [], "outputs": []}

    def on_file_changed(self, changed_files: list[str]) -> Any:
        """Called when files in the model directory change (hot reload).

        Override to implement custom reload logic for weights, configs,
        vocab files, or any other model artifacts — refreshing them
        in-process instead of paying a full worker restart.

        The hook runs synchronously on the worker event loop (same as sync
        ``predict``): heavy refresh work blocks inference for its duration,
        and refreshing state while requests are in flight is the model
        author's responsibility.

        Args:
            changed_files: Absolute paths to files that have changed.

        Returns:
            Any non-None value marks the change as handled and suppresses
            the default fallback (a full worker restart). Returning None —
            or raising — lets the server restart the worker instead.
        """
        return None

    def teardown(self) -> None:
        """Called when the model is unloaded.

        Override to release resources (GPU memory, file handles, etc.).
        """
        pass


# Re-export exception classes for convenient access::
#
#     from lite_server import BadRequestError
#     from lite_server.api import HTTPException
#
from lite_server.exceptions import (  # noqa: F401, E402
    BadRequestError,
    ForbiddenError,
    HTTPException,
    InternalServerError,
    NotFoundError,
    ServiceUnavailableError,
    UnauthorizedError,
)
