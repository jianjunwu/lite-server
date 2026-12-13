"""Benchmark engine for lite-server analyzer.

Closed-loop load generation: a fixed pool of N worker coroutines sends
requests serially (k6 constant-vus / perf_analyzer concurrency mode).
Reported latencies are service-time only — queueing at the load generator
is not measured (coordinated omission is inherent to closed-loop); the
output contract labels this explicitly via ``load_mode``/``latency_basis``.

Streaming: ``run_stream()`` wraps a streaming target (async iterator
over ``StreamChunk``) as a unary callable, delegates to the unmodified
``run()``, and attaches ``StreamMetrics`` to the result.  Model-specific
metric computation lives in ``stream_metrics.py``.
"""

from __future__ import annotations

import asyncio
import os
import statistics
import time
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Awaitable, Callable, Union

import numpy as np

# ── Streaming datatypes ───────────────────────────────────────────


@dataclass
class StreamChunk:
    """One chunk from a streaming response (SSE event, WS frame, etc.)."""

    data: Any = None
    meta: dict | None = None  # {"token_count": 3} or {"audio_duration_ms": 320}
    size_bytes: int | None = None  # falls back to len(data) for bytes/str


@dataclass
class StreamRequestRecord:
    """Per-request raw stream measurements (one per successful stream)."""

    chunk_count: int = 0
    total_bytes: int = 0
    ttft_ms: float | None = None  # first chunk offset from send time
    total_ms: float | None = None  # last chunk offset (== e2e latency)
    inter_chunk_ms: list[float] = field(default_factory=list)
    chunk_metas: list[dict] = field(default_factory=list)
    meta_totals: dict[str, float] = field(default_factory=dict)
    request_meta: dict | None = None  # STT input audio_duration_ms


@dataclass
class StreamMetrics:
    """Aggregated streaming metrics for one benchmark run.

    ``model_type`` is stored on the dataclass; ``to_dict()`` emits it as
    ``"mode"``.
    """

    model_type: str
    requests: int
    zero_chunk_requests: int
    total_chunks: int
    total_bytes: int
    chunks_per_request: dict  # mean/p50/p90/p95/p99/min/max
    ttft_ms: dict  # same percentile shape
    total_ms: dict  # e2e stream latency

    # LLM-specific (None for TTS/STT/generic)
    itl_ms: dict | None = None  # pooled inter-chunk latency
    tpot_ms: dict | None = None  # per-request TPOT percentiles
    tokens_per_sec: float | None = None  # decode-phase throughput
    tokens_per_sec_e2e: float | None = None  # incl. TTFT
    tokens_per_sec_aggregate: float | None = None  # total_tokens / window
    tokens_per_request: dict | None = None  # per-request token counts
    token_count_basis: str | None = None  # "exact" | "estimated" | "mixed"

    # TTS/STT-specific (None for LLM/generic)
    rtf: dict | None = None  # real-time factor percentiles

    # goodput/SLO (None when --goodput is not given)
    goodput: dict | None = None

    def to_dict(self) -> dict:
        d: dict = {
            "mode": self.model_type,
            "requests": self.requests,
            "zero_chunk_requests": self.zero_chunk_requests,
            "total_chunks": self.total_chunks,
            "total_bytes": self.total_bytes,
            "chunks_per_request": _round_percentiles(self.chunks_per_request),
            "ttft_ms": _round_percentiles(self.ttft_ms),
            "total_ms": _round_percentiles(self.total_ms),
        }
        # LLM section
        if self.model_type == "llm":
            if self.itl_ms is not None:
                d["itl_ms"] = _round_percentiles(self.itl_ms)
            if self.tpot_ms is not None:
                d["tpot_ms"] = _round_percentiles(self.tpot_ms)
            if self.tokens_per_sec is not None:
                d["tokens_per_sec"] = round(self.tokens_per_sec, 2)
            if self.tokens_per_sec_e2e is not None:
                d["tokens_per_sec_e2e"] = round(self.tokens_per_sec_e2e, 2)
            if self.tokens_per_sec_aggregate is not None:
                d["tokens_per_sec_aggregate"] = round(self.tokens_per_sec_aggregate, 2)
            if self.tokens_per_request is not None:
                d["tokens_per_request"] = _round_percentiles(self.tokens_per_request)
            if self.token_count_basis is not None:
                d["token_count_basis"] = self.token_count_basis
        # TTS / STT section
        if self.model_type in ("tts", "stt") and self.rtf is not None:
            d["rtf"] = _round_percentiles(self.rtf)
        if self.goodput is not None:
            d["goodput"] = self.goodput
        return d

    @classmethod
    def from_dict(cls, data: dict) -> StreamMetrics:
        """Build stream metrics from a Rust client ``stream`` document.

        The Rust benchmark client stores the model type under ``"mode"`` and
        omits metric sections that have no data, so absent optional keys map
        to ``None`` rather than zero.
        """

        def optional_dict(key: str) -> dict | None:
            value = data.get(key)
            return dict(value) if value is not None else None

        def optional_float(key: str) -> float | None:
            value = data.get(key)
            return float(value) if value is not None else None

        return cls(
            model_type=str(data.get("mode", "generic")),
            requests=int(data.get("requests", 0)),
            zero_chunk_requests=int(data.get("zero_chunk_requests", 0)),
            total_chunks=int(data.get("total_chunks", 0)),
            total_bytes=int(data.get("total_bytes", 0)),
            chunks_per_request=dict(data.get("chunks_per_request") or {}),
            ttft_ms=dict(data.get("ttft_ms") or {}),
            total_ms=dict(data.get("total_ms") or {}),
            itl_ms=optional_dict("itl_ms"),
            tpot_ms=optional_dict("tpot_ms"),
            tokens_per_sec=optional_float("tokens_per_sec"),
            tokens_per_sec_e2e=optional_float("tokens_per_sec_e2e"),
            tokens_per_sec_aggregate=optional_float("tokens_per_sec_aggregate"),
            tokens_per_request=optional_dict("tokens_per_request"),
            token_count_basis=data.get("token_count_basis"),
            rtf=optional_dict("rtf"),
            goodput=optional_dict("goodput"),
        )


def _round_percentiles(p: dict) -> dict:
    """Round all values in a percentile dict to 2 decimal places."""
    return {k: round(v, 2) for k, v in p.items()}


# ── Bidi session datatypes ─────────────────────────────────────────────────


@dataclass
class BidiSessionRecord:
    """Per-session raw measurements (one per completed bidi session).

    Failed sessions raise through the adapter and are counted by ``run()``;
    only successful sessions produce records (parity with streaming).
    """

    open_latency_ms: float | None = None  # open sent → first S→C frame
    chunk_roundtrips_ms: list[float] = field(default_factory=list)  # lock-step only
    consumer_chunks: int = 0  # S→C data frames received
    producer_chunks: int = 0  # data chunks sent (open frame excluded)
    close_to_final_ms: float | None = None  # close sent → done received
    session_duration_ms: float | None = None  # open sent → done received
    total_bytes_sent: int = 0
    total_bytes_recv: int = 0


@dataclass
class BidiSessionMetrics:
    """Aggregated bidi session metrics for one benchmark run."""

    transport: str  # "ws" | "h2" | "grpc"
    pacing_mode: str  # "lock_step" | "real_time" | "speedup"
    sessions: int
    failed_sessions: int
    open_latency_ms: dict  # percentiles
    close_to_final_ms: dict  # percentiles
    session_duration_ms: dict  # percentiles
    chunks_per_session: dict  # percentiles, consumer side
    chunk_roundtrip_ms: dict | None = None  # lock-step only
    sessions_per_sec: float | None = None  # sessions / window

    def to_dict(self) -> dict:
        d: dict = {
            "transport": self.transport,
            "pacing_mode": self.pacing_mode,
            "sessions": self.sessions,
            "failed_sessions": self.failed_sessions,
            "open_latency_ms": _round_percentiles(self.open_latency_ms),
            "close_to_final_ms": _round_percentiles(self.close_to_final_ms),
            "session_duration_ms": _round_percentiles(self.session_duration_ms),
            "chunks_per_session": _round_percentiles(self.chunks_per_session),
        }
        if self.chunk_roundtrip_ms is not None:
            d["chunk_roundtrip_ms"] = _round_percentiles(self.chunk_roundtrip_ms)
        if self.sessions_per_sec is not None:
            d["sessions_per_sec"] = round(self.sessions_per_sec, 2)
        return d

    @classmethod
    def from_dict(cls, data: dict) -> BidiSessionMetrics:
        """Build bidi session metrics from a Rust client ``bidi`` document.

        The Rust benchmark client omits optional metric sections that have no
        data, so absent ``chunk_roundtrip_ms``/``sessions_per_sec`` keys map
        to ``None`` rather than zero.
        """

        def optional_dict(key: str) -> dict | None:
            value = data.get(key)
            return dict(value) if value is not None else None

        def optional_float(key: str) -> float | None:
            value = data.get(key)
            return float(value) if value is not None else None

        return cls(
            transport=str(data.get("transport", "")),
            pacing_mode=str(data.get("pacing_mode", "lock_step")),
            sessions=int(data.get("sessions", 0)),
            failed_sessions=int(data.get("failed_sessions", 0)),
            open_latency_ms=dict(data.get("open_latency_ms") or {}),
            close_to_final_ms=dict(data.get("close_to_final_ms") or {}),
            session_duration_ms=dict(data.get("session_duration_ms") or {}),
            chunks_per_session=dict(data.get("chunks_per_session") or {}),
            chunk_roundtrip_ms=optional_dict("chunk_roundtrip_ms"),
            sessions_per_sec=optional_float("sessions_per_sec"),
        )


Payload = Union[dict, Callable[[], dict]]

#: Below this many completed requests, percentile conclusions (esp. p99) are
#: unreliable: max(300, 10 * concurrency). 300 = AIPerf SLA "coarse" tier;
#: 10x concurrency = rule of thumb for reaching steady state per slot.
MIN_SAMPLES_BASE = 300

#: Cap on retained error messages. A sustained failure (dead endpoint) would
#: otherwise retain one string per failed request for the whole run; ``failed``
#: remains the authoritative count and ``errors_truncated`` counts the rest.
MAX_STORED_ERRORS = 100

#: Percentile fraction -> precomputed-aggregate key used by external engines.
_PERCENTILE_KEYS = {0.5: "p50", 0.9: "p90", 0.95: "p95", 0.99: "p99"}


class RequestError(Exception):
    """Base for classified request failures (see ``error_kinds``)."""

    kind = "transport"


class RequestTimeoutError(RequestError):
    kind = "timeout"


class RequestConnectError(RequestError):
    kind = "connect"


class RequestTransportError(RequestError):
    kind = "transport"


class RequestStatusError(RequestError):
    kind = "status"

    def __init__(self, status_code: int):
        super().__init__(f"HTTP status {status_code}")
        self.status_code = status_code


class RequestStreamError(RequestError):
    """SSE ``{"error": "..."}`` event or stream-level protocol error."""

    kind = "stream"


class RequestGrpcError(RequestError):
    """gRPC non-OK status (server rejection or mid-stream RPC failure).

    Buckets as ``"status"`` — the gRPC counterpart of an HTTP error status.
    """

    kind = "status"


class RequestCanceledError(RequestError):
    """Client-initiated cancel mid-stream."""

    kind = "canceled"


@dataclass
class BenchmarkResult:
    """Results from a benchmark run."""

    total_requests: int = 0
    successful: int = 0
    failed: int = 0
    latencies: list[float] = field(default_factory=list)
    #: Per-request send timestamps (perf_counter_ns), stored alongside
    #: latencies so coordinated-omission correction can be computed post-hoc.
    send_times_ns: list[int] = field(default_factory=list)
    duration: float = 0.0
    errors: list[str] = field(default_factory=list)
    #: Error messages not retained because ``errors`` reached
    #: :data:`MAX_STORED_ERRORS`; ``failed`` is still the total failure count.
    errors_truncated: int = 0
    # Measured window in seconds: first request sent -> last successful
    # response received. Throughput is computed over this window so trailing
    # idle time and failed fast-paths do not distort the rate.
    window: float = 0.0
    # Window endpoints (perf_counter_ns); the multi-process parent merges
    # children into a union window = max(last_t1) - min(first_t0).
    first_t0_ns: int | None = None
    last_t1_ns: int | None = None
    warmup_requests: int = 0
    drained_in_grace: int = 0
    dropped_inflight: int = 0
    error_kinds: dict[str, int] = field(default_factory=dict)
    warnings: list[str] = field(default_factory=list)
    load_mode: str = "closed-loop"
    target_rate: float | None = None
    stream_metrics: StreamMetrics | None = None
    bidi_metrics: BidiSessionMetrics | None = None
    # Raw per-request records, attached by run_stream/run_bidi for exact
    # cross-process merging; intentionally absent from to_dict().
    stream_records: list[StreamRequestRecord] | None = None
    bidi_records: list[BidiSessionRecord] | None = None
    #: Driver that produced the result ("python" or "rust").
    engine: str = "python"
    # Precomputed aggregates from an external engine (the Rust benchmark
    # client): raw samples are unavailable, so these carry the latency,
    # coordinated-omission, stream, and bidi documents verbatim.
    _latency_ms: dict | None = None
    _co_corrected_ms: dict | None = None
    _stream_dict: dict | None = None
    _bidi_dict: dict | None = None

    @property
    def throughput(self) -> float:
        return self.successful / self.window if self.window > 0 else 0.0

    @property
    def has_latency(self) -> bool:
        """True when latency data exists, either raw or precomputed."""
        if self._latency_ms is not None:
            return self.successful > 0
        return bool(self.latencies)

    @property
    def mean_latency(self) -> float:
        if self._latency_ms is not None:
            return float(self._latency_ms.get("mean", 0.0))
        return statistics.mean(self.latencies) if self.latencies else 0.0

    @property
    def p50(self) -> float:
        return self._percentile(0.5)

    @property
    def p90(self) -> float:
        return self._percentile(0.9)

    @property
    def p95(self) -> float:
        return self._percentile(0.95)

    @property
    def p99(self) -> float:
        return self._percentile(0.99)

    @property
    def min_latency(self) -> float:
        if self._latency_ms is not None:
            return float(self._latency_ms.get("min", 0.0))
        return min(self.latencies) if self.latencies else 0.0

    @property
    def max_latency(self) -> float:
        if self._latency_ms is not None:
            return float(self._latency_ms.get("max", 0.0))
        return max(self.latencies) if self.latencies else 0.0

    @property
    def co_corrected_max(self) -> float:
        """Largest coordinated-omission-corrected latency in ms."""
        if self._co_corrected_ms is not None:
            return float(self._co_corrected_ms.get("max", 0.0))
        corrected = self.corrected_latencies
        return max(corrected) if corrected else 0.0

    @property
    def corrected_latencies(self) -> list[float]:
        """CO-corrected latencies (ms) using intended-send-time correction.

        Reconstructs a notional open-loop schedule: requests are evenly
        spaced across the measured window.  Queueing delay at the load
        generator (coordinated omission) is added back so the corrected
        latency approximates what an open-loop client would observe.

        Returns an empty list for results that only carry precomputed
        aggregates (no raw samples), and a copy of ``latencies`` when
        there are < 2 samples or no send timestamps are stored.
        """
        if self._latency_ms is not None:
            return []
        if len(self.latencies) < 2 or len(self.send_times_ns) != len(self.latencies):
            return list(self.latencies)
        pairs = sorted(zip(self.send_times_ns, self.latencies))
        first_send = pairs[0][0]
        interval = self.window / len(pairs) if self.window > 0 else 0.0
        if interval <= 0:
            return list(self.latencies)
        corrected: list[float] = []
        for i, (actual_send_ns, svc_ms) in enumerate(pairs):
            intended_send_ns = first_send + int(i * interval * 1e9)
            # Queueing delay = how much later than intended this request was
            # actually sent.  Add it to the service-time latency.
            queue_delay_ms = max(0.0, (actual_send_ns - intended_send_ns) / 1e6)
            corrected.append(svc_ms + queue_delay_ms)
        return corrected

    def _co_corrected_percentile(self, p: float) -> float:
        if self._co_corrected_ms is not None:
            key = _PERCENTILE_KEYS.get(p)
            return float(self._co_corrected_ms.get(key, 0.0)) if key else 0.0
        corrected = self.corrected_latencies
        if not corrected:
            return 0.0
        return float(np.percentile(corrected, p * 100, method="linear"))

    def _percentile(self, p: float) -> float:
        if self._latency_ms is not None:
            key = _PERCENTILE_KEYS.get(p)
            return float(self._latency_ms.get(key, 0.0)) if key else 0.0
        if not self.latencies:
            return 0.0
        return float(np.percentile(self.latencies, p * 100, method="linear"))

    def to_dict(self) -> dict:
        achieved_rate = self.total_requests / self.window if self.window > 0 else 0.0
        if self._latency_ms is not None:
            latency = {
                key: round(float(self._latency_ms.get(key, 0.0)), 2)
                for key in ("mean", "stddev", "p50", "p90", "p95", "p99", "min", "max")
            }
        else:
            latency = {
                "mean": round(self.mean_latency, 2),
                "stddev": round(statistics.stdev(self.latencies) if len(self.latencies) >= 2 else 0.0, 2),
                "p50": round(self.p50, 2),
                "p90": round(self.p90, 2),
                "p95": round(self.p95, 2),
                "p99": round(self.p99, 2),
                "min": round(self.min_latency, 2),
                "max": round(self.max_latency, 2),
            }
        if self._co_corrected_ms is not None:
            co_corrected = {
                key: round(float(self._co_corrected_ms.get(key, 0.0)), 2)
                for key in ("p50", "p90", "p95", "p99", "max")
            }
        else:
            co_corrected = {
                "p50": round(self._co_corrected_percentile(0.50), 2),
                "p90": round(self._co_corrected_percentile(0.90), 2),
                "p95": round(self._co_corrected_percentile(0.95), 2),
                "p99": round(self._co_corrected_percentile(0.99), 2),
                "max": round(self.co_corrected_max, 2),
            }
        if self._stream_dict is not None:
            stream = self._stream_dict
        else:
            stream = self.stream_metrics.to_dict() if self.stream_metrics else None
        if self._bidi_dict is not None:
            bidi = self._bidi_dict
        else:
            bidi = self.bidi_metrics.to_dict() if self.bidi_metrics else None
        d: dict = {
            "engine": self.engine,
            "load_mode": self.load_mode,
            "latency_basis": "service-time",
            "percentile_method": "linear",
            "total_requests": self.total_requests,
            "successful": self.successful,
            "failed": self.failed,
            "error_kinds": dict(self.error_kinds),
            "throughput": round(self.throughput, 2),
            "achieved_rate": round(achieved_rate, 2),
            "duration": round(self.duration, 3),
            # Microsecond precision keeps sub-millisecond windows non-zero.
            "window": round(self.window, 6),
            "warmup_requests": self.warmup_requests,
            "drained_in_grace": self.drained_in_grace,
            "dropped_inflight": self.dropped_inflight,
            "latency_ms": latency,
            "latency_co_corrected_ms": co_corrected,
            "warnings": list(self.warnings),
            "errors": self.errors,
            "errors_truncated": self.errors_truncated,
            "stream": stream,
            "bidi": bidi,
        }
        if self.target_rate is not None:
            d["target_rate"] = self.target_rate
        return d

    @classmethod
    def from_dict(cls, data: dict) -> BenchmarkResult:
        """Build a result from an external engine's JSON document.

        The Rust benchmark client emits the same schema as :meth:`to_dict`
        and reports precomputed aggregates instead of raw samples; those
        ride on the private ``_*_dict`` fields so the property accessors
        and rendering behave identically.
        """
        latency = data.get("latency_ms")
        co_corrected = data.get("latency_co_corrected_ms")
        stream = data.get("stream")
        bidi = data.get("bidi")
        # External engines may return every failure message; keep the same
        # bounded-report invariant as the native path.
        errors = list(data.get("errors") or [])
        return cls(
            total_requests=int(data.get("total_requests", 0)),
            successful=int(data.get("successful", 0)),
            failed=int(data.get("failed", 0)),
            duration=float(data.get("duration", 0.0)),
            window=float(data.get("window", 0.0)),
            warmup_requests=int(data.get("warmup_requests", 0)),
            drained_in_grace=int(data.get("drained_in_grace", 0)),
            dropped_inflight=int(data.get("dropped_inflight", 0)),
            error_kinds=dict(data.get("error_kinds") or {}),
            warnings=list(data.get("warnings") or []),
            errors=errors[:MAX_STORED_ERRORS],
            errors_truncated=int(data.get("errors_truncated", 0))
            + max(len(errors) - MAX_STORED_ERRORS, 0),
            load_mode=str(data.get("load_mode", "closed-loop")),
            target_rate=data.get("target_rate"),
            engine=str(data.get("engine", "rust")),
            _latency_ms=dict(latency) if latency is not None else None,
            _co_corrected_ms=dict(co_corrected) if co_corrected is not None else None,
            stream_metrics=(
                StreamMetrics.from_dict(stream) if isinstance(stream, dict) else None
            ),
            _stream_dict=stream,
            bidi_metrics=(
                BidiSessionMetrics.from_dict(bidi)
                if isinstance(bidi, dict)
                else None
            ),
            _bidi_dict=bidi,
        )


class _InflightTasks:
    """Track dispatched tasks without retaining completed ones.

    Open-loop dispatch creates one task per request; keeping them in a list
    until the run ends retains a Task (and its frame) per dispatched request,
    which grows with ``rate * duration``.  A done callback removes each task
    as soon as it finishes, so the set holds only in-flight work.  The
    callback also retrieves terminal exceptions that would otherwise be lost
    once the task is dropped; :meth:`raise_first_error` re-raises them after
    the drain, preserving the pre-existing failure semantics.
    """

    def __init__(self) -> None:
        self._tasks: set[asyncio.Task] = set()
        self._errors: list[BaseException] = []

    def __len__(self) -> int:
        return len(self._tasks)

    def add(self, task: asyncio.Task) -> None:
        self._tasks.add(task)
        task.add_done_callback(self._completed)

    def _completed(self, task: asyncio.Task) -> None:
        self._tasks.discard(task)
        if not task.cancelled():
            exc = task.exception()
            # Retrieve every terminal exception so asyncio does not warn
            # "never retrieved"; only the first is needed to re-raise.
            if exc is not None and not self._errors:
                self._errors.append(exc)

    def snapshot(self) -> list[asyncio.Task]:
        return list(self._tasks)

    def raise_first_error(self) -> None:
        if self._errors:
            raise self._errors[0]


class BenchmarkEngine:
    """Run async benchmarks against an inference target."""

    async def run(
        self,
        target: Callable[[dict], Awaitable[dict]],
        payload: Payload,
        concurrency: int = 1,
        duration: float | None = None,
        total_requests: int | None = None,
        warmup_requests: int = 0,
        grace_period: float = 30.0,
        rate: float | None = None,
        min_samples: int | None = None,
    ) -> BenchmarkResult:
        """Run benchmark and return results.

        Args:
            target: Async callable that sends one inference request.
            payload: Request payload dict, or a zero-arg callable returning a
                fresh payload per request (e.g. round-robin over files).
            concurrency: For closed-loop: number of worker coroutines.  For
                open-loop (``rate`` set): max in-flight requests via semaphore.
            duration: Run for N seconds (fixed-duration mode).
            total_requests: Run exactly N requests (fixed-count mode).
            warmup_requests: Number of warmup requests before measurement;
                their samples are discarded.
            grace_period: After the deadline, stop dispatching and wait at
                most this many seconds for in-flight requests (drain).
            rate: Constant arrival rate in req/s (open-loop).  When set,
                requests are dispatched on a fixed-interval schedule
                independent of response times, eliminating coordinated
                omission at the load generator.
            min_samples: Override the sample-size warning threshold
                (default ``max(300, 10*concurrency)``).  Used by bidi
                sessions whose per-unit cost makes 300 samples impractical.

        Either ``duration`` or ``total_requests`` must be provided.
        """
        if duration is None and total_requests is None:
            raise ValueError("Either duration or total_requests must be provided")
        if concurrency < 1:
            raise ValueError(f"concurrency must be >= 1, got {concurrency}")
        if rate is not None and rate <= 0:
            raise ValueError(f"rate must be > 0, got {rate}")

        payload_factory = payload if callable(payload) else (lambda: payload)

        cpu0 = os.times()
        wall0 = time.perf_counter()

        # Warmup — samples discarded, not measured.
        for _ in range(warmup_requests):
            try:
                await target(payload_factory())
            except Exception:
                pass

        start_time = time.perf_counter()

        if rate is not None:
            result = await self._run_open_loop(
                target, payload_factory, concurrency, rate,
                duration or 0.0, total_requests, grace_period,
            )
            result.load_mode = "open-loop"
            result.target_rate = rate
        elif total_requests is not None:
            result = await self._run_fixed_count(
                target, payload_factory, concurrency, total_requests
            )
        else:
            result = await self._run_fixed_duration(
                target, payload_factory, concurrency, duration or 0.0, grace_period
            )

        result.duration = time.perf_counter() - start_time
        result.warmup_requests = warmup_requests

        min_samples_threshold = (
            min_samples
            if min_samples is not None
            else max(MIN_SAMPLES_BASE, 10 * concurrency)
        )
        if result.successful < min_samples_threshold:
            basis = (
                f"min_samples={min_samples}"
                if min_samples is not None
                else "max(300, 10*concurrency)"
            )
            result.warnings.append(
                f"Sample size {result.successful} < {min_samples_threshold} "
                f"({basis}); latency percentiles (esp. p99) "
                f"may be unreliable — increase duration/requests"
            )

        cpu1 = os.times()
        cpu_used = (cpu1.user + cpu1.system) - (cpu0.user + cpu0.system)
        warning = self._cpu_saturation_warning(
            cpu_used=cpu_used, wall=time.perf_counter() - wall0
        )
        if warning:
            result.warnings.append(warning)

        return result

    async def run_stream(
        self,
        target: Callable[[dict], AsyncIterator[StreamChunk]],
        payload: Payload,
        concurrency: int = 1,
        duration: float | None = None,
        total_requests: int | None = None,
        warmup_requests: int = 0,
        grace_period: float = 30.0,
        rate: float | None = None,
        model_type: str = "llm",
        request_meta: Callable[[dict], dict | None] | None = None,
        goodput_slo: dict | None = None,
        slo_attainment_target: float = 0.95,
        token_counter: Callable[[StreamChunk], int | None] | None = None,
        min_samples: int | None = None,
    ) -> BenchmarkResult:
        """Run streaming benchmark — adapter over unmodified ``run()``.

        Wraps a streaming *target* (``async for chunk in target(payload)``)
        as a unary callable that fully consumes the stream, records raw
        ``StreamRequestRecord`` timings, and returns ``{"ok": True}``.
        The adapter is passed to the unmodified ``run()``, so warmup,
        worker pool, grace drain, window, sample-size/CPU warnings are
        all reused with zero changes.

        After ``run()`` returns, ``compute_stream_metrics`` is called to
        produce model-specific metrics and attached to ``result.stream_metrics``.
        """
        from lite_server.benchmark.stream_metrics import MODEL_TYPES, compute_stream_metrics

        if model_type not in MODEL_TYPES:
            raise ValueError(
                f"model_type must be one of {MODEL_TYPES}, got {model_type!r}"
            )

        payload_factory = payload if callable(payload) else (lambda: payload)

        records: list[StreamRequestRecord] = []
        warmup_left = warmup_requests

        async def adapter(p: dict) -> dict:
            nonlocal warmup_left
            # Warmup calls (run() discards their samples) must not leak
            # into stream metrics either — record only measured requests.
            is_warmup = warmup_left > 0
            if is_warmup:
                warmup_left -= 1

            t0 = time.perf_counter_ns()
            rec = StreamRequestRecord()
            if request_meta is not None:
                rec.request_meta = request_meta(p)

            prev_ts_ns: int | None = None
            chunk_idx = 0

            try:
                async for chunk in target(p):
                    now_ns = time.perf_counter_ns()

                    # Empty-chunk filtering: chunks with no data
                    # are not counted toward chunk_count / TTFT / ITL, but
                    # their bytes still count and their meta still aggregates.
                    is_empty = chunk.data is None or (
                        isinstance(chunk.data, (str, bytes)) and len(chunk.data) == 0
                    )

                    if not is_empty:
                        chunk_idx += 1
                        if rec.ttft_ms is None:
                            rec.ttft_ms = (now_ns - t0) / 1e6
                        if prev_ts_ns is not None:
                            rec.inter_chunk_ms.append((now_ns - prev_ts_ns) / 1e6)
                        prev_ts_ns = now_ns

                    # Bytes: use explicit size or fall back to len(data)
                    if chunk.size_bytes is not None:
                        rec.total_bytes += chunk.size_bytes
                    elif isinstance(chunk.data, (str, bytes)):
                        rec.total_bytes += len(chunk.data)

                    # Meta aggregation
                    if chunk.meta is not None:
                        rec.chunk_metas.append(chunk.meta)
                        for mk, mv in chunk.meta.items():
                            if isinstance(mv, (int, float)):
                                rec.meta_totals[mk] = rec.meta_totals.get(mk, 0.0) + mv

                    # Client-side token counting: fills
                    # meta_totals["token_count"] when the model does not
                    # report it (counter returns None when meta already has
                    # a count — no double counting).
                    if token_counter is not None:
                        counted = token_counter(chunk)
                        if counted is not None:
                            rec.meta_totals["token_count"] = (
                                rec.meta_totals.get("token_count", 0.0) + counted
                            )

            except asyncio.CancelledError:
                raise
            except Exception:
                raise

            rec.chunk_count = chunk_idx
            t1 = time.perf_counter_ns()
            if chunk_idx > 0:
                rec.total_ms = (t1 - t0) / 1e6
            if not is_warmup:
                records.append(rec)
            return {"ok": True}

        # Call unmodified run() — the adapter is a normal unary target
        result = await self.run(
            target=adapter,
            payload=payload_factory,
            concurrency=concurrency,
            duration=duration,
            total_requests=total_requests,
            warmup_requests=warmup_requests,
            grace_period=grace_period,
            rate=rate,
            min_samples=min_samples,
        )

        # Compute stream metrics and attach; raw records ride along so the
        # multi-process parent can re-aggregate exactly.
        result.stream_records = records
        sm = compute_stream_metrics(records, model_type, window_secs=result.window or None)
        result.stream_metrics = sm

        if goodput_slo is not None:
            from lite_server.benchmark.stream_metrics import compute_goodput

            sm.goodput = compute_goodput(
                records, goodput_slo, model_type=model_type,
                throughput=result.throughput,
                attainment_target=slo_attainment_target,
            )

        if sm.zero_chunk_requests > 0:
            result.warnings.append(
                f"{sm.zero_chunk_requests}/{sm.requests} requests "
                f"received zero chunks — check model output format or "
                f"increase stream-read-timeout"
            )

        if sm.token_count_basis == "mixed":
            result.warnings.append(
                "Mixed token count basis: some requests reported "
                "token_count metadata, others fell back to chunk_count "
                "estimation — token metrics are partially estimated"
            )

        return result

    async def run_bidi(
        self,
        session_runner: Callable[[list], Awaitable[BidiSessionRecord]],
        payload: Payload,
        concurrency: int = 1,
        duration: float | None = None,
        total_requests: int | None = None,
        warmup_requests: int = 0,
        grace_period: float = 30.0,
        transport: str = "ws",
        pacing_mode: str = "lock_step",
        min_sessions: int = 30,
        min_samples: int | None = None,
    ) -> BenchmarkResult:
        """Run bidi session benchmark — adapter over unmodified ``run()``
        (same pattern as ``run_stream``).

        Wraps *session_runner* (one full bidi session per call) as a unary
        callable; the adapter's latency is the session e2e duration.  Only
        successful sessions produce records — failures raise through to
        ``run()``'s error buckets.  ``min_sessions`` replaces the default
        300-based sample warning threshold.
        """
        from lite_server.benchmark.bidi_metrics import compute_bidi_metrics

        payload_factory = payload if callable(payload) else (lambda: payload)

        records: list[BidiSessionRecord] = []
        warmup_left = warmup_requests

        async def adapter(script: list) -> dict:
            nonlocal warmup_left
            is_warmup = warmup_left > 0
            if is_warmup:
                warmup_left -= 1
            rec = await session_runner(script)
            if not is_warmup:
                records.append(rec)
            return {"ok": True}

        result = await self.run(
            target=adapter,
            payload=payload_factory,
            concurrency=concurrency,
            duration=duration,
            total_requests=total_requests,
            warmup_requests=warmup_requests,
            grace_period=grace_period,
            min_samples=min_samples if min_samples is not None else min_sessions,
        )

        result.bidi_records = records
        result.bidi_metrics = compute_bidi_metrics(
            records,
            transport=transport,
            pacing_mode=pacing_mode,
            failed_sessions=result.failed,
            window_secs=result.window or None,
        )
        return result

    @staticmethod
    def _cpu_saturation_warning(cpu_used: float, wall: float) -> str | None:
        """Warn when the load generator itself nears single-core saturation."""
        if wall <= 0:
            return None
        if cpu_used / wall > 0.7:
            return (
                "Benchmark client CPU usage exceeded 70% of one core — the "
                "load generator may be the bottleneck and results may be "
                "distorted; cross-check with lower concurrency"
            )
        return None

    async def _send(
        self,
        target: Callable[[dict], Awaitable[dict]],
        payload_factory: Callable[[], dict],
        result: BenchmarkResult,
        state: dict,
        deadline_ns: int | None,
    ) -> None:
        """Send one request and record the outcome into ``result``/``state``."""
        payload = payload_factory()
        state["started"] += 1
        t0 = time.perf_counter_ns()
        if state["first_t0_ns"] is None:
            state["first_t0_ns"] = t0
        try:
            await target(payload)
        except asyncio.CancelledError:
            # In-flight at grace expiry: must propagate; NOT counted in
            # total_requests — dropped_inflight = started - total_requests.
            raise
        except Exception as e:
            kind = e.kind if isinstance(e, RequestError) else "unknown"
            result.error_kinds[kind] = result.error_kinds.get(kind, 0) + 1
            result.failed += 1
            if len(result.errors) < MAX_STORED_ERRORS:
                result.errors.append(str(e))
            else:
                result.errors_truncated += 1
            result.total_requests += 1
        else:
            t1 = time.perf_counter_ns()
            result.latencies.append((t1 - t0) / 1e6)
            result.send_times_ns.append(t0)
            result.successful += 1
            result.total_requests += 1
            state["last_t1_ns"] = t1
            if deadline_ns is not None and t1 > deadline_ns:
                result.drained_in_grace += 1

    def _finish_window(self, result: BenchmarkResult, state: dict) -> None:
        result.first_t0_ns = state.get("first_t0_ns")
        result.last_t1_ns = state.get("last_t1_ns")
        if result.first_t0_ns is not None and result.last_t1_ns is not None:
            result.window = (result.last_t1_ns - result.first_t0_ns) / 1e9

    async def _run_fixed_duration(
        self,
        target: Callable[[dict], Awaitable[dict]],
        payload_factory: Callable[[], dict],
        concurrency: int,
        duration: float,
        grace_period: float,
    ) -> BenchmarkResult:
        result = BenchmarkResult()
        state = {"started": 0, "first_t0_ns": None, "last_t1_ns": None}
        deadline_ns = time.perf_counter_ns() + int(duration * 1e9)

        async def worker() -> None:
            while time.perf_counter_ns() < deadline_ns:
                await self._send(target, payload_factory, result, state, deadline_ns)

        workers = [asyncio.create_task(worker()) for _ in range(concurrency)]
        remaining = (deadline_ns - time.perf_counter_ns()) / 1e9
        try:
            await asyncio.wait_for(
                asyncio.gather(*workers), timeout=max(remaining, 0.0) + grace_period
            )
        except asyncio.TimeoutError:
            for w in workers:
                w.cancel()
            await asyncio.gather(*workers, return_exceptions=True)

        result.dropped_inflight = state["started"] - result.total_requests
        self._finish_window(result, state)
        return result

    async def _run_open_loop(
        self,
        target: Callable[[dict], Awaitable[dict]],
        payload_factory: Callable[[], dict],
        concurrency: int,
        rate: float,
        duration: float,
        total_requests: int | None,
        grace_period: float,
    ) -> BenchmarkResult:
        """Open-loop: dispatch requests at ``rate`` req/s, cap at ``concurrency``.

        Requests are sent on a fixed-interval schedule independent of response
        times, so coordinated omission is structurally avoided.

        Terminates when *either* the duration deadline expires or
        ``total_requests`` have been dispatched (whichever comes first).
        """
        result = BenchmarkResult()
        state: dict = {
            "started": 0, "first_t0_ns": None, "last_t1_ns": None,
            "schedule_misses": 0, "sem_wait_total_ns": 0,
        }
        interval_s = 1.0 / rate
        sem = asyncio.Semaphore(concurrency)
        deadline_ns = time.perf_counter_ns() + int(duration * 1e9)

        async def do_one() -> None:
            _before_sem = time.perf_counter_ns()
            async with sem:
                _after_sem = time.perf_counter_ns()
                state["sem_wait_total_ns"] += _after_sem - _before_sem
                await self._send(target, payload_factory, result, state, deadline_ns)

        inflight = _InflightTasks()
        next_tick = time.perf_counter_ns()
        dispatched = 0

        def _should_continue() -> bool:
            if total_requests is not None and dispatched >= total_requests:
                return False
            if duration > 0 and time.perf_counter_ns() >= deadline_ns:
                return False
            return True

        while _should_continue():
            inflight.add(asyncio.create_task(do_one()))
            dispatched += 1
            next_tick += int(interval_s * 1e9)
            now_ns = time.perf_counter_ns()
            sleep_ns = next_tick - now_ns
            if sleep_ns > 0:
                await asyncio.sleep(sleep_ns / 1e9)
            else:
                state["schedule_misses"] += 1

        # Drain: wait for in-flight requests up to grace_period. Completed
        # tasks were already pruned, so only the tail remains to await.
        pending = inflight.snapshot()
        if pending:
            remaining = (deadline_ns - time.perf_counter_ns()) / 1e9
            try:
                await asyncio.wait_for(
                    asyncio.gather(*pending), timeout=max(remaining, 0.0) + grace_period,
                )
            except asyncio.TimeoutError:
                for t in pending:
                    t.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
        inflight.raise_first_error()

        result.dropped_inflight = state["started"] - result.total_requests
        self._finish_window(result, state)

        # Warn when the load generator cannot sustain the target rate
        dispatched_count = dispatched
        if dispatched_count > 0 and result.window > 0:
            achieved = dispatched_count / result.window
            shortfall = (rate - achieved) / rate if rate > 0 else 0.0
            miss_pct = state["schedule_misses"] / dispatched_count
            sem_wait_ms = state["sem_wait_total_ns"] / 1e6
            if miss_pct > 0.05:
                result.warnings.append(
                    f"Open-loop dispatch fell behind schedule on "
                    f"{state['schedule_misses']}/{dispatched_count} ticks "
                    f"({miss_pct:.1%}); target rate {rate:.0f} req/s but "
                    f"achieved only {achieved:.0f} req/s "
                    f"(shortfall {shortfall:.1%})"
                )
            elif shortfall > 0.1:
                result.warnings.append(
                    f"Target rate {rate:.0f} req/s but achieved dispatch "
                    f"rate is only {achieved:.0f} req/s "
                    f"(shortfall {shortfall:.1%}); semaphore wait "
                    f"{sem_wait_ms:.0f}ms — concurrency={concurrency} "
                    f"may be the bottleneck"
                )

        return result

    async def _run_fixed_count(
        self,
        target: Callable[[dict], Awaitable[dict]],
        payload_factory: Callable[[], dict],
        concurrency: int,
        total_requests: int,
    ) -> BenchmarkResult:
        result = BenchmarkResult()
        state = {"started": 0, "first_t0_ns": None, "last_t1_ns": None}
        counter = 0

        async def worker() -> None:
            nonlocal counter
            while True:
                if counter >= total_requests:
                    return
                counter += 1  # no await between check and increment — atomic
                await self._send(target, payload_factory, result, state, None)

        worker_count = min(concurrency, total_requests)
        workers = [asyncio.create_task(worker()) for _ in range(worker_count)]
        await asyncio.gather(*workers)

        self._finish_window(result, state)
        return result
