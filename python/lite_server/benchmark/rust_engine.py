"""Bridge to the Rust benchmark client binary.

The ``lite-server-bench`` binary consumes a JSON ``BenchSpec`` (``--spec``)
and writes a JSON ``BenchReport`` (``--output``)::

    {"engine": "rust", "results": [<BenchResult>, ...]}

``BenchResult`` mirrors :meth:`BenchmarkResult.to_dict`, including precomputed
latency and coordinated-omission percentiles. This module covers unary HTTP,
SSE/WS streaming, and bidi sessions over ws/grpc/h2; callers fall back to
Python when the binary is unavailable (``--engine auto``).
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

from lite_server.benchmark.benchmark import BenchmarkResult


class RustBenchError(RuntimeError):
    """The Rust benchmark client could not be located or did not finish."""


def find_binary() -> str | None:
    """Return the first executable benchmark binary, or ``None``.

    Resolution order: ``LITESERVER_BENCH_BIN``, ``PATH``, then the repository's
    ``target/release`` and ``target/debug`` build outputs.
    """
    candidates: list[Path] = []
    env_binary = os.environ.get("LITESERVER_BENCH_BIN")
    if env_binary:
        candidates.append(Path(env_binary))
    on_path = shutil.which("lite-server-bench")
    if on_path:
        candidates.append(Path(on_path))
    repo_root = Path(__file__).resolve().parents[3]
    candidates.extend([
        repo_root / "target" / "release" / "lite-server-bench",
        repo_root / "target" / "debug" / "lite-server-bench",
    ])
    for candidate in candidates:
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return str(candidate)
    return None


def build_unary_spec(
    *,
    url: str,
    headers: dict,
    payloads: list[dict],
    concurrency: int,
    rate: float | None = None,
    duration: float | None = None,
    requests: int | None = None,
    warmup: int = 0,
    grace: float = 30.0,
    randomize_fields: bool = False,
    connect_timeout_ms: int = 5000,
    read_timeout_ms: int = 30000,
    engine: str = "rust",
) -> dict:
    """Build a unary HTTP ``BenchSpec`` document.

    ``rate`` selects open-loop mode; otherwise the run is closed-loop.
    Exactly one of ``duration`` or ``requests`` must be provided.
    """
    if (duration is None) == (requests is None):
        raise ValueError("set exactly one of duration or requests")

    run: dict = {
        "concurrency": int(concurrency),
        "mode": "open" if rate is not None else "closed",
        "warmup": int(warmup),
        "grace": float(grace),
    }
    if rate is not None:
        run["rate"] = float(rate)
    if duration is not None:
        run["duration"] = float(duration)
    if requests is not None:
        run["requests"] = int(requests)

    return {
        "engine": engine,
        "target": {
            "kind": "http",
            "url": url,
            "headers": dict(headers or {}),
            "connect_timeout_ms": int(connect_timeout_ms),
            "read_timeout_ms": int(read_timeout_ms),
        },
        "payloads": list(payloads),
        "payload_mode": "round_robin",
        "randomize_fields": bool(randomize_fields),
        "runs": [run],
    }


def build_stream_spec(
    *,
    url: str,
    headers: dict,
    payloads: list[dict],
    concurrency: int,
    rate: float | None = None,
    duration: float | None = None,
    requests: int | None = None,
    warmup: int = 0,
    grace: float = 30.0,
    model_type: str = "llm",
    slo: dict | None = None,
    tokenizer_path: str | None = None,
    text_field: str | None = None,
    cancel_after: int | None = None,
    read_delay_ms: int | None = None,
    slo_attainment: float = 0.95,
    done_marker: str = "[DONE]",
    connect_timeout_ms: int = 5000,
    read_timeout_ms: int = 300000,
    transport: str = "sse",
    engine: str = "rust",
) -> dict:
    """Build a streaming ``BenchSpec`` document.

    ``transport`` selects the wire protocol: ``sse`` for HTTP server-sent
    events or ``ws`` for a WebSocket stream (``url`` then carries the
    ``ws://`` endpoint). ``rate`` selects open-loop mode; otherwise the run
    is closed-loop. Exactly one of ``duration`` or ``requests`` must be
    provided. The ``tokenizer_path`` must be a local file: the Rust target
    loads it directly rather than resolving a remote tokenizer name.
    """
    if (duration is None) == (requests is None):
        raise ValueError("set exactly one of duration or requests")
    if transport not in ("sse", "ws"):
        raise ValueError(f"unsupported stream transport: {transport!r}")

    run: dict = {
        "concurrency": int(concurrency),
        "mode": "open" if rate is not None else "closed",
        "warmup": int(warmup),
        "grace": float(grace),
    }
    if rate is not None:
        run["rate"] = float(rate)
    if duration is not None:
        run["duration"] = float(duration)
    if requests is not None:
        run["requests"] = int(requests)

    stream: dict = {
        "model_type": model_type,
        "slo": dict(slo or {}),
        "text_field": text_field,
        "cancel_after": cancel_after,
        "read_delay_ms": read_delay_ms,
        "slo_attainment": float(slo_attainment),
    }
    if tokenizer_path is not None:
        stream["tokenizer_path"] = str(tokenizer_path)

    return {
        "engine": engine,
        "target": {
            "kind": transport,
            "url": url,
            "headers": dict(headers or {}),
            "connect_timeout_ms": int(connect_timeout_ms),
            "read_timeout_ms": int(read_timeout_ms),
            "sse": {"done_marker": done_marker, "chunk_meta": "json"},
        },
        "payloads": list(payloads),
        "payload_mode": "round_robin",
        "randomize_fields": False,
        "runs": [run],
        "stream": stream,
    }


def build_bidi_spec(
    *,
    url: str,
    headers: dict,
    scripts: list,
    concurrency: int,
    rate: float | None = None,
    duration: float | None = None,
    requests: int | None = None,
    warmup: int = 0,
    grace: float = 30.0,
    transport: str = "ws",
    model_name: str = "",
    version: str = "",
    pacing: str = "lock_step",
    pace: float | None = None,
    rt_factor: float | None = None,
    min_sessions: int = 30,
    idle_timeout_ms: int = 300000,
    connect_timeout_ms: int = 5000,
    engine: str = "rust",
) -> dict:
    """Build a bidi session ``BenchSpec`` document.

    ``transport`` selects the wire protocol: ``ws`` (WebSocket ``/stream``),
    ``grpc`` (``BidiStream`` RPC), or ``h2`` (HTTP/2 ``/bidi``). ``url`` is the
    endpoint the target dials: a ``ws://`` URL for ws, ``http://host:port`` for
    grpc, and an ``http://`` URL for h2. ``pace`` is in seconds and only
    applies to real-time or speedup pacing. Exactly one of ``duration`` or
    ``requests`` must be provided.
    """
    if (duration is None) == (requests is None):
        raise ValueError("set exactly one of duration or requests")
    if transport not in ("ws", "grpc", "h2"):
        raise ValueError(f"unsupported bidi transport: {transport!r}")

    target: dict = {
        "kind": "h2_bidi" if transport == "h2" else transport,
        "url": url,
        "headers": dict(headers or {}),
        "connect_timeout_ms": int(connect_timeout_ms),
        "read_timeout_ms": int(idle_timeout_ms),
    }
    if transport == "grpc":
        target["grpc"] = {
            "model_name": model_name,
            "version": version,
            "method": "bidi_stream",
        }

    bidi: dict = {
        "enabled": True,
        "pacing": pacing,
        "min_sessions": int(min_sessions),
    }
    if pace is not None:
        bidi["pace_ms"] = int(pace * 1000)
    if pacing == "speedup":
        bidi["speedup"] = float(rt_factor)
    target["bidi"] = bidi

    run: dict = {
        "concurrency": int(concurrency),
        "mode": "open" if rate is not None else "closed",
        "warmup": int(warmup),
        "grace": float(grace),
    }
    if rate is not None:
        run["rate"] = float(rate)
    if duration is not None:
        run["duration"] = float(duration)
    if requests is not None:
        run["requests"] = int(requests)

    return {
        "engine": engine,
        "target": target,
        "payloads": list(scripts),
        "payload_mode": "round_robin",
        "randomize_fields": False,
        "runs": [run],
    }


def run_spec_sync(
    spec: dict,
    binary: str,
    timeout: float | None = None,
) -> dict:
    """Run one spec through ``binary`` and return the parsed report."""
    spec_path: str | None = None
    out_path: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            "w", suffix="-spec.json", delete=False, encoding="utf-8"
        ) as spec_file:
            json.dump(spec, spec_file)
            spec_path = spec_file.name
        handle, out_path = tempfile.mkstemp(suffix="-report.json")
        os.close(handle)

        env = dict(os.environ)
        env["RUST_LOG"] = "error"
        try:
            proc = subprocess.run(
                [binary, "--spec", spec_path, "--output", out_path],
                capture_output=True,
                text=True,
                timeout=timeout,
                env=env,
            )
        except subprocess.TimeoutExpired as e:
            raise RustBenchError(
                f"lite-server-bench timed out after {timeout}s"
            ) from e
        if proc.returncode != 0:
            detail = proc.stderr.strip() or proc.stdout.strip()
            raise RustBenchError(
                f"lite-server-bench exited with status {proc.returncode}: {detail}"
            )
        with open(out_path, encoding="utf-8") as report_file:
            return json.load(report_file)
    finally:
        for path in (spec_path, out_path):
            if path is None:
                continue
            try:
                os.unlink(path)
            except OSError:
                pass


async def _run_report(
    spec: dict,
    binary: str | None,
    timeout: float | None,
) -> dict:
    """Run a spec on the Rust binary and return its first result document."""
    resolved = binary or find_binary()
    if resolved is None:
        raise RustBenchError(
            "lite-server-bench binary not found; build it with "
            "`cargo build --release` or set LITESERVER_BENCH_BIN"
        )
    report = await asyncio.to_thread(run_spec_sync, spec, resolved, timeout)
    results = report.get("results") or []
    if not results:
        raise RustBenchError("lite-server-bench report contains no results")
    return results[0]


async def run_unary(
    spec: dict,
    binary: str | None = None,
    timeout: float | None = None,
) -> BenchmarkResult:
    """Run a unary spec on the Rust binary and return the first result."""
    return BenchmarkResult.from_dict(await _run_report(spec, binary, timeout))


async def run_stream(
    spec: dict,
    binary: str | None = None,
    timeout: float | None = None,
) -> BenchmarkResult:
    """Run a streaming spec on the Rust binary and return the first result."""
    return BenchmarkResult.from_dict(await _run_report(spec, binary, timeout))


async def run_bidi(
    spec: dict,
    binary: str | None = None,
    timeout: float | None = None,
) -> BenchmarkResult:
    """Run a bidi session spec on the Rust binary and return the first result."""
    return BenchmarkResult.from_dict(await _run_report(spec, binary, timeout))
