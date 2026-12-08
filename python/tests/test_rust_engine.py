"""Tests for the Rust benchmark-client bridge and its result mapping."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path

import pytest

from lite_server.benchmark.benchmark import (
    BenchmarkResult,
    BidiSessionMetrics,
    StreamMetrics,
)
import lite_server._bench_binary as bench_binary
from lite_server.benchmark.rust_engine import (
    RustBenchError,
    build_bidi_spec,
    build_stream_spec,
    build_unary_spec,
    find_binary,
    run_bidi,
    run_spec_sync,
    run_stream,
    run_unary,
)

REPORT_RESULT = {
    "engine": "rust",
    "load_mode": "open-loop",
    "target_rate": 500.0,
    "latency_basis": "service-time",
    "percentile_method": "linear",
    "total_requests": 1000,
    "successful": 995,
    "failed": 5,
    "error_kinds": {"timeout": 5},
    "throughput": 99.5,
    "achieved_rate": 100.0,
    "duration": 12.345,
    "window": 10.5,
    "warmup_requests": 50,
    "drained_in_grace": 3,
    "dropped_inflight": 2,
    "latency_ms": {
        "mean": 1.23,
        "stddev": 0.45,
        "p50": 1.0,
        "p90": 1.5,
        "p95": 1.75,
        "p99": 2.0,
        "min": 0.5,
        "max": 3.0,
    },
    "latency_co_corrected_ms": {
        "p50": 1.1,
        "p90": 1.6,
        "p95": 1.85,
        "p99": 2.1,
        "max": 3.1,
    },
    "warnings": ["low sample count"],
    "errors": ["one connection reset"],
    "stream": None,
    "bidi": None,
}


STREAM_DOC = {
    "mode": "llm",
    "requests": 5,
    "zero_chunk_requests": 0,
    "total_chunks": 50,
    "total_bytes": 5000,
    "chunks_per_request": {
        "mean": 10.0,
        "p50": 10.0,
        "p90": 11.0,
        "p95": 12.0,
        "p99": 13.0,
        "min": 8.0,
        "max": 13.0,
    },
    "ttft_ms": {
        "mean": 12.5,
        "p50": 12.0,
        "p90": 13.0,
        "p95": 14.0,
        "p99": 15.0,
        "min": 10.0,
        "max": 15.0,
    },
    "total_ms": {
        "mean": 120.0,
        "p50": 118.0,
        "p90": 130.0,
        "p95": 135.0,
        "p99": 140.0,
        "min": 100.0,
        "max": 140.0,
    },
    "itl_ms": {
        "mean": 2.4,
        "p50": 2.0,
        "p90": 3.0,
        "p95": 3.5,
        "p99": 4.0,
        "min": 1.0,
        "max": 4.0,
    },
    "tpot_ms": {
        "mean": 2.5,
        "p50": 2.2,
        "p90": 3.1,
        "p95": 3.4,
        "p99": 3.8,
        "min": 1.5,
        "max": 3.8,
    },
    "tokens_per_sec": 400.0,
    "tokens_per_sec_e2e": 300.0,
    "tokens_per_sec_aggregate": 200.0,
    "tokens_per_request": {
        "mean": 10.0,
        "p50": 10.0,
        "p90": 10.0,
        "p95": 10.0,
        "p99": 10.0,
        "min": 10.0,
        "max": 10.0,
    },
    "token_count_basis": "exact",
    "goodput": {
        "slo": {"ttft": 200.0},
        "attainment": 0.8,
        "attainment_target": 0.95,
        "goodput_req_per_sec": 4.0,
        "evaluated": 5,
    },
}


BIDI_DOC = {
    "transport": "ws",
    "pacing_mode": "lock_step",
    "sessions": 5,
    "failed_sessions": 1,
    "open_latency_ms": {
        "mean": 10.0,
        "p50": 9.0,
        "p90": 12.0,
        "p95": 13.0,
        "p99": 14.0,
        "min": 8.0,
        "max": 14.0,
    },
    "chunk_roundtrip_ms": {
        "mean": 2.5,
        "p50": 2.0,
        "p90": 3.0,
        "p95": 3.5,
        "p99": 4.0,
        "min": 1.0,
        "max": 4.0,
    },
    "close_to_final_ms": {
        "mean": 5.0,
        "p50": 5.0,
        "p90": 6.0,
        "p95": 6.0,
        "p99": 6.0,
        "min": 4.0,
        "max": 6.0,
    },
    "session_duration_ms": {
        "mean": 100.0,
        "p50": 98.0,
        "p90": 110.0,
        "p95": 115.0,
        "p99": 120.0,
        "min": 90.0,
        "max": 120.0,
    },
    "chunks_per_session": {
        "mean": 3.0,
        "p50": 3.0,
        "p90": 4.0,
        "p95": 4.0,
        "p99": 4.0,
        "min": 2.0,
        "max": 4.0,
    },
    "sessions_per_sec": 1.25,
}


def _write_executable(path, text: str) -> str:
    path.write_text(text, encoding="utf-8")
    os.chmod(path, 0o755)
    return str(path)


def _fake_report_binary(tmp_path) -> str:
    """Write a fake binary that echoes the spec engine into a report."""
    script = f"""#!{sys.executable}
import json
import sys

argv = sys.argv[1:]
spec_path = argv[argv.index("--spec") + 1]
out_path = argv[argv.index("--output") + 1]
with open(spec_path, encoding="utf-8") as spec_file:
    spec = json.load(spec_file)

report = {{
    "engine": spec.get("engine", "rust"),
    "results": [
        {{
            "engine": "rust",
            "load_mode": "closed-loop",
            "latency_basis": "service-time",
            "percentile_method": "linear",
            "total_requests": 7,
            "successful": 6,
            "failed": 1,
            "error_kinds": {{"status": 1}},
            "throughput": 1.5,
            "achieved_rate": 1.75,
            "duration": 4.0,
            "window": 3.5,
            "warmup_requests": 0,
            "drained_in_grace": 0,
            "dropped_inflight": 0,
            "latency_ms": {{
                "mean": 5.0,
                "stddev": 1.0,
                "p50": 4.0,
                "p90": 6.0,
                "p95": 7.0,
                "p99": 8.0,
                "min": 3.0,
                "max": 9.0,
            }},
            "latency_co_corrected_ms": {{
                "p50": 4.5,
                "p90": 6.5,
                "p95": 7.5,
                "p99": 8.5,
                "max": 9.5,
            }},
            "warnings": [],
            "errors": ["HTTP status 500"],
            "stream": None,
            "bidi": None,
        }}
    ],
}}
with open(out_path, "w", encoding="utf-8") as report_file:
    json.dump(report, report_file)
"""
    return _write_executable(tmp_path / "fake-bench", script)


def _failing_binary(tmp_path) -> str:
    script = "#!/bin/sh\necho 'boom from fake binary' >&2\nexit 7\n"
    return _write_executable(tmp_path / "failing-bench", script)


def _fake_stream_report_binary(tmp_path) -> str:
    """Write a fake binary whose result embeds a stream metrics document."""
    result = {
        "engine": "rust",
        "load_mode": "closed-loop",
        "latency_basis": "service-time",
        "percentile_method": "linear",
        "total_requests": 5,
        "successful": 5,
        "failed": 0,
        "error_kinds": {},
        "throughput": 1.0,
        "achieved_rate": 1.0,
        "duration": 5.0,
        "window": 5.0,
        "warmup_requests": 0,
        "drained_in_grace": 0,
        "dropped_inflight": 0,
        "latency_ms": {
            "mean": 120.0,
            "stddev": 5.0,
            "p50": 118.0,
            "p90": 130.0,
            "p95": 135.0,
            "p99": 140.0,
            "min": 100.0,
            "max": 140.0,
        },
        "latency_co_corrected_ms": {
            "p50": 119.0,
            "p90": 131.0,
            "p95": 136.0,
            "p99": 141.0,
            "max": 141.0,
        },
        "warnings": [],
        "errors": [],
        "stream": STREAM_DOC,
        "bidi": None,
    }
    report = {"engine": "rust", "results": [result]}
    script = f"""#!{sys.executable}
import json
import sys

argv = sys.argv[1:]
out_path = argv[argv.index("--output") + 1]
report = {report!r}
with open(out_path, "w", encoding="utf-8") as report_file:
    json.dump(report, report_file)
"""
    return _write_executable(tmp_path / "fake-stream-bench", script)


def _fake_bidi_report_binary(tmp_path) -> str:
    """Write a fake binary whose result embeds a bidi metrics document."""
    result = {
        "engine": "rust",
        "load_mode": "closed-loop",
        "latency_basis": "service-time",
        "percentile_method": "linear",
        "total_requests": 6,
        "successful": 5,
        "failed": 1,
        "error_kinds": {"stream": 1},
        "throughput": 1.0,
        "achieved_rate": 1.0,
        "duration": 5.0,
        "window": 5.0,
        "warmup_requests": 0,
        "drained_in_grace": 0,
        "dropped_inflight": 0,
        "latency_ms": {
            "mean": 100.0,
            "stddev": 5.0,
            "p50": 98.0,
            "p90": 110.0,
            "p95": 115.0,
            "p99": 120.0,
            "min": 90.0,
            "max": 120.0,
        },
        "latency_co_corrected_ms": {
            "p50": 99.0,
            "p90": 111.0,
            "p95": 116.0,
            "p99": 121.0,
            "max": 121.0,
        },
        "warnings": [],
        "errors": ["stream closed early"],
        "stream": None,
        "bidi": BIDI_DOC,
    }
    report = {"engine": "rust", "results": [result]}
    script = f"""#!{sys.executable}
import json
import sys

argv = sys.argv[1:]
out_path = argv[argv.index("--output") + 1]
report = {report!r}
with open(out_path, "w", encoding="utf-8") as report_file:
    json.dump(report, report_file)
"""
    return _write_executable(tmp_path / "fake-bidi-bench", script)


class TestBuildUnarySpec:
    def test_closed_loop_shape_omits_rate_and_duration(self):
        spec = build_unary_spec(
            url="http://127.0.0.1:8000/v2/models/demo/infer",
            headers={"authorization": "Bearer x"},
            payloads=[{"input": 1.0}],
            concurrency=4,
            requests=10,
            warmup=2,
            grace=5.0,
        )

        assert spec["engine"] == "rust"
        assert spec["target"] == {
            "kind": "http",
            "url": "http://127.0.0.1:8000/v2/models/demo/infer",
            "headers": {"authorization": "Bearer x"},
            "connect_timeout_ms": 5000,
            "read_timeout_ms": 30000,
        }
        assert spec["payloads"] == [{"input": 1.0}]
        assert spec["payload_mode"] == "round_robin"
        assert spec["randomize_fields"] is False
        run = spec["runs"][0]
        assert run == {
            "concurrency": 4,
            "mode": "closed",
            "warmup": 2,
            "grace": 5.0,
            "requests": 10,
        }
        assert "rate" not in run
        assert "duration" not in run

    def test_open_loop_shape_includes_rate_and_duration(self):
        spec = build_unary_spec(
            url="http://127.0.0.1:8000/infer",
            headers={},
            payloads=[{"a": 1}],
            concurrency=8,
            rate=100.0,
            duration=2.5,
        )

        run = spec["runs"][0]
        assert run["mode"] == "open"
        assert run["rate"] == 100.0
        assert run["duration"] == 2.5
        assert "requests" not in run

    @pytest.mark.parametrize(
        ("duration", "requests"),
        [(None, None), (1.0, 10)],
    )
    def test_requires_exactly_one_limit(self, duration, requests):
        with pytest.raises(ValueError):
            build_unary_spec(
                url="http://127.0.0.1:8000/infer",
                headers={},
                payloads=[{}],
                concurrency=1,
                duration=duration,
                requests=requests,
            )


class TestBuildStreamSpec:
    def test_closed_loop_shape_includes_stream_options(self):
        spec = build_stream_spec(
            url="http://127.0.0.1:8000/v2/models/demo/generate_stream",
            headers={"authorization": "Bearer x"},
            payloads=[{"prompt": "hi"}],
            concurrency=4,
            requests=10,
            warmup=2,
            grace=5.0,
            model_type="llm",
            tokenizer_path=Path("/tmp/tokenizer.json"),
            text_field="text",
            cancel_after=8,
            read_delay_ms=3,
        )

        assert spec["engine"] == "rust"
        assert spec["target"] == {
            "kind": "sse",
            "url": "http://127.0.0.1:8000/v2/models/demo/generate_stream",
            "headers": {"authorization": "Bearer x"},
            "connect_timeout_ms": 5000,
            "read_timeout_ms": 300000,
            "sse": {"done_marker": "[DONE]", "chunk_meta": "json"},
        }
        assert spec["payloads"] == [{"prompt": "hi"}]
        assert spec["payload_mode"] == "round_robin"
        assert spec["randomize_fields"] is False
        assert spec["runs"][0] == {
            "concurrency": 4,
            "mode": "closed",
            "warmup": 2,
            "grace": 5.0,
            "requests": 10,
        }
        stream = spec["stream"]
        assert stream["model_type"] == "llm"
        assert stream["slo"] == {}
        assert stream["tokenizer_path"] == "/tmp/tokenizer.json"
        assert stream["text_field"] == "text"
        assert stream["cancel_after"] == 8
        assert stream["read_delay_ms"] == 3
        assert stream["slo_attainment"] == 0.95

    def test_open_loop_shape_and_slo_map(self):
        spec = build_stream_spec(
            url="http://127.0.0.1:8000/generate_stream",
            headers={},
            payloads=[{"a": 1}],
            concurrency=8,
            rate=100.0,
            duration=2.5,
            slo={"ttft": 200.0, "tpot": 50.0},
            slo_attainment=0.9,
        )

        run = spec["runs"][0]
        assert run["mode"] == "open"
        assert run["rate"] == 100.0
        assert run["duration"] == 2.5
        assert "requests" not in run
        assert spec["stream"]["slo"] == {"ttft": 200.0, "tpot": 50.0}
        assert spec["stream"]["slo_attainment"] == 0.9
        assert "tokenizer_path" not in spec["stream"]

    def test_ws_transport_switches_target_kind(self):
        spec = build_stream_spec(
            url="ws://127.0.0.1:8000/v2/models/demo/stream",
            headers={},
            payloads=[{"prompt": "hi"}],
            concurrency=1,
            requests=3,
            transport="ws",
        )

        assert spec["target"]["kind"] == "ws"
        assert spec["target"]["url"] == "ws://127.0.0.1:8000/v2/models/demo/stream"

    def test_rejects_unknown_transport(self):
        with pytest.raises(ValueError, match="unsupported stream transport"):
            build_stream_spec(
                url="http://127.0.0.1:8000/generate_stream",
                headers={},
                payloads=[{}],
                concurrency=1,
                requests=1,
                transport="grpc",
            )

    @pytest.mark.parametrize(
        ("duration", "requests"),
        [(None, None), (1.0, 10)],
    )
    def test_requires_exactly_one_limit(self, duration, requests):
        with pytest.raises(ValueError):
            build_stream_spec(
                url="http://127.0.0.1:8000/generate_stream",
                headers={},
                payloads=[{}],
                concurrency=1,
                duration=duration,
                requests=requests,
            )


class TestBuildBidiSpec:
    SCRIPTS = [[{"open": True}, {"chunk": 1}, {"chunk": 2}]]

    def test_ws_shape(self):
        spec = build_bidi_spec(
            url="ws://127.0.0.1:8000/v2/models/demo/stream",
            headers={"authorization": "Bearer x"},
            scripts=self.SCRIPTS,
            concurrency=4,
            requests=10,
            warmup=2,
            grace=5.0,
        )

        assert spec["engine"] == "rust"
        assert spec["target"] == {
            "kind": "ws",
            "url": "ws://127.0.0.1:8000/v2/models/demo/stream",
            "headers": {"authorization": "Bearer x"},
            "connect_timeout_ms": 5000,
            "read_timeout_ms": 300000,
            "bidi": {
                "enabled": True,
                "pacing": "lock_step",
                "min_sessions": 30,
            },
        }
        assert spec["payloads"] == self.SCRIPTS
        assert spec["payload_mode"] == "round_robin"
        assert spec["randomize_fields"] is False
        assert spec["runs"] == [
            {
                "concurrency": 4,
                "mode": "closed",
                "warmup": 2,
                "grace": 5.0,
                "requests": 10,
            }
        ]
        assert "stream" not in spec
        assert "grpc" not in spec["target"]

    def test_grpc_shape_sets_method_and_identity(self):
        spec = build_bidi_spec(
            url="http://127.0.0.1:8000",
            headers={},
            scripts=self.SCRIPTS,
            concurrency=2,
            duration=3.0,
            transport="grpc",
            model_name="demo",
            version="7",
        )

        target = spec["target"]
        assert target["kind"] == "grpc"
        assert target["grpc"] == {
            "model_name": "demo",
            "version": "7",
            "method": "bidi_stream",
        }
        run = spec["runs"][0]
        assert run["mode"] == "closed"
        assert run["duration"] == 3.0
        assert "requests" not in run

    def test_h2_shape_uses_h2_bidi_kind(self):
        spec = build_bidi_spec(
            url="http://127.0.0.1:8000/v2/models/demo/bidi",
            headers={},
            scripts=self.SCRIPTS,
            concurrency=1,
            requests=3,
            transport="h2",
        )

        assert spec["target"]["kind"] == "h2_bidi"
        assert "grpc" not in spec["target"]

    def test_real_time_pacing_uses_pace_ms(self):
        spec = build_bidi_spec(
            url="ws://127.0.0.1:1/stream",
            headers={},
            scripts=self.SCRIPTS,
            concurrency=1,
            requests=1,
            pacing="real_time",
            pace=0.05,
        )

        bidi = spec["target"]["bidi"]
        assert bidi["pacing"] == "real_time"
        assert bidi["pace_ms"] == 50
        assert "speedup" not in bidi

    def test_speedup_pacing_sets_factor(self):
        spec = build_bidi_spec(
            url="ws://127.0.0.1:1/stream",
            headers={},
            scripts=self.SCRIPTS,
            concurrency=1,
            requests=1,
            pacing="speedup",
            pace=0.1,
            rt_factor=4.0,
            min_sessions=5,
        )

        bidi = spec["target"]["bidi"]
        assert bidi["pacing"] == "speedup"
        assert bidi["pace_ms"] == 100
        assert bidi["speedup"] == 4.0
        assert bidi["min_sessions"] == 5

    def test_lock_step_omits_pace_and_speedup(self):
        spec = build_bidi_spec(
            url="ws://127.0.0.1:1/stream",
            headers={},
            scripts=self.SCRIPTS,
            concurrency=1,
            requests=1,
        )

        bidi = spec["target"]["bidi"]
        assert "pace_ms" not in bidi
        assert "speedup" not in bidi

    def test_open_loop_includes_rate(self):
        spec = build_bidi_spec(
            url="ws://127.0.0.1:1/stream",
            headers={},
            scripts=self.SCRIPTS,
            concurrency=2,
            rate=10.0,
            duration=1.0,
        )

        run = spec["runs"][0]
        assert run["mode"] == "open"
        assert run["rate"] == 10.0

    @pytest.mark.parametrize(
        ("duration", "requests"),
        [(None, None), (1.0, 10)],
    )
    def test_requires_exactly_one_limit(self, duration, requests):
        with pytest.raises(ValueError):
            build_bidi_spec(
                url="ws://127.0.0.1:1/stream",
                headers={},
                scripts=self.SCRIPTS,
                concurrency=1,
                duration=duration,
                requests=requests,
            )

    def test_rejects_unknown_transport(self):
        with pytest.raises(ValueError, match="unsupported bidi transport"):
            build_bidi_spec(
                url="ws://127.0.0.1:1/stream",
                headers={},
                scripts=self.SCRIPTS,
                concurrency=1,
                requests=1,
                transport="quic",
            )


class TestFindBinary:
    def test_env_override_wins(self, tmp_path, monkeypatch):
        binary = _write_executable(tmp_path / "bench", "#!/bin/sh\nexit 0\n")
        monkeypatch.setenv("LITESERVER_BENCH_BIN", binary)

        assert find_binary() == binary


class TestRunSpecSync:
    def test_parses_fake_binary_report(self, tmp_path):
        binary = _fake_report_binary(tmp_path)
        spec = build_unary_spec(
            url="http://127.0.0.1:1/infer",
            headers={},
            payloads=[{"input": 1.0}],
            concurrency=1,
            requests=7,
        )

        report = run_spec_sync(spec, binary)

        assert report["engine"] == "rust"
        assert report["results"][0]["total_requests"] == 7

    def test_nonzero_exit_raises_with_stderr(self, tmp_path):
        binary = _failing_binary(tmp_path)
        spec = build_unary_spec(
            url="http://127.0.0.1:1/infer",
            headers={},
            payloads=[{}],
            concurrency=1,
            requests=1,
        )

        with pytest.raises(RustBenchError, match="boom from fake binary"):
            run_spec_sync(spec, binary)

    def test_run_unary_returns_mapped_result(self, tmp_path):
        binary = _fake_report_binary(tmp_path)
        spec = build_unary_spec(
            url="http://127.0.0.1:1/infer",
            headers={},
            payloads=[{}],
            concurrency=1,
            requests=7,
        )

        result = asyncio.run(run_unary(spec, binary=binary))

        assert result.engine == "rust"
        assert result.total_requests == 7
        assert result.p50 == 4.0


class TestRunStream:
    def test_maps_stream_document_and_round_trips(self, tmp_path):
        binary = _fake_stream_report_binary(tmp_path)
        spec = build_stream_spec(
            url="http://127.0.0.1:1/generate_stream",
            headers={},
            payloads=[{"prompt": "hi"}],
            concurrency=1,
            requests=5,
        )

        result = asyncio.run(run_stream(spec, binary=binary))

        assert result.engine == "rust"
        assert result.stream_metrics is not None
        sm = result.stream_metrics
        assert sm.model_type == "llm"
        assert sm.ttft_ms["mean"] == 12.5
        assert sm.tpot_ms["mean"] == 2.5
        assert sm.goodput["attainment"] == 0.8

        d = result.to_dict()
        assert d["stream"] == STREAM_DOC


class TestRunBidi:
    def test_maps_bidi_document_and_round_trips(self, tmp_path):
        binary = _fake_bidi_report_binary(tmp_path)
        spec = build_bidi_spec(
            url="ws://127.0.0.1:1/v2/models/demo/stream",
            headers={},
            scripts=[[{"open": True}, {"chunk": 1}]],
            concurrency=1,
            requests=5,
        )

        result = asyncio.run(run_bidi(spec, binary=binary))

        assert result.engine == "rust"
        assert result.bidi_metrics is not None
        assert result.bidi_metrics.sessions == 5
        assert result.bidi_metrics.failed_sessions == 1
        assert result.bidi_metrics.sessions_per_sec == 1.25

        d = result.to_dict()
        assert d["bidi"] == BIDI_DOC


class TestBidiSessionMetricsFromDict:
    def test_maps_rust_bidi_document(self):
        m = BidiSessionMetrics.from_dict(BIDI_DOC)

        assert m.transport == "ws"
        assert m.pacing_mode == "lock_step"
        assert m.sessions == 5
        assert m.failed_sessions == 1
        assert m.open_latency_ms == BIDI_DOC["open_latency_ms"]
        assert m.chunk_roundtrip_ms == BIDI_DOC["chunk_roundtrip_ms"]
        assert m.close_to_final_ms == BIDI_DOC["close_to_final_ms"]
        assert m.session_duration_ms == BIDI_DOC["session_duration_ms"]
        assert m.chunks_per_session == BIDI_DOC["chunks_per_session"]
        assert m.sessions_per_sec == 1.25

    def test_absent_optional_sections_stay_none(self):
        m = BidiSessionMetrics.from_dict({
            "transport": "grpc",
            "pacing_mode": "real_time",
            "sessions": 0,
            "failed_sessions": 3,
            "open_latency_ms": {"mean": 0.0},
            "close_to_final_ms": {"mean": 0.0},
            "session_duration_ms": {"mean": 0.0},
            "chunks_per_session": {"mean": 0.0},
        })

        assert m.chunk_roundtrip_ms is None
        assert m.sessions_per_sec is None

    def test_result_from_dict_attaches_metrics_and_preserves_document(self):
        result = BenchmarkResult.from_dict({**REPORT_RESULT, "bidi": BIDI_DOC})

        assert result.bidi_metrics is not None
        assert result.bidi_metrics.transport == "ws"
        assert result.bidi_metrics.sessions == 5
        assert result.bidi_metrics.chunk_roundtrip_ms["p99"] == 4.0
        assert result._bidi_dict == BIDI_DOC
        # to_dict emits the Rust document verbatim so it round-trips.
        assert result.to_dict()["bidi"] == BIDI_DOC


class TestStreamMetricsFromDict:
    def test_maps_rust_stream_document(self):
        sm = StreamMetrics.from_dict(STREAM_DOC)

        assert sm.model_type == "llm"
        assert sm.requests == 5
        assert sm.zero_chunk_requests == 0
        assert sm.total_chunks == 50
        assert sm.total_bytes == 5000
        assert sm.chunks_per_request == STREAM_DOC["chunks_per_request"]
        assert sm.ttft_ms == STREAM_DOC["ttft_ms"]
        assert sm.total_ms == STREAM_DOC["total_ms"]
        assert sm.itl_ms == STREAM_DOC["itl_ms"]
        assert sm.tpot_ms == STREAM_DOC["tpot_ms"]
        assert sm.tokens_per_sec == 400.0
        assert sm.tokens_per_sec_e2e == 300.0
        assert sm.tokens_per_sec_aggregate == 200.0
        assert sm.tokens_per_request == STREAM_DOC["tokens_per_request"]
        assert sm.token_count_basis == "exact"
        assert sm.rtf is None
        assert sm.goodput == STREAM_DOC["goodput"]

    def test_absent_optional_sections_stay_none(self):
        sm = StreamMetrics.from_dict({
            "mode": "generic",
            "requests": 1,
            "zero_chunk_requests": 1,
            "total_chunks": 0,
            "total_bytes": 0,
        })

        assert sm.chunks_per_request == {}
        assert sm.ttft_ms == {}
        assert sm.total_ms == {}
        assert sm.itl_ms is None
        assert sm.tpot_ms is None
        assert sm.tokens_per_sec is None
        assert sm.tokens_per_request is None
        assert sm.rtf is None
        assert sm.goodput is None


class TestFromDict:
    def test_properties_use_precomputed_aggregates(self):
        result = BenchmarkResult.from_dict(REPORT_RESULT)

        assert result.engine == "rust"
        assert result.load_mode == "open-loop"
        assert result.target_rate == 500.0
        assert result.total_requests == 1000
        assert result.successful == 995
        assert result.failed == 5
        assert result.has_latency is True
        assert result.mean_latency == 1.23
        assert result.p50 == 1.0
        assert result.p99 == 2.0
        assert result.min_latency == 0.5
        assert result.max_latency == 3.0
        assert result.co_corrected_max == 3.1
        assert result._co_corrected_percentile(0.9) == 1.6
        # No raw samples: corrected_latencies cannot be reconstructed.
        assert result.corrected_latencies == []
        # Unknown percentile fractions have no precomputed key.
        assert result._percentile(0.75) == 0.0

    def test_to_dict_reproduces_report_keys(self):
        result = BenchmarkResult.from_dict(REPORT_RESULT)

        d = result.to_dict()

        for key in REPORT_RESULT:
            assert key in d
        assert d["engine"] == "rust"
        assert d["latency_ms"] == REPORT_RESULT["latency_ms"]
        assert d["latency_co_corrected_ms"] == REPORT_RESULT["latency_co_corrected_ms"]
        assert d["error_kinds"] == {"timeout": 5}
        assert d["stream"] is None
        assert d["bidi"] is None

    def test_defaults_engine_to_rust(self):
        result = BenchmarkResult.from_dict({"total_requests": 0})
        assert result.engine == "rust"
        assert result.has_latency is False


class TestRunBenchmarkLevelRust:
    def test_uses_rust_binary_for_unary_http(self, tmp_path, monkeypatch):
        from lite_server.cli import _run_benchmark_level

        binary = _fake_report_binary(tmp_path)
        monkeypatch.setenv("LITESERVER_BENCH_BIN", binary)

        args = argparse.Namespace(
            model="demo",
            url="http://127.0.0.1:1",
            version=None,
            stream=False,
            bidi=False,
            engine="rust",
            rate=None,
            requests=7,
            warmup_requests=0,
            grace_period=1.0,
            model_type="llm",
            endpoint="events",
            transport=None,
            processes=1,
            headers={},
            header=None,
        )

        result = asyncio.run(
            _run_benchmark_level(
                args,
                1,
                url="http://127.0.0.1:1/v2/models/demo/infer",
                payload_factory=None,
                payloads=[{"input": 1.0}],
                pacing=None,
                duration=None,
                goodput_slo=None,
                token_counter=None,
            )
        )

        assert result.engine == "rust"
        assert result.total_requests == 7
        assert result.successful == 6
        assert result.failed == 1


class TestRunBenchmarkLevelRustStream:
    def test_uses_rust_binary_for_sse_stream(self, tmp_path, monkeypatch):
        from lite_server.cli import _run_benchmark_level

        binary = _fake_stream_report_binary(tmp_path)
        monkeypatch.setenv("LITESERVER_BENCH_BIN", binary)

        args = argparse.Namespace(
            model="demo",
            url="http://127.0.0.1:1",
            version=None,
            stream=True,
            bidi=False,
            engine="rust",
            rate=None,
            requests=5,
            warmup_requests=0,
            grace_period=1.0,
            model_type="llm",
            endpoint="events",
            transport="sse",
            processes=1,
            headers={},
            header=None,
            tokenizer=None,
            text_field=None,
            cancel_after=None,
            read_delay_ms=None,
            slo_attainment=None,
            stream_read_timeout=300.0,
        )

        result = asyncio.run(
            _run_benchmark_level(
                args,
                1,
                url="http://127.0.0.1:1/v2/models/demo/generate_stream",
                payload_factory=None,
                payloads=[{"prompt": "hi"}],
                pacing=None,
                duration=None,
                goodput_slo=None,
                token_counter=None,
            )
        )

        assert result.engine == "rust"
        assert result.stream_metrics is not None
        assert result.stream_metrics.ttft_ms["mean"] == 12.5


class TestRunBenchmarkLevelRustBidi:
    def test_uses_rust_binary_for_ws_bidi(self, tmp_path, monkeypatch):
        from lite_server.benchmark.bidi_session import Pacing
        from lite_server.cli import _run_benchmark_level

        binary = _fake_bidi_report_binary(tmp_path)
        monkeypatch.setenv("LITESERVER_BENCH_BIN", binary)

        args = argparse.Namespace(
            model="demo",
            url="http://127.0.0.1:1",
            version=None,
            stream=False,
            bidi=True,
            engine="rust",
            rate=None,
            requests=5,
            warmup_requests=0,
            grace_period=1.0,
            model_type="llm",
            endpoint="events",
            transport="ws",
            processes=1,
            headers={},
            header=None,
            pace=None,
            rt_factor=None,
            min_sessions=5,
            stream_read_timeout=30.0,
        )

        result = asyncio.run(
            _run_benchmark_level(
                args,
                1,
                url="ws://127.0.0.1:1/v2/models/demo/stream",
                payload_factory=None,
                payloads=[[{"open": True}, {"chunk": 1}]],
                pacing=Pacing(mode="lock_step"),
                duration=None,
                goodput_slo=None,
                token_counter=None,
            )
        )

        assert result.engine == "rust"
        assert result.bidi_metrics is not None
        assert result.bidi_metrics.sessions == 5
        assert result.bidi_metrics.transport == "ws"


class TestPackagedBinary:
    def test_resolves_binary_in_package_data(self, tmp_path, monkeypatch):
        module = tmp_path / "lite_server" / "_bench_binary.py"
        module.parent.mkdir(parents=True)
        module.write_text("", encoding="utf-8")
        name = "lite-server-bench.exe" if os.name == "nt" else "lite-server-bench"
        binary = tmp_path / "lite_server" / "bin" / name
        binary.parent.mkdir(parents=True)
        binary.write_text("", encoding="utf-8")
        os.chmod(binary, 0o755)

        monkeypatch.setattr(bench_binary, "__file__", str(module))

        assert bench_binary.packaged_binary() == str(binary)

    def test_missing_package_data_returns_none(self, tmp_path, monkeypatch):
        module = tmp_path / "lite_server" / "_bench_binary.py"
        module.parent.mkdir(parents=True)
        module.write_text("", encoding="utf-8")
        monkeypatch.setattr(bench_binary, "__file__", str(module))

        assert bench_binary.packaged_binary() is None


class TestFindBinary:
    def test_console_script_shim_on_path_is_not_selected(self, tmp_path, monkeypatch):
        # pip installs the ``lite-server-bench`` console script into the
        # environment's bin directory. It is a Python shim, not the native
        # binary; selecting it makes ``--engine auto`` fail instead of
        # falling back to Python.
        name = "lite-server-bench.exe" if os.name == "nt" else "lite-server-bench"
        shim = tmp_path / name
        shim.write_text("#!/usr/bin/env python\n", encoding="utf-8")
        os.chmod(shim, 0o755)
        monkeypatch.setenv("PATH", str(tmp_path), prepend=os.pathsep)
        monkeypatch.delenv("LITESERVER_BENCH_BIN", raising=False)
        monkeypatch.setattr(bench_binary, "packaged_binary", lambda: None)
        monkeypatch.setattr(bench_binary, "_repo_binaries", lambda: [])

        assert bench_binary.find_binary() is None


def test_benchmark_help_defaults_engine_to_auto(capsys):
    from lite_server import cli

    with pytest.raises(SystemExit) as exc_info:
        cli.main(["benchmark", "--help"])
    assert exc_info.value.code == 0
    assert "default: auto" in capsys.readouterr().out
