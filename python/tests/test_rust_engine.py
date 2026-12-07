"""Tests for the Rust benchmark-client bridge and its result mapping."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path

import pytest

from lite_server.benchmark.benchmark import BenchmarkResult, StreamMetrics
from lite_server.benchmark.rust_engine import (
    RustBenchError,
    build_stream_spec,
    build_unary_spec,
    find_binary,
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
