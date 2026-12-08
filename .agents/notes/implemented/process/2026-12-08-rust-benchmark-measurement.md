# Agent Note: Rust benchmark measurement client

Status: implemented

## Problem

The Python benchmark client is itself a load-generation bottleneck. A single
asyncio event loop is capped by the GIL, and measured httpx client overhead is
roughly 187 microseconds per request even without network I/O (about 5.3k
requests per second on one core before the server is saturated). The previous
workaround was `--processes`, which spawns one Python process per core and then
pickles every raw latency sample, send timestamp, and stream record back to the
parent for merging. At high request counts that merge dominates memory and CPU,
and event-loop scheduling adds noise to TTFT and inter-token timing.

The repository already had two partial Rust examples,
`benchmarks/perf_smoke.rs` and `benchmarks/stream_chunk_overhead.rs`, with
hand-built reqwest/tonic/tungstenite measurement loops. They proved the
transport stack worked but had no shared spec, no coordinated-omission
correction, no stream metrics, and no bidi session model.

## Decision

Ship an internal `crates/bench-client` workspace member with a
`lite-server-bench` binary. The crate is not in `default-members`, so the
normal build and test graph is unchanged; CI gets dedicated clippy/test steps.
It accepts a `BenchSpec` JSON document and returns a `BenchReport` whose
`results` match `BenchmarkResult.to_dict()` plus an additive `engine` field.

The implementation composes existing crates instead of hand-writing
transports or statistics:

- `tokio` multi-thread runtime for load generation (one process, all cores).
- `reqwest` with the same rustls feature set already used by `engine`.
- `eventsource-stream` for SSE framing over reqwest's byte stream, with
  reconnection disabled so failures are measured rather than retried.
- `tokio-tungstenite` for WebSocket streams and bidi sessions.
- `tonic`/`prost` with client stubs generated from
  `src/proto/liteserver.proto` for gRPC unary and `BidiStream`.
- `h2` plus a small LPM frame codec for the raw HTTP/2 bidi endpoint.
- `tokenizers` for exact client-side token counts from a local tokenizer file.
- `serde`/`serde_json`, `clap`, `thiserror`, `tracing`, `sysinfo`, and `uuid`
  for the surrounding plumbing.

Custom code is limited to measurement semantics: the spec/result contract,
window and coordinated-omission correction, open-loop pacing and schedule-miss
accounting, stream metrics (TTFT, ITL, TPOT, tokens/s, RTF, goodput), bidi
session orchestration and metrics, and error classification.

Python keeps the CLI, profile orchestration, ranking, and reporting. A
`rust_engine.py` adapter builds specs, invokes the binary, and maps results
through `BenchmarkResult.from_dict` / `StreamMetrics.from_dict` /
`BidiSessionMetrics.from_dict`. `--engine python|rust|auto` is opt-in and
defaults to `python`; `auto` uses the binary when present and falls back to
Python for unsupported modes. The Python engine remains the fallback and the
parity oracle.

Rust coverage: unary HTTP, unary gRPC, SSE streams, WebSocket streams, and
bidi sessions over WebSocket, gRPC, and h2 (LPM framing). Unsupported in Rust:
`--payload-random`, `--processes > 1`, remote tokenizer ids (local file only),
and h2/grpc *streaming* (StreamInfer).

## Alternatives considered

- **External load generators (oha, llm-perf, k6, Gatling).** Rejected as the
  primary engine: none covers lite-server's native SSE chunk metadata,
  WebSocket/gRPC bidi per-chunk timings, and the raw HTTP/2 LPM endpoint in one
  place. k6 also brings AGPL-3.0 distribution obligations. They remain useful
  as cross-checks.
- **Transport code written from scratch.** Rejected: reqwest, tonic,
  tokio-tungstenite, eventsource-stream, h2, and the tokenizer crate already
  provide the protocol layers; only the measurement semantics are ours.
- **Keep the Python multi-process engine as primary.** Rejected: the per-core
  ceiling remains, and the cross-process sample merge scales with request
  count.
- **A standalone workspace under `benchmarks/`.** Rejected: the crate needs
  the workspace lints, dependency audit, architecture graph, and CI gates.

## Consequences

Observed against the repository's zero-compute echo models (same server, same
request counts; absolute numbers are machine-specific and not CI gates):

- Unary HTTP, 1000 requests at concurrency 8: Python 427 req/s with p50
  17.8 ms; Rust 3436 req/s with p50 2.3 ms. Both reported 1000/1000 successes.
- SSE, 200 streams x 20 chunks at concurrency 4: both reported 200 successes
  and 4000 chunks; Python 199 req/s with TTFT p50 8.8 ms; Rust 285 req/s with
  TTFT p50 1.9 ms.
- WS streaming, 100 streams x 20 chunks: both reported 2000 chunks; Rust
  TTFT p50 2.1 ms vs Python 3.4 ms.
- Bidi lock-step, 20 sessions x 2 chunks over ws/grpc/h2: both engines
  reported 20 successful sessions and 4 consumer chunks per session, with the
  same metric sections; Rust sustained roughly 1.2-1.9x the sessions per
  second. Real-time pacing produced comparable session durations.

The Rust engine uses exact linear percentiles and the same window and
coordinated-omission correction as Python. Known parity edges: serde_json
orders object keys alphabetically, rounding is half-away-from-zero rather than
half-to-even, and an `"error": null` control frame renders as `"null"` rather
than Python's `"None"`. These do not affect normal runs.

The platform-matched binary ships inside the release wheel as package data.
`tools/stage_bench_binary.sh` builds it in the wheel job (inside the manylinux
container on Linux) and copies it to `python/lite_server/bin/`; maturin
includes that path, and the wheel also installs a `lite-server-bench` console
shim. Resolution order is `LITESERVER_BENCH_BIN`, the packaged binary, `PATH`,
then the repository's `target/release`/`target/debug` outputs. `--engine auto`
is the CLI default and falls back to Python when the binary or mode is
unavailable; remote tokenizer names and multi-process runs stay on Python, and
`--engine rust` reports those combinations as errors instead of silently
downgrading. Two measurement implementations must stay in sync, so both
engines remain covered by parity smokes and the Python suite.
