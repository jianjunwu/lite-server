# Agent Note: Rust benchmark measurement client

Status: proposed

## Problem

The Python benchmark client is itself a load-generation bottleneck. A single
asyncio event loop is capped by the GIL, and measured httpx client overhead is
roughly 187 microseconds per request even without network I/O (about 5.3k
requests per second on one core before the server is saturated). The current
workaround is `--processes`, which spawns one Python process per core and then
pickles every raw latency sample, send timestamp, and stream record back to the
parent for merging. At high request counts that merge dominates memory and CPU,
and Python event-loop scheduling adds noise to TTFT and inter-token timing.

The repository already contains two partial Rust measurement examples:
`benchmarks/perf_smoke.rs` (reqwest unary, tonic unary, SSE) and
`benchmarks/stream_chunk_overhead.rs` (gRPC bidi ping-pong, SSE, WebSocket).
They prove the transport stack works but are hard-coded manual tools with no
shared spec, no coordinated-omission correction, and no stream metrics.

## Proposal

Add an internal `crates/bench-client` crate with a `lite-server-bench` binary.
Python keeps the CLI, profile orchestration, ranking, and reporting; the binary
accepts a `BenchSpec` JSON document and returns a `BenchResult` JSON document
matching the existing `BenchmarkResult.to_dict()` schema.

The implementation composes existing crates rather than writing transports or
statistics from scratch:

- `tokio` multi-thread runtime and timers instead of Python processes.
- `reqwest` with the same rustls feature set already used by `engine`.
- `eventsource-stream` for SSE framing over `reqwest`'s byte stream, with
  reconnection disabled so a benchmark failure is recorded rather than retried.
- `tokio-tungstenite` for WebSocket unary and bidi.
- `tonic`/`prost` with client stubs generated from `src/proto/liteserver.proto`
  for gRPC unary and bidi.
- `h2` for the raw HTTP/2 LPM bidi endpoint.
- `hdrhistogram` (`SyncHistogram`/`Recorder`) for per-thread latency aggregation.
- `tokenizers` for exact client-side token counts.
- `serde`/`serde_json`, `clap`, `thiserror`, `tracing`, and `governor` (open-loop
  pacing) for the surrounding plumbing.

The `benchmarks/` examples are refactored into library modules so their
transport code is reused instead of duplicated.

The crate is a workspace member but not a default member, so the normal build
and test graph stays unchanged. CI gets a dedicated clippy/test invocation.
Python gains `--engine auto|python|rust`; `auto` uses the binary when present
and supported, otherwise falls back to the Python engine. The Python engine
remains the fallback and the parity oracle.

Custom code is limited to measurement semantics: the spec/result contract,
window and coordinated-omission correction, open-loop pacing and schedule-miss
accounting, stream metrics (TTFT, ITL, TPOT, tokens/s, RTF, goodput), bidi
session orchestration, and error classification.

## Alternatives considered

- **External load generators (oha, llm-perf, k6, Gatling).** Rejected as the
  primary engine: they do not cover lite-server's native SSE chunk metadata,
  WebSocket/gRPC bidi per-chunk timings, or the raw HTTP/2 LPM endpoint. k6 also
  brings AGPL-3.0 distribution obligations. They remain useful as cross-checks.
- **Transport code written from scratch.** Rejected: reqwest, tonic,
  tokio-tungstenite, eventsource-stream, and hdrhistogram already provide the
  HTTP, gRPC, WebSocket, SSE, and percentile layers.
- **Keep the Python multi-process engine.** Rejected as the primary path: the
  per-core ceiling remains, and the cross-process sample merge scales with
  request count.
- **A standalone workspace under `benchmarks/`.** Rejected: the crate needs the
  workspace lints, dependency audit, and CI gates.

## Acceptance criteria

- Unary and SSE results match the Python engine on the same target: request
  counts exact, throughput within 2 percent, p50/p99 within 5 percent, stream
  metrics within 1 percent.
- One Rust process sustains at least 50k unary requests per second against a
  loopback echo target without the client-saturation warning.
- `--engine auto` falls back cleanly when the binary or a transport is missing.
- `cargo fmt`, `cargo clippy -p bench-client --all-targets -D warnings`,
  `cargo test -p bench-client`, `check_workspace`, and `check_architecture`
  pass.

## Risks

- Metric definitions can drift between engines. Each result records the engine
  and the report documents the TTFT boundary and ITL/TPOT formula.
- `hdrhistogram` percentiles are bucketed; coordinated-omission correction still
  uses raw send timestamps, and parity tests compare against the Python
  engine's linear interpolation.
- Adding reqwest, tonic, h2, and tokio-tungstenite must not introduce a second
  rustls version or the aws-lc-rs provider.
- The binary must be discoverable without becoming a hard dependency of the
  benchmark extra; a missing binary falls back to Python.
- Two measurement implementations must stay in sync; parity tests are required
  in CI for the supported transports.
