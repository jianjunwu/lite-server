# Changelog

All notable public changes to lite-server. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/). Pre-release tags on the 0.9.0 line
are `v0.9.0-rc0`, `v0.9.0-rc1`, and `v0.9.0-rc2`.

## [Unreleased]

## [0.9.3] — 2026-12-13

### Added

- Chinese mirrors for [docs/observability.md](docs/observability.md) and
  [docs/protocol.md](docs/protocol.md).
- `tools/check_workspace.py` now fails when the `miraserver` version in
  `uv.lock` drifts from `Cargo.toml` / `pyproject.toml`.
- Rust worker SDK: `BackendError::server_error` declares an author-owned 500
  (`server_error` wire type) whose detail reaches the caller, matching
  Python's `InternalServerError` (plain `internal` stays a sanitized
  unexpected-failure origin).

### Changed

- **Breaking: the Prometheus metric prefix is unified on `liteserver_`.** The
  families renamed are `lite_server_http_request_body_bytes` →
  `liteserver_http_request_body_bytes`, `lite_server_prefill_ms` →
  `liteserver_prefill_ms`, `lite_server_decode_ms` → `liteserver_decode_ms`,
  `lite_server_tokens_generated_total` → `liteserver_tokens_generated_total`,
  `lite_server_tokens_input_total` → `liteserver_tokens_input_total`,
  `lite_server_tokens_output_total` → `liteserver_tokens_output_total`,
  `lite_server_kv_cache_utilization` → `liteserver_kv_cache_utilization`, and
  `lite_server_accelerator_{utilization_percent,memory_used_bytes,memory_total_bytes,temperature_celsius}`
  → `liteserver_accelerator_*`. The six previously unprefixed
  `ensemble_{streaming_active,autoload_wait_seconds,pipeline_chain_depth,pipeline_channel_saturation_seconds,bidi_aggregate_bytes,bidi_aggregate_seconds}`
  families also gain the prefix → `liteserver_ensemble_*`. Python and Rust
  worker custom metrics likewise
  move to `liteserver_<name>` (counters: `liteserver_<name>_total`, suffix
  idempotent and never doubled). Dashboards, recording rules, and alerts must
  be updated; no alias series are emitted.
- CI runs the real Rust and pytest suites on every push to `main` and on the
  nightly schedule, not only on pull requests and release tags.
- Dependencies: `axum` is unified on 0.8, `prometheus` is on 0.14, and `pyo3`
  is on 0.30. The lockfile refresh resolves the unsound/yanked crates and the
  protobuf, prometheus, and pyo3 advisories, so `cargo audit` no longer
  ignores any advisory.
- Example runner readiness probes use `127.0.0.1` and a proxy-free opener so
  macOS system proxies cannot hijack loopback requests.

### Fixed

- A bidi stream cancel that arrives before the session registers now aborts
  the session instead of leaking it until the client disconnects.
- Hot reload integration tests are no longer ignored. Each probe is bounded by
  the remaining deadline, so a stalled inference cannot mask a reload failure,
  and the bytecode-invalidation regression assertion now runs in normal CI.

## [0.9.2] — 2026-12-11

Triton/KServe parity, sequence lifecycle enforcement, read-only CLI probes,
and scheduling correctness fixes.

### Added

- **Triton model statistics.** `GET /v2/models/{name}/stats` and
  `GET /v2/models/{name}/versions/{v}/stats` return real request outcome,
  queue-wait, worker-attempt, batch-execution, and last-inference measurements;
  gRPC `GetModelStats` reads the same facts. Unobserved Triton fields remain
  explicit zero-value placeholders. See [docs/observability.md](docs/observability.md).
- **KServe scheduling parameters and sequence lifecycle.** Unary `/v2`
  inference and `/generate` honor `parameters.timeout`, `priority`, and
  `sequence_id`. Strict boolean `sequence_start` / `sequence_end` markers now
  drive core-enforced open/closed state with conflict rejection, rollback on
  failure, bounded TTL retention, and per-item metadata in dynamic batches.
  Python and Rust workers expose `sequence_id`, `sequence_start`, and
  `sequence_end` through request contexts. This is not Triton's ordered
  sequence batching or a same-worker guarantee; see
  [docs/protocol.md](docs/protocol.md).
- **Runtime Rust log-level control.** Admin-only `GET/POST /v2/logging`
  supports Triton's level fields with partial updates, immediate effect, and
  audit records. Changes are runtime-only and do not affect Python workers.
- **Repository readiness filtering.** `POST /v2/repository/index` accepts
  `{"ready": true}` and joins on-disk versions and `.lma` artifacts with their
  registry state. Unversioned `GET /v2/models/{name}/config` now resolves the
  active version.
- **CLI read-only probes: `lite-server status` and `lite-server models`.**
  `status` checks liveness and readiness, with text or JSON output and an
  automation-friendly exit code. `models` prints the repository index joined
  with each model's active version as a table or JSON. Both support custom
  URLs, timeouts, headers, and admin-key environment variables. Both commands
  are read-only. See [docs/cli.md](docs/cli.md).

### Changed

- `--max-retries` is documented as the total dispatch-attempt budget across
  workers: `0` and `1` both mean the first attempt only.

### Fixed

- Queue deadlines now cover scheduling waits and return timeout failures to
  HTTP/gRPC clients instead of leaving requests unanswered.
- Conflicting sequence affinities dispatch separately, unlimited stream
  permits no longer starve workers, and recovery retries preserve routing.
- Versioned model metadata reads the requested version's tensor declaration
  rather than the active version's.
- Rust route warmup honors each route's declared methods and its configured
  timeout, including after worker respawn.
- Hot reload invalidates bytecode for changed Python sources before worker
  restart, so same-second, same-length edits cannot execute stale code.
- Rust and Python benchmark aggregation preserves sub-millisecond measurement
  windows instead of rounding them away.

## [0.9.1] — 2026-12-09

Rust worker authoring parity for stage-level early return, plus the terminal
hook context/merge-order fix. No worker protobuf, HTTP, or gRPC wire change.

### Breaking changes

- **Rust worker authoring API (M26).** `Backend::decode_request` and
  `Backend::predict` now return `Result<StageOutcome<T>, BackendError>`;
  `StageOutcome::Early(WorkerResponse)` short-circuits the pipeline like
  Python's `Response` return, and `StageOutcome::Value` continues it.
  `Callback::after_encode_response` now receives `&mut RequestContext` and
  runs before `ctx.response_headers` are merged. Ordinary stages migrate with
  `Ok(value.into())`; see [docs/migration.md](docs/migration.md) M26.

### Added

- Stage-level early return in the Rust worker across unary, streaming, bidi,
  decoupled, and batch shapes, with Python/Rust C4 parity coverage
  (`early_return`).

### Fixed

- Response headers from `ctx.response_headers` merge after the terminal
  `after_encode_response` chain with explicit response headers winning, the
  Python `Pipeline.finalize` order; terminal-hook context headers now also
  reach unary error responses.

## [0.9.0] — 2026-12-08

First stable release on the 0.9.0 line. It includes every fix landed after
`v0.9.0-rc2`.

### Breaking changes

The complete old → new reference is in
[docs/migration.md](docs/migration.md) (entries M11–M25).

- **Ensemble schema and streaming (M11).** Ensemble configs deny unknown
  fields, so configs using 0.9.0 fields fail to load on 0.8.x servers;
  `$inputs` is a reserved request key on legacy configs; streaming and bidi DAG
  semantics change (see the migration entry before rolling back).
- **OpenAI surface (M12).** `lite_server.helpers.openai` is deprecated in
  favor of the typed `ChatAPI` / `CompletionAPI` / `EmbeddingAPI` mixins. The
  helper still works, emits `DeprecationWarning` on import, and receives no new
  fields.
- **Admission, deadlines, and worker protocol (M13).** `server.max_inflight`
  now defaults to `4096` (was `0` = unlimited); an already-expired request
  deadline fails with `504` / `DEADLINE_EXCEEDED` before model dispatch; the
  legacy v1 worker handshake is accepted with a deprecation warning and is
  removed in 0.10.
- **Rust public API (M14–M22).** Typed boundary IDs with private fields and
  checked constructors, private `CanonicalError` fields, non-exhaustive public
  enums, sealed engine ports, `ServerConfigBuilder` and checked builders,
  structured `VersionNotFound` / `VersionAlreadyLoaded` errors, a concrete
  `AppError` return from `run_server`, a single `RetryClass` vocabulary,
  accessor renames/re-exports, and enforced rustdoc `# Errors` / `# Panics`
  contracts. There is no HTTP/gRPC wire change.
- **Rust worker authoring API (M23–M25).** The Rust surface mirrors Python
  (`stream_predict`, `bidi_stream`/`BidiStreamHandler`, `ResponseSender`,
  `CBSequence`, `RouteDef`, typed `settings`/`RequestMode`, per-sequence
  continuous-batching context, Python-shaped modules) and changes the Rust
  404/503/501 wire error types. There is no protobuf/HTTP/gRPC schema change.

### Added

- First-class typed OpenAI serving: server-owned validation, SSE framing,
  `[DONE]`, usage accounting, finish reasons, error envelopes, and capability
  advertisement. Minimal model: [examples/28_openai_typed](examples/28_openai_typed/).
- Ensemble streaming DAGs (tail, pipeline, bidi aggregation) plus nesting,
  output selection, params, version elasticity, step timeouts, fault tolerance,
  multi-sink outputs, named DAGs, when-conditions, the Python DAG declaration
  surface, and MIMO named inputs/outputs. See
  [docs/migration.md](docs/migration.md) M11.
- A transport-independent Rust worker SDK and runtime
  (`lite-server-worker`, `lite-server-worker-protocol`, `Backend`,
  `ChatBackend`), with a capability parity matrix and a shared Python/Rust
  error vocabulary ([docs/worker-parity.md](docs/worker-parity.md)).
- Workspace split into boundary protocol, codec, transport, worker, and engine
  crates (`client-protocol`, `codec-native`/`codec-kserve`/`codec-openai`,
  `transport-http`/`transport-grpc`, `worker-protocol`/`worker-sdk`/
  `worker-backend`/`worker-runtime`), with a layered request context and sealed
  outbound ports ([docs/architecture.md](docs/architecture.md)).
- A Rust benchmark client (`lite-server-bench`) covering unary HTTP/gRPC, SSE,
  WebSocket, h2 LPM bidi, and gRPC bidi. Release wheels ship the platform
  binary and a console script; `--engine auto|rust|python` selects it. See
  [docs/cli.md](docs/cli.md) and [docs/benchmark.md](docs/benchmark.md).
- Examples 28–29: typed OpenAI chat and a native Rust backend. The README
  example index now also lists the previously unlisted 25–27 (KServe
  V2/Triton Binary, OpenAI compact, vLLM) ([examples/](examples/)).

### Changed

- Streaming idle reclaim applies to every streaming mode
  (`decoupled_idle_timeout_secs`, default `300`, `0` restores the old
  unbounded behavior), and a deadline expiring mid-stream now terminates with
  an Error frame instead of a silent close.
- Ensemble streaming steps bypass the inference queue and are bounded globally
  by `server.max_concurrent_streaming_dags` (default `128`).
- The benchmark CLI defaults to the Rust engine when the packaged binary is
  available and the selected mode is supported, falling back to Python
  otherwise.
- Documentation now states the real worker crash policy: a crash marks the slot
  dead and routes around it without an automatic respawn; setting
  `health_check_kill_threshold > 0` is the opt-in kill-and-respawn self-healing
  path. See [architecture](docs/architecture.md) and the
  [Rust worker guide](docs/rust-worker.md).
- Workspace license metadata is unified on MIT; `tools/check_workspace.py` now
  verifies the Cargo workspace and `pyproject.toml` licenses agree.
- The release workflow gates GitHub Release and PyPI publishing on the
  same-workflow Rust, flaky, Python, and protobuf generation checks in addition
  to wheel builds.

### Fixed

- Worker runtime stream lifecycle: stream-task panics are contained at the
  task boundary instead of unwinding the runtime, stream termination has a
  single owner, and a finished stream releases its slot cleanly.
- Bidi command buffering no longer drops frames silently: the session
  channel tolerates the full reorder buffer, overflow becomes one explicit
  terminal error, close observes a poisoned buffer, and concurrent flushes
  keep socket receive order.
- A clean bidi close completes even when the model retains a `BidiSender`
  clone, and preserves output queued by `on_close`.
- Python worker request handling: failed requests now clean up their state,
  and custom-route handling is offloaded so it cannot stall the inference loop.
- Custom route streams honor client cancellation in both worker runtimes;
  custom asynchronous stream sources (including SDK `close()` coroutines) are
  closed deterministically, and `Response.background` now runs after the
  response is actually sent.
- Continuous batching stops cleanly with active sequences: the step thread is
  joined before teardown, the event loop is closed by its owning thread, and
  the ZeroMQ socket has a single-threaded I/O owner.
- A single-worker rolling recycle waits for its replacement (or fails fast with
  a retryable 503) instead of sending into a draining peer, and graceful drain
  accounting can no longer miss a submission that already selected the queue.
- Unknown explicit versions and canary-pin misses are gated behind the
  unknown-model authentication response on every inference transport, and
  unstructured worker exception text is sanitized on streaming responses the
  same way as on unary responses.
- Cleartext HTTP and Unix-socket shutdown now closes idle keep-alive and h2c
  connections immediately while still draining in-flight exchanges, and the
  metrics endpoint stays available through the drain and worker teardown so
  final shutdown counters can be scraped.
- WebUI downloads truncate on restart, validate the selected partial file
  before resuming, and recover from an unsatisfiable range; `/events` always
  uses the streaming proxy client; registration hashing no longer holds the
  auth database lock; the instances file is created owner-only; and HEAD /
  OPTIONS no longer require write access.
- Continuous-batching and hot-reload lifecycle hardening, plus tighter wire
  ownership on the engine hot path.
- Dependency advisories: `serde_json` and `webpki-roots` bumped past the
  published advisories.
- Benchmark campaign profiles validate Rust engine combinations before a run;
  wheel CI no longer mistakes the console-script shim for the Rust binary.
- Wheel CI stages and smoke-checks the packaged `lite-server-bench` binary on
  every target it can execute.
- Testkit codec contract skips case-table fixtures that are inputs rather than
  protocol cases.

### Upgrade

1. Read [docs/migration.md](docs/migration.md) entries M11–M25 before
   upgrading; each entry lists the old → new shape and workarounds.
2. Review `server.max_inflight` (set `0` to restore unlimited) and any ensemble
   configs that use 0.9.0 fields before rolling back to 0.8.x.
3. Rebuild or repin custom workers against a 0.9.0 SDK
   (`lite-server-worker` for Rust, `miraserver` for Python) so the handshake
   declares `protocol_version: 2`.
4. Migrate OpenAI models from `lite_server.helpers.openai` to the typed mixins
   when practical; the helper keeps working for this release. See
   [docs/model-authoring.md](docs/model-authoring.md) and
   [docs/rust-worker.md](docs/rust-worker.md).
