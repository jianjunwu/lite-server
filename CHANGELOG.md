# Changelog

All notable public changes to lite-server. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/). Pre-release tags on the 0.9.0 line
are `v0.9.0-rc0`, `v0.9.0-rc1`, and `v0.9.0-rc2`.

## [Unreleased]

### Added

- **CLI read-only probes: `lite-server status` and `lite-server models`.**
  `status` GETs `/v2/health/live` + `/v2/health/ready` and exits `0` only
  when both are true (otherwise `1`; `--json` for machine output with
  `live`/`ready`/`live_status`/`ready_status`/`live_detail`/`ready_detail`).
  `models` prints the repository index joined with each model's active
  version — including unloaded and `.lma` artifact rows — as a
  `NAME VERSION STATE ACTIVE TYPE REASON` table (`*` marks the active
  version) or as `{models: [...]}` JSON. Both default to
  `http://127.0.0.1:8000`, accept `--url`/`--timeout`/`-H`, and take the
  admin secret from `LITE_SERVER_ADMIN_KEY` (header selectable via
  `LITE_SERVER_ADMIN_KEY_HEADER`: `authorization` sends `Bearer`, a custom
  header sends the raw secret; an explicit `-H` for the selected header
  overrides the environment). Both commands are read-only. See
  [docs/cli.md](docs/cli.md).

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
