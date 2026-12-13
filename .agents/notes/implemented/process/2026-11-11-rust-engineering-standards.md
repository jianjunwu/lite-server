# Agent Note: Rust engineering standards for runtime robustness

Status: implemented

## Problem

The 0.9.0 proposals fix module seams and crate boundaries, but several
cross-cutting runtime disciplines still have no owner. They are exactly the
areas where Rust compiles cleanly and still fails under production load:

- **Cancellation.** `select!` and `timeout` wrap stream, gRPC, ensemble, queue,
  and worker work. Dropping a future is cancellation, but `read_exact`,
  `write_all`, `Mutex::lock`, `Semaphore::acquire`, and `Notify::notified` are
  not cancel-safe. A cancelled request can leak an in-flight slot, desync a
  stream, or leave a worker process alive.
- **Overload.** Bounded queues, timeouts, load shedding, retry budgets, and
  priority classes are applied unevenly. Unbounded channels and blind retries
  turn overload into an outage.
- **Panic policy.** Production `unwrap`/`expect` is not gated, and a panic can
  cross a worker or PyO3 boundary.
- **Typed boundaries.** IDs, model/version identity, and worker status are
  still strings or boolean combinations in places; public enums are not
  `#[non_exhaustive]`.
- **Errors.** H10 consolidates error boundaries, but `thiserror` versus
  `anyhow` ownership and rustdoc failure documentation are not enforced.
- **Testing.** `proptest` and `criterion` already exist, but snapshot
  (`insta`), fuzz (`cargo-fuzz`), mutation (`cargo-mutants`), nextest, and
  compile-fail (`trybuild`) coverage are missing.
- **Observability.** `tracing` exists, but span fields, W3C propagation,
  exporter fail-open behavior, and metric cardinality are not contracts.
- **Workspace/semver.** `[workspace.dependencies]`, resolver pinning,
  `cargo-semver-checks`, feature-matrix testing, and MSRV are not wired.

The codebase already has strong foundations: this Agent Notes system, the
architecture gate, the worker parity suite, `proptest` for security parsers,
`criterion` benchmarks, `cargo audit`, a single rustls/ring stack, and a
feature-gated telemetry path. This note adds the missing runtime disciplines;
it does not replace those.

See the [layered context and
seams](../architecture/2026-11-10-layered-request-context-and-seams.md), the
[worker backend contract](../architecture/2026-11-10-pluggable-worker-backend-contract.md),
the [phased workspace extraction](2026-11-11-phased-workspace-extraction.md),
and the [implementation order](2026-11-10-0-9-0-implementation-order.md).

## Decision

### Principles

1. **Robustness before abstraction.** Fix cancellation, overload, and panic
   behavior before adding new type or crate structure.
2. **Bounded everything.** Every queue, channel, buffer, and in-flight counter
   has a documented capacity and a shed policy.
3. **Parse, don't validate.** Convert wire/config input into precise domain
   types at the boundary; the interior never re-checks.
4. **One owner per invariant.** A value, task, or process has one supervisor
   that observes failure and cleans up.
5. **Observability fails open.** Exporter failure degrades to local logs; it
   never fails a request.
6. **Measure before optimizing.** Benchmark and profile before any zero-copy or
   concurrency change.

### E track slices

| ID | Slice | Priority | Behavior | Size |
|---|---|---|---|---|
| E1 | Cancellation safety and structured task ownership | P0 | preserve | L |
| E2 | Overload protection: timeouts, bounds, load shedding, priority | P0 | preserve/additive | L |
| E3 | Panic policy, lint baseline, and `#[must_use]` audit | P0 | internal | M |
| E4 | Typed boundaries and API evolution | P1 | preserve | L |
| E5 | Error and rustdoc contracts | P1 | preserve | M |
| E6 | Test tiers and CI runner | P1 | internal | L |
| E7 | Observability contract | P1 | preserve/additive | M |
| E8 | Workspace, semver, and feature-matrix gates | P2 | internal | S/M |
| E9 | Zero-copy and performance profiling | P2 | internal | M |

E1-E3 are release-blocking for 0.9.0. E4-E7 complete in 0.9.x. E8 folds into
H13a; E9 stays in 0.10 unless a benchmark shows a regression.

**Update (2026-12-03):** the 0.9.0 gate was re-scoped to E1-E5. E4/E5 are now
release-blocking; their concrete designs live in [the typed-boundary
note](../../implemented/architecture/2026-12-03-typed-boundary-ids-and-sealed-ports.md)
and [the error-contract
note](../../implemented/process/2026-12-03-error-and-rustdoc-contracts.md). E6/E7
remain 0.9.x, E8 stays folded into H13a, and E9/H14 move to 0.10.

### E1 — cancellation safety and structured task ownership

- Audit every `select!` and `timeout` in `src/http/handlers/stream.rs`,
  `src/grpc/rpc/*`, `src/ensemble/exec.rs`, `src/inference_queue.rs`, and
  `src/worker/lifecycle.rs`.
- Use `tokio_util::sync::CancellationToken` per request/stream, with child
  tokens passed through queue, ensemble, and worker dispatch. Long-lived
  service tasks are owned by `TaskTracker`; dynamic fan-out uses `JoinSet`.
- No bare `tokio::spawn` without an owner that observes `JoinHandle` failure.
- Worker child processes use `kill_on_drop(true)`; in-flight and stream-slot
  counters use drop guards so cancellation cannot leak them.
- Never hold a `MutexGuard`, `DashMap` ref, or connection-pool guard across
  `.await`.
- Public async APIs document `# Cancel Safety`; tests drop futures mid-await
  with `tokio::time::pause()` and assert that slots, counters, and processes
  are cleaned up.

### E2 — overload protection

- Define an end-to-end deadline budget at the transport boundary and propagate
  it through T3 `ExecutionContext`; inner timeouts must be shorter than the
  client/load-balancer timeout.
- Cover every external boundary with a timeout: worker handshake, ZMQ
  send/recv, lifecycle hooks, model load/unload, ensemble steps, and stream
  idle.
- Keep every queue and channel bounded. Use `try_send`/load shedding rather
  than unbounded buffering.
- Use `tower` layers for global concurrency, body limits, rate limits, and
  `load_shed`; reject overload with `503`/`429` and `Retry-After` before
  parsing request bodies.
- Priority classes: health/readiness, admin, unary inference, long streams.
  Shed lower classes first and reserve headroom for health.
- Retry only transient, idempotent operations; cap attempts, use exponential
  backoff with jitter, and carry an explicit `retryable` flag on canonical
  errors rather than parsing messages.
- Add saturation tests with paused time and fake workers: queue full, worker
  gone, slow hook, stream consumer stalled.

### E3 — panic policy and lint baseline

- Production paths deny `clippy::unwrap_used` and `clippy::expect_used`;
  tests, examples, benches, and const initialization may opt out with a
  reason. Use `expect("invariant: ...")`, never `expect("failed")`.
- Keep `#![deny(unsafe_code)]` on crates that do not need FFI; document
  exception crates.
- Contain panics only at transport, worker, and PyO3 boundaries with
  `catch_unwind`; do not use it as normal error handling. `Drop` must not
  panic.
- Decide and document `panic = "unwind"` for the server binary; FFI and PyO3
  boundaries must not unwind into foreign code.
- Audit `#[must_use]` on builders, capability queries, `Result` returns, and
  validation helpers.

### E4 — typed boundaries and API evolution

- Add newtypes with private fields and checked constructors for `RequestId`,
  `ModelId`, `VersionId`, `WorkerId`, `StreamId`, `RouteId`, and `SequenceId`.
  Do not add `From<String>`, `DerefMut`, or public tuple fields that bypass
  validation.
- Use enums for mutually exclusive status/state instead of booleans or
  sentinel strings; use `NonZero*` and non-empty collections where the
  invariant is structural.
- Mark public enums and structs `#[non_exhaustive]` where future variants or
  fields are expected (`ApiProtocol`, `ErrorKind`, `WorkerStatus`,
  `CanonicalError`).
- Seal internal ports; keep `Backend`/`ChatBackend` open for model authors but
  add methods only with defaults or capability gating.
- Use builders for `WorkerLaunchSpec`, `ServerConfig`, and request-shaped
  inputs; add compile-fail tests with `trybuild` for illegal transitions.
- Keep typestate for construction and configuration only. Do not apply it to
  the request lifecycle; the architecture note already rejects that.

### E5 — error and rustdoc contracts

- Library boundaries return concrete `thiserror` errors; `anyhow` stays in
  `main` and CLI entry points and never crosses a port.
- Errors carry structured fields (path, ID, line, code) and `#[source]`;
  avoid `String`-only errors.
- One `CanonicalError` mapping (H10) remains the only wire authority. Add a
  `retryable` classification where retry decisions are made.
- Every public fallible item documents `# Errors`; panicking items document
  `# Panics`; unsafe items document `# Safety`.
- Follow Rust API Guidelines: `as_`/`to_`/`into_`, no `get_` prefix, crate-root
  re-exports for common types, and examples that use `?`.
- CI runs `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps`.

### E6 — test tiers and CI runner

| Need | Tool |
|---|---|
| Exact behavior | `#[test]`/`#[tokio::test]` |
| Invariants over many inputs | `proptest` |
| Wire/error snapshot stability | `insta` with `INSTA_UPDATE=no` in CI |
| Untrusted input | `cargo-fuzz` targets for codecs, multipart, gzip, protobuf frames |
| Test effectiveness | `cargo-mutants --in-diff` on PRs, full run nightly |
| Faster CI | default `cargo test` libtest parallelism; doctests included |
| Illegal states fail to compile | `trybuild` |

- Use the testkit fakes for application tests; no real ZMQ or spawned process
  unless the test is explicitly e2e.
- Make time, IDs, and randomness injectable where assertions need determinism;
  do not use `sleep` as synchronization.
- Keep `#[serial]` only for process-global state and shared ports.
- Treat coverage and mutation score as signals, not gates.

### E7 — observability contract

- Give every request one span with fields: `request_id`, protocol, model,
  version, route, `stream_id`, `worker_id`, attempt. Use `#[instrument]` and
  structured fields, not formatted log strings.
- Extract and inject W3C `traceparent` at HTTP/gRPC/worker boundaries; preserve
  parent context across ensemble and worker calls.
- Export through an OpenTelemetry Collector. Exporter failure logs a warning
  and falls back to console; it never fails a request.
- Sample at the entry point; do not create a span per stream chunk.
- Metric names and labels are a contract: snapshot-test them, keep cardinality
  low, and never label with `request_id`, `user_id`, or raw paths.
- Track RED/USE signals: rate, errors, duration, in-flight, queue depth,
  worker health, stream TTFB/TBT.

### E8 — workspace, semver, and feature-matrix gates

- Add `[workspace.dependencies]`, `[workspace.package]`, `[workspace.lints]`,
  and an explicit resolver.
- Internal crates set `publish = false`; public crates run
  `cargo-semver-checks` against the released baseline.
- Test `default`, `--no-default-features`, and `--all-features`, plus
  `python`/`telemetry` combinations, with `cargo hack --each-feature`.
- Declare `rust-version`, build with `--locked`, and keep release and CI
  invocations identical.

### E9 — zero-copy and performance profiling

- Use `bytes::Bytes`/`BytesMut` for bodies and tensor payloads; keep the
  `&RawValue`/zero-copy extraction path; avoid `serde_json::Value` round-trips
  on the hot path.
- Keep `ArcSwap` for hot-reload configuration; do not add locks to hot paths
  without measurement.
- Benchmark with criterion/divan and `black_box`; keep the perf-smoke gate.
- Profile before changing allocation strategy; do not add SIMD, arenas, or
  buffer pools speculatively.

### Phase placement

- **Phase 6 tail (zero-conflict prep).** Add the lint baseline, CI tools
  (insta/fuzz/mutants), and snapshot harness. No hot-file edits.
- **Phase 7 (0.9.0 gate).** E1-E5.
- **0.9.x.** Complete E6/E7.
- **0.10.** E8 (if not already covered by H13a), E9, H14, and adaptive
  concurrency only after fixed limits and measurements.

### Non-goals

- Typestate on the request/stream lifecycle.
- A DI container or generic `AppState<Registry, Queue, ...>`.
- Micro-crates per module.
- `anyhow` in library public APIs.
- A global metrics registry accessed from every crate; use `MetricsSink`.
- Unbounded channels or queues.
- Blind retries of non-idempotent operations.
- Adaptive concurrency before fixed limits and load-shedding are measured.
- Coverage or mutation-score targets as release gates.

## Alternatives considered

**Adopt every practice as a 0.9.0 gate.** Rejected: the release would absorb a
full engineering-quality program. Only E1-E3 are release-blocking; E4-E9 are
staged.

**Defer all of it to 0.10.** Rejected: cancellation leaks, unbounded queues,
and panic paths are production risks that the 0.9.0 hardening phase should
close.

**Rewrite request handling with typestate and dependency injection.**
Rejected: the layered-context note already rejects deep typestate for
long-lived async entities and generic `AppState` injection; concrete types plus
narrow ports are cheaper and test better.

**One E mega-slice.** Rejected: it would mix mechanical lints, runtime
semantics, tests, and observability in one review unit. The E slices above keep
one concern per PR.

**Run mutation testing on every commit.** Rejected: slow and flaky as a gate.
Use `--in-diff` on PRs and a nightly full run; treat survivors as a worklist.

**Use `anyhow` everywhere for simpler code.** Rejected: library callers must
match failure modes and map errors; `anyhow` is a binary/CLI convenience, not a
port contract.

**Use one global metrics registry from every crate.** Rejected: it recreates
the God-object coupling this refactor is removing. Use the `MetricsSink` port
and wire the exporter at composition.

## Verification

- E1-E3 are green before 0.9.0: cancellation audit checklist complete, every
  spawned task owned, channels/queues bounded, boundary timeouts and load
  shedding in place, panic lints enforced, and panic containment at transport,
  worker, and PyO3 boundaries.
- No behavior change: W20, C0-C4, byte snapshots, and existing e2e tests stay
  green after E1-E3.
- E4-E7 are tracked for 0.9.x; E8-E9 for 0.10. No E slice is silently dropped.
  **Update (2026-12-03):** E4/E5 gate 0.9.0, E6/E7 are 0.9.x, E8 is folded
  into H13a, and E9/H14 are 0.10.
- E6 adds insta, fuzz targets, mutation in-diff, and trybuild; snapshots never
  auto-update in CI. **Update (2026-12-12):** E6's process-per-test runner was
  removed; CI uses `cargo test`, which includes doctests. See
  [the default cargo test runner note](../testing/2026-12-12-cargo-test-default-runner.md).
- E7 adds span fields, traceparent propagation, collector-based export with
  fail-open behavior, sampling, and a low-cardinality metric-name contract.
- Every E slice ships regression tests and records a benchmark result where it
  touches a hot path.
- `python tools/verify_agent_notes.py` passes and the implementation order,
  work breakdown, and this note agree.

## Consequences

- **Scope creep.** E1-E9 can absorb the release. Mitigation: only E1-E3 gate
  0.9.0; everything else is staged. **Update (2026-12-03):** E4/E5 also gate
  0.9.0; E6/E7 are 0.9.x; E8 stays folded; E9/H14 are 0.10.
- **Cancellation audit churn.** Many `select!` sites change mechanically.
  Mitigation: separate behavior-preserving commits, testkit fakes, and a
  checklist rather than a rewrite.
- **Tool flakiness and CI cost.** Fuzz and mutants can be slow or noisy.
  Mitigation: fuzz corpus caching, mutants in-diff on PRs and full runs
  nightly; known-flaky Rust targets have a dedicated retry job.
- **Typed-boundary churn.** Newtypes and `#[non_exhaustive]` can break public
  APIs. Mitigation: facade re-exports, deprecation windows, and semver checks.
- **Test migration cost.** Two-thirds of the tree is tests. Mitigation: move
  tests with their code, keep e2e as the behavior oracle, and add fakes first.
- **Observability overhead.** Per-chunk spans and high-cardinality labels can
  cost more than they reveal. Mitigation: entry-point sampling, span fields,
  and a cardinality review.
- **Performance regression.** Cancellation tokens, extra bounds, and tracing
  can add overhead. Mitigation: benchmark the hot path and stop a change that
  regresses it.
- **Lint friction.** `unwrap_used`/`expect_used` deny is noisy at first.
  Mitigation: allow test/example/const contexts with a reason, and burn down
  production sites before enabling the deny globally.

## Implementation notes

- **E1-E3 gated 0.9.0 as planned**; the cancellation audit and its fixes are
  recorded in [the cancellation audit
  note](2026-12-02-cancellation-audit.md).
- **E8's semver gate needed a custom checker.** cargo-semver-checks cannot
  follow the facade's cross-crate re-exports
  (obi1kenobi/cargo-semver-checks#638), so the gate runs on merged workspace
  rustdoc JSON via `tools/semver_facade_rustdoc.py` instead of stock
  `cargo-semver-checks` (0d0fc2b); the rationale lives in [the semver facade
  note](2026-12-03-semver-gate-merged-rustdoc-facade.md).
- **E4-E7 remain scheduled for 0.9.x and E9 for 0.10**, as staged above; no E
  slice was dropped.
- **2026-12-03 re-scope.** E4 (typed boundaries) and E5 (error/rustdoc
  contracts) moved from 0.9.x into the 0.9.0 release gate. Their concrete
  designs are [the typed-boundary
  note](../../implemented/architecture/2026-12-03-typed-boundary-ids-and-sealed-ports.md)
  and [the error-contract
  note](../../implemented/process/2026-12-03-error-and-rustdoc-contracts.md); the
  read-only Triton gap assessment is [the parity
  report](../../proposed/feature/2026-12-03-triton-parity-gap-assessment.md).
  E6/E7 stay 0.9.x, E8 remains folded into H13a, and E9/H14 are 0.10.
