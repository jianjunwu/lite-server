# Agent Note: 0.9.0 work breakdown

Status: implemented

## Problem

The 0.9.0 proposals are decision records, not implementation plans. Their
staged slices are intentionally coarse: a single "0.9.0 prerequisite" bucket in
the [layered context note](../architecture/2026-11-10-layered-request-context-and-seams.md)
contains weeks of work, and the [worker backend
contract](../architecture/2026-11-10-pluggable-worker-backend-contract.md),
[protocol codec IR](../architecture/2026-11-10-protocol-adapter-ir.md),
[OpenAI first-class](../feature/2026-11-10-openai-first-class.md),
[phased workspace extraction](2026-11-11-phased-workspace-extraction.md), and
[Rust engineering standards](2026-11-11-rust-engineering-standards.md)
proposals each describe a multi-PR track.

Without a PR-sized breakdown:

- work cannot be parallelized safely across the four tracks;
- slices that touch the same files (`inference.rs`, `stream.rs`,
  `worker/lifecycle.rs`, `config.rs`) collide;
- reviewers cannot tell which slice is behavior-preserving, which is additive,
  and which changes an opt-in path;
- the 0.9.0 scope boundary (A/B slices, worker/codec extraction, and H14's
  God-object split) is easy to lose.

This note records the PR-level breakdown and the ordering rules. It does not
change the proposals' decisions; it is the execution plan for them. Cross-track
sequencing is owned by the [0.9.0 implementation
order](2026-11-10-0-9-0-implementation-order.md). The accepted decisions are:
unknown config keys warn in 0.9.0 and error in 1.0; the legacy worker v1
handshake is accepted for one release; the `lite-server` Rust crate is treated
as a public semver API; `WorkerTransport` stays deferred to 0.10; the 0.8
HTTP/gRPC error status/code mapping is frozen in 0.9.0; physical crate
extraction starts in 0.9 and continues through 0.9.x while H14's
`WorkerManager`/`InferenceQueue`/ZMQ decomposition stays post-0.9; runtime
robustness follows the E track (E1-E3 gate 0.9.0, E4-E7 complete in 0.9.x,
E8-E9 in 0.10); and the Rust worker reaches **full method/functionality
parity** with the Python worker in
0.9.0, with `on_file_changed` source reload as the documented restart-only
exception.

**Update (2026-12-03):** the E-track gate is now E1-E5. E4 and E5 moved from
0.9.x into the 0.9.0 release gate; their designs are [the typed-boundary
note](../../implemented/architecture/2026-12-03-typed-boundary-ids-and-sealed-ports.md)
and [the error-contract
note](../../implemented/process/2026-12-03-error-and-rustdoc-contracts.md).

## Decision

### Slice rules

1. One slice is one concern and one squash-merged PR. If a slice needs more
   than two subsystems, split it.
2. Tests land in the same PR as the behavior they cover. A contract type and
   its serialization/conformance test are one PR.
3. A slice is marked **preserve** (behavior-preserving), **additive** (new
   surface, existing paths unchanged), **opt-in** (only active when declared),
   or **internal** (no user-visible change).
4. Mechanical moves (module moves, re-exports, renaming a local helper) stay in
   their own commit/PR; do not mix them with semantic changes.
5. 0.9.0 includes full Rust/Python method and functionality parity (W13-W21).
   Physical crate extraction starts in 0.9 (H13a-c/H16) and continues in 0.9.x
   (H13d/H15); God-object decomposition (H14), external backends, and
   `WorkerTransport` remain post-0.9.0.
6. If a slice is larger than roughly a week, split it with an `a`/`b` suffix
   rather than letting it absorb review and merge-conflict risk.
7. Robustness slices E1-E3 are release-blocking for 0.9.0; E4-E7 complete in
   0.9.x; E8-E9 are 0.10. They stay behavior-preserving unless marked
   additive. **Update (2026-12-03):** E4/E5 are also release-blocking; E6/E7
   complete in 0.9.x; E8 is folded and E9/H14 are 0.10.

### H — Layered context and hexagon

| ID | PR slice | Depends on | Behavior | Size |
|---|---|---|---|---|
| H1 | Architecture gate baseline: module graph, `tools/check_architecture.py`, current-violation allowlist, CI job | — | internal | M |
| H2 | Move `AppState` out of `http::state` into `app`; keep a `http::state` re-export | — | preserve | M |
| H3 | Introduce narrow `InferenceDeps` for ensemble; remove `ensemble -> http` | H2 | preserve | M |
| H4 | T1 cleanup: move `api_protocol` out of `RequestContext` into `ProtocolHint`; converge HTTP/gRPC constructors | H2 | preserve | M |
| H5 | T2 `ResolvedRequest`: a) type + resolver; b) HTTP unary adoption | H3, H4 | preserve | M each |
| H6 | T3 `ExecutionContext`: a) type; b) unary queue dispatch adoption | H5 | preserve | M each |
| H7 | Single `RequestMeta` builder: a) HTTP unary; b) HTTP stream; c) bidi; d) gRPC | H5, H6 | preserve | S each |
| H8 | Use-case seam: a) `InferUseCase`; b) SSE `StreamUseCase`; c) WS `StreamUseCase` | H5-H7 | preserve | M/L |
| H9 | First ports: a) `MetricsSink`; b) `ModelRepository`; c) `WorkerLauncher` (with W2) | H8 | preserve/additive | M each |
| H10 | Error boundaries: a) domain/application/transport errors + conversions; b) single mapping table + frozen snapshots; c) `WorkerStatus` newtype | H8 | preserve | M each |
| H11 | Configuration: a) `ResolvedConfig`; b) table-driven `ModelTunables`; c) unknown-key warn (0.9 policy) | H2 | preserve/additive | M each |
| H12 | Test infrastructure: a) scripted worker + handshake; b) codec contract harness; c) module-graph freshness CI | H1 | additive | M |
| H13a | Workspace metadata, short role-based crate names (`client-protocol`, `launcher-*`, `connector-external`), `[workspace.dependencies]`, `publish = false`, public facades, `cargo-semver-checks`/`cargo-hack` feature-matrix gates, MSRV and `--locked` | W6 | internal | S |
| H13b | Split the worker runtime into `worker-protocol`/`worker-sdk`/`worker-backend`/`worker-runtime`; split `runtime/dispatch.rs` by frame shape | H13a, W7-W21 | internal | L |
| H13c | Split the client-protocol module (`src/protocol`) into `client-protocol`/`codec-native`/`codec-kserve`/`codec-openai`; move the IR, `CanonicalError`, `ProtocolCodec`, and `CodecRegistry` into the leaf `client-protocol` crate | H13a, P3-P11 | internal | L |
| H13d | Extract `engine` (application, ports, registry, queue, worker supervisor, ensemble, infrastructure, ZMQ) | H13a, H9-H11 | internal | L |
| H15 | Extract `transport-http` and `transport-grpc` after the AdminUseCase seam | H13d, H8b/c, P8 | internal | L |
| H16 | File-size ratchet: baseline, CI gate, owner/expiry | H1 | internal | S |
| H14 | Post-0.9: split `WorkerManager`, `InferenceQueue`, and the ZMQ actor; optional `engine` sub-crates | all | internal | L |

### W — Worker backend contract

| ID | PR slice | Depends on | Behavior | Size |
|---|---|---|---|---|
| W1 | Config surface: `backend`, `BackendKind`, manifest, discovery, validation | — | additive | M |
| W2 | `WorkerLaunchSpec` + Python factory; unify initial spawn and respawn argv | — | preserve | M |
| W3 | Single `CapabilitySet` + handshake v2 types + serialization tests | H1/H2 | internal | M |
| W4 | Python worker emits v2; core parses v2 and legacy v1 (warning, one release) | W3 | preserve | M |
| W5 | Capability gating: load-time matrix + request-time `501`/`400` | W3, W4 | additive | M |
| W6 | Minimal workspace + `lite-server-worker-protocol` crate + re-exports | W3 | additive | S |
| W7 | Rust worker skeleton: `lite-server-worker`, full `Backend` trait surface ([trait note](../architecture/2026-11-10-rust-worker-sdk-trait-surface.md)), echo, handshake, unary | W2, W4, W6 | opt-in | L |
| W8 | Rust worker batch e2e | W7 | opt-in | M |
| W9 | Rust worker stream e2e | W7 | opt-in | M |
| W10 | Rust lifecycle parity: a) warmup/health; b) respawn/recycle/hooks | W7-W9 | opt-in | M each |
| W11 | `lite-server init --template rust`; `ChatBackend` trait; docs | W7 | additive | M |
| W12 | Public `lite-server` API compatibility test + semver gate | W6 | additive | S |
| W13 | Rust bidi streaming + decoupled sender (`on_open`/`on_chunk`/`on_close`, `send`/`close`/`cancel`) | W7 | opt-in | L |
| W14 | Rust continuous batching (`prefill`/`step`/`has_finished`) | W7 | opt-in | L |
| W15 | Rust custom routes + `ctx.server` (route declarations, loopback HTTP client) | W7 | opt-in | L |
| W16 | Rust data/lifecycle callbacks (before/after decode/predict/encode/batch/unbatch, `on_error`, `on_stream_close`, setup/teardown) | W7 | opt-in | L |
| W17 | Rust custom/accelerator/token metrics parity | W7 | opt-in | M |
| W18 | Rust OpenAI `ChatBackend` + `openai.*` advertisement | W11, O2 | opt-in | L |
| W19 | Rust sequence/tracing/error parity (request meta, traceparent, status/header/media type) | W7 | opt-in | M |
| W20 | Capability matrix + full Python-vs-Rust parity contract suite (release gate; [suite note](../../implemented/testing/2026-11-10-worker-parity-contract-suite.md)) | W13-W19 | testing | L |
| W21 | `on_file_changed` restart-only hook: weight/config hot-swap; source change restarts; docs | W7 | opt-in | M |

### P — Client protocol codec and IR

| ID | PR slice | Depends on | Behavior | Size |
|---|---|---|---|---|
| P1 | `InferEnvelope`/`InferOutput` + `ClientProtocol` in `application::ir` | — | internal | S |
| P2 | `ProtocolCodec` trait + neutral `ProtocolResponse`/`ProtocolFrame`/`ProtocolErrorResponse` + registry type | P1 | internal | M |
| P3 | Native codec + HTTP transport adapter; byte snapshots | P2 | preserve | M |
| P4 | KServe request: a) move Triton-binary de-framing out of `ApiBody`; b) move T1/T2 detection into the codec | P2 | preserve | M each |
| P5 | KServe response: move `http/kserve.rs` binary encoding into the codec/HTTP adapter | P2 | preserve | M |
| P6 | SSE frame codec for native/KServe | P2 | preserve | M |
| P7 | a) WS frame codec; b) h2 bidi frame codec | P2 | preserve | M each |
| P8 | gRPC transport adapter for the custom LiteServer service | P2, P3 | preserve | L |
| P9 | App-owned codec registry + route mounting; replace `protocol::mount` and `openai_compact::mount` | P3-P8 | preserve | M |
| P10 | Error rendering through the codec; freeze status/code/body snapshots | P9 | preserve | S |
| P11 | Conformance: `tritonclient.http`, golden frames, parser fuzz, protocol authoring guide | P3-P10 | additive | M |

### O — OpenAI first-class

| ID | PR slice | Depends on | Behavior | Size |
|---|---|---|---|---|
| O1 | `openai.*` capability flags + load-time validation; legacy fallback stays default | W3, P2 | additive | S |
| O2 | `ChatRequest`/`ChatResponse` + `ChatBackend` port; Python `ChatAPI` + helper adapter | P1, P2, W3 | internal | M |
| O3 | Unary chat: a) decode/validate; b) encode/usage; `openai-python` conformance | O2 | opt-in | M each |
| O4 | Streaming basics: role delta, `finish_reason`, `[DONE]`, keepalive | O3 | opt-in | M |
| O5 | `stream_options.include_usage` + usage chunk | O4 | opt-in | S |
| O6 | In-band error, cancellation, deadline semantics | O4 | opt-in | M |
| O7 | Tools/function calling: unary | O3 | opt-in | M |
| O8 | Tools/function calling: streaming deltas | O4, O7 | opt-in | M |
| O9 | Structured outputs: `response_format` pass-through/validation | O3 | opt-in | M |
| O10 | Logprobs pass-through | O3 | opt-in | S |
| O11 | a) `/v1/completions`; b) `/v1/embeddings`; c) `/v1/models` metadata | O2 | opt-in | S each |
| O12 | Auth, rate-limit, per-model policy, cancel/deadline consistency tests | O3-O11 | additive | M |
| O13 | Deprecate the helper, add M12 migration and examples | all | additive | S |

### E — Rust engineering standards

| ID | PR slice | Depends on | Behavior | Size |
|---|---|---|---|---|
| E1 | Cancellation safety and structured task ownership: `CancellationToken`/`TaskTracker`/`JoinSet`, worker `kill_on_drop`, drop guards, `# Cancel Safety` tests | H8, H9, Phase 6 exit | preserve | L |
| E2 | Overload protection: end-to-end deadlines, boundary timeouts, bounded queues/channels, load shedding and priority classes, retry budget | H9, H11, Phase 6 exit | preserve/additive | L |
| E3 | Panic policy and lint baseline: `unwrap_used`/`expect_used`, panic containment at transport/worker/PyO3, `#[must_use]` audit | H1, H10 | internal | M |
| E4 | Typed boundaries and API evolution: typed IDs, enum states, `#[non_exhaustive]`, sealed ports, builders, `trybuild` | H5-H8 | preserve | L |
| E5 | Error and rustdoc contracts: `thiserror`/`anyhow` boundary, structure errors, `# Errors`/`# Panics`, rustdoc warnings | H10 | preserve | M |
| E6 | Test tiers and CI runner: nextest, insta, proptest, cargo-fuzz, cargo-mutants, trybuild, testkit | H12 | internal | L |
| E7 | Observability contract: span fields, W3C traceparent, collector export with fail-open, sampling, metric cardinality | H9, telemetry | preserve/additive | M |
| E8 | Workspace, semver, and feature-matrix gates: `cargo-semver-checks`, `cargo-hack`, MSRV, `--locked`; folded into H13a | H13a | internal | S |
| E9 | Zero-copy and performance profiling: `Bytes`/`RawValue`, benchmark gate, profile-before-optimize | H13d | internal | M |

E1-E3 are 0.9.0 gates; E4-E7 complete in 0.9.x; E8 is folded into H13a; E9
stays in 0.10 unless a benchmark shows a regression.

**Update (2026-12-03):** E1-E5 are the 0.9.0 gates (E4/E5 moved up); E6/E7
complete in 0.9.x; E8 stays folded into H13a; E9 and H14 are 0.10.

### Cross-proposal dependency graph

```
H1 ─────────────┬─> H2 -> H3 -> H5 -> H6 -> H7 -> H8 -> H9/H10
                └─> H12
W2 -> W3 -> W4 -> W5 -> W7 -> W8/W9 -> W10
W1 ─────────────┘
W7 -> W13/W14/W15/W16/W17/W19/W21; W11 + O2 -> W18
W13-W19 -> W20 (full parity release gate)
P1 -> P2 -> P3/P4/P5/P6/P7 -> P8/P9 -> P10 -> P11
W3 + P2 + P3 -> O1/O2 -> O3 -> O4/O7/O9/O10 -> O5/O6/O8
W6 -> H13a -> H16
H13a + W7-W21 -> H13b
H13a + P1-P11 -> H13c
H13a + H9/H10/H11 -> H13d; H13d + H8b/c + P8 -> H15
H13b/H13c/H13d/H15 -> H14 (post-0.9)
H8/H9 -> E1; H9/H11 -> E2; H1/H10 -> E3 (E1/E2 after Phase 6 exit)
H5-H8 -> E4; H10 -> E5; H12 -> E6; H9 -> E7
H13a -> E8; E9 after H13d (0.10)
```

### Execution waves

| Wave | Parallel slices | Exit condition |
|---|---|---|
| 0 — guardrails | H1, H2, W2, P1 | Gate and launch/IR foundations land without behavior changes |
| 1 — contracts | H3, H4, W1, W3, P2 | `InferenceDeps`, T1 cleanup, backend config, `CapabilitySet`, codec trait |
| 2 — interfaces | W4, W5, W6, P3-P6, H5, H6, H7a | v2 handshake, gating, native/KServe codecs, T2/T3 on HTTP unary |
| 3 — runtimes | W7-W10, W13-W17/W19, P7-P9, H7b-d, H8a, O1/O2 | Rust worker core plus bidi/decoupled/continuous/routes/callbacks/metrics/sequence/error parity, all transport adapters, use-case seam |
| 4 — protocols and parity | O3-O11, W18, W20/W21, P10/P11, H8b/c | OpenAI typed path on Python and Rust, full parity gate, SSE/WS use cases, conformance |
| 4.5 — workspace extraction (Phase 6.5) | H13a, H13b, H13c, H16 | Worker and codec crates compile with an acyclic graph; public imports unchanged; ratchet baseline recorded |
| 5 — hardening | H9-H12, H13d, H15, E1-E3, E5-E7 (partial), W11/W12, O12/O13 | Ports, errors, config, `engine` and transport crates, cancellation/overload/panic baseline, docs, benchmarks, public API |
| 0.9.x — engineering standards | E6/E7 | Test tiers and observability complete |
| post-0.9.0 | H14, ONNX reference backend, external backend, `WorkerTransport`, E9 | Deferred by design; H14 is core-internal decomposition; E9 is measured performance work |

**Update (2026-12-03):** wave 5 ("hardening") now also includes E4/E5, which
left the 0.9.x row; the 0.9.x row is E6/E7, and E9/H14 remain post-0.9.0.

### File-conflict serialization

These files must not be edited by two live PRs at once:

- `src/http/handlers/inference.rs`: H5, H7a, H8a, P3, P8, E1, E2.
- `src/http/handlers/stream.rs`: H7b, H8b, P6, P7a, O4, E1, E2.
- `src/grpc/rpc/*`: E1, E2.
- `src/worker/lifecycle.rs`: W2, W3, W4, W10, E1, E2.
- `src/inference_queue.rs`: H14, E1, E2.
- `src/config.rs`: W1, H11, E2.
- `src/request_context.rs`: H4, E1.
- `src/transport/mod.rs`: post-0.9 only (`WorkerTransport` deferral).
- E4/E5 hot files: `crates/engine/src/config.rs`,
  `crates/engine/src/request_context.rs`, `crates/engine/src/error.rs`,
  `crates/engine/src/registry/types.rs`, `crates/worker-sdk/src/error.rs`,
  `tests/public_api.rs`, `tests/compile_fail.rs`.

The wave-4.5 extraction slices (H13a-c/H16) are mechanical and must not touch
these files before wave 4 exits. If one needs a listed file, land the remaining
wave-4 PR first.

### First PRs

Sequencing is owned by the [0.9.0 implementation
order](2026-11-10-0-9-0-implementation-order.md); the list below is the
slice-level cross-check and must not diverge.

1. W7 API spike — trait + echo + testkit + `unary_json` (risk probe).
2. H1 — architecture gate baseline.
3. W2 — launch seam.
4. W3 — `CapabilitySet` and handshake v2 types.
5. P1 + P2 — IR and `ProtocolCodec` trait (one PR; they compile together).
6. H2 — move `AppState` out of `http`.
7. H3 — `InferenceDeps`, remove `ensemble -> http`.
8. W1 — `backend` config and discovery.
9. W4 — Python v2 + legacy v1 parsing.
10. H4 — T1 cleanup (`ProtocolHint`).

### What not to split

- IR plus the codec trait: they must compile together.
- A contract type plus its serialization/conformance test.
- Mechanical moves such as `AppState`; do not split by file.
- A crate boundary from a file boundary: H13b/H13c split by dependency
  direction (worker SDK and codec), not by source directory.
- Error-mapping consolidation and its frozen snapshots.
- A single endpoint's request and response halves when they share the same
  conformance fixture (split only when the PR would exceed review capacity).

## Alternatives considered

**One PR per proposal.** Rejected: each proposal is weeks of work and touches
multiple subsystems; review and rollback become impossible.

**One PR per file.** Rejected: file boundaries are not concern boundaries; a
mechanical move would be mixed with semantic changes and the rollback unit
would be meaningless.

**One long-lived branch per track.** Rejected: the four tracks share
`inference.rs`, `stream.rs`, `lifecycle.rs`, and `config.rs`; long branches
would collide at merge time. The wave order and file-conflict list are the
coordination mechanism.

**Split each proposal into more Agent Notes.** Rejected: the four notes are
decision records, not plans. More notes would duplicate rationale and create
cross-note authority problems; the process note is the plan.

**Strict waterfall (finish H before W/P/O).** Rejected: the tracks are
independent after the contract types land. Parallelizing within the wave and
serializing only the shared files is faster and keeps review capacity
balanced.

**Subset-first Rust v1 (unary/batch/stream only).** Rejected by the 0.9.0 scope
decision: the Rust worker must match the Python worker's method and
functionality surface in this release. The only exception is `on_file_changed`
source reload.

**Full Rust/Python parity in 0.10.** Rejected by the 0.9.0 scope decision. The
larger schedule and test-matrix cost is accepted and reflected in W13-W21;
`on_file_changed` source reload remains restart-only.

**Track the plan only in an issue tracker.** Rejected: the repository's Agent
Notes are the durable record; a plan that disappears from the checkout cannot
guide future agents.

## Verification

- Every 0.9.0 change maps to an H/W/P/O/E slice; no work is left as "misc".
- Every slice records its dependencies and behavior class; a slice with no
  behavior change is explicitly marked preserve/internal.
- The first six PRs are the only recommended starting points; later waves
  depend on their exit conditions.
- File-conflict rules are followed; the listed files have one live PR at a
  time.
- 0.9.0 includes full Rust/Python method and functionality parity (W13-W21);
  W20's parity contract suite is a release gate. The only accepted exception is
  `on_file_changed` source reload = restart-only.
- Every Python method/feature has a Rust trait method and a conformance test;
  the capability matrix is checked into docs and CI.
- Wave 4.5 exits with H13a-c/H16: acyclic worker and codec crates, public
  imports unchanged, and the ratchet baseline recorded. `engine` (H13d) and the
  transports (H15) land in wave 5 or 0.9.x.
- E1-E3 are closed before 0.9.0: cancellation audit complete, every task owned,
  queues/channels bounded, boundary timeouts and load shedding in place, panic
  lints enforced, and panic containment at transport/worker/PyO3 boundaries.
- E4-E7 complete in 0.9.x; E8 is folded into H13a; E9 is 0.10. No E slice is
  silently dropped. **Update (2026-12-03):** E4/E5 are 0.9.0 gates, E6/E7 are
  0.9.x, E8 is folded, and E9/H14 are 0.10.
- H14, the ONNX reference backend, the external backend, and `WorkerTransport`
  are post-0.9.0; physical crate extraction is not H14-only.
- Each PR carries its tests, and the compatibility decisions (config warn,
  legacy handshake, public Rust API, frozen error mapping, full parity) have a
  corresponding slice and test.
- `python tools/verify_agent_notes.py` passes.

## Consequences

- **Estimate drift.** The sizes are relative, not commitments. Mitigation:
  split any slice that exceeds roughly a week; keep the dependency graph
  current in the PR that reshapes it.
- **Slice growth.** A "small" slice can absorb adjacent cleanup. Mitigation:
  reject unrelated edits in review; move them to a new slice.
- **File conflicts.** Parallel tracks can still collide outside the listed
  files. Mitigation: the conflict list is a floor, not a ceiling; check
  `git log --name-only` before starting a shared file.
- **Parallel-track coordination.** H/W/P/O/E can drift in naming and contract
  shape. Mitigation: `CapabilitySet`, the IR, and the codec trait are shared
  contracts; land them before the feature slices.
- **Full-parity schedule.** W13-W21 (bidi, decoupled, continuous batching,
  custom routes, callbacks, metrics, Rust OpenAI) are now 0.9.0 work.
  Mitigation: run the W13-W19 slices in parallel after W7, keep W20 as the
  release gate, and make an explicit scope decision if a capability slips
  rather than silently deferring it.
- **Test-matrix growth.** Full parity means 2 runtimes × N capabilities ×
  transports. Mitigation: W20 reuses one contract suite and shared fixtures,
  capability flags keep unsupported cases explicit, and CI shards by runtime.
- **Rust API semantics vs method presence.** A method can exist without
  matching Python behavior. Mitigation: every method in the parity matrix has a
  semantic contract test, not just a compile-time trait implementation.
- **Hot-reload exception.** `on_file_changed` source reload is restart-only;
  clients may observe a restart. Mitigation: weight/config hot-swap remains,
  the exception is documented in the parity matrix, and a build+restart helper
  is a later convenience.
- **Scope creep from post-0.9 work.** H14's God-object split, the external
  backend, and `WorkerTransport` are tempting while touching the same files.
  Mitigation: they are explicitly out; H13a-d/H15/H16 are the in-scope
  extraction slices, and no other crate split starts without a new slice.
- **Extraction vs release.** Wave 4.5 is the only extraction wave before the
  0.9.0 gate; H13d/H15 may slip to 0.9.x. Mitigation: keep wave 4.5 limited to
  worker and codec crates; do not pull `engine` into it.
- **File-size ratchet noise.** Mitigation: baseline with owner/expiry; report
  production and test counts separately for planning, but enforce the limit on
  the whole file.
- **Engineering-standards scope creep.** E1-E9 can absorb the release.
  Mitigation: only E1-E3 gate 0.9.0; E4-E7 are 0.9.x; E8-E9 are 0.10.
  **Update (2026-12-03):** E1-E5 gate 0.9.0; E6/E7 are 0.9.x; E8 is folded
  and E9/H14 are 0.10.
- **Tool flakiness and CI cost.** nextest, fuzz, and mutants can be slow or
  noisy. Mitigation: nextest profiles, fuzz corpus caching, mutants in-diff on
  PRs and full nightly.
- **Robustness churn and overhead.** Cancellation tokens, bounds, newtypes,
  and spans touch hot paths. Mitigation: behavior-preserving commits,
  before/after benchmarks, and stop a change that regresses.
- **Test lag.** Contract and conformance slices can be deferred under feature
  pressure. Mitigation: tests are part of each slice's definition of done;
  P11/O12/W20 are release gates, not cleanup.
- **Public API drift.** The crate is a semver surface. Mitigation: W6/W12/H13a
  keep re-exports and the semver check in the critical path.
- **Compatibility-window debt.** The v1 handshake and config-warn windows can
  become permanent. Mitigation: W4 records the 0.10 removal; H11c records the
  1.0 strictness change.

## Implementation notes

Where 0.9.0 as shipped diverged from this breakdown:

- **`WorkerTransport` landed early.** The accepted decision deferred it to
  0.10; it shipped in 0.9.0 — the queue consumes `Arc<dyn WorkerTransport>`
  (2623d28).
- **H14 partially landed early.** `InferenceQueue` was decomposed in 0.9.0:
  priority channel (26f5731), outlier detection (06e57d7), worker picking
  (fb0bc3c), health checking (3e37b5b), dispatch helpers (c097ef2), and the
  batch dispatch pipeline (59fb058). The `WorkerManager`/ZMQ-actor split
  remains for 0.10 as planned.
- **W12's semver gate is not stock cargo-semver-checks.** The checker cannot
  follow the facade's cross-crate re-exports
  (obi1kenobi/cargo-semver-checks#638), so the gate merges workspace rustdoc
  JSON before checking (`tools/semver_facade_rustdoc.py`); see [the semver
  facade note](2026-12-03-semver-gate-merged-rustdoc-facade.md).
- **The E track and post-0.9 scope held.** E1-E3 gated 0.9.0; E4-E7 remain for
  0.9.x; E9 stays 0.10; the ONNX reference backend and the external backend
  stay post-0.9.
- **2026-12-03 re-scope.** E4 (typed boundaries) and E5 (error/rustdoc
  contracts) moved from 0.9.x into the 0.9.0 gate; E6/E7 stay 0.9.x, E8 stays
  folded into H13a, and E9/H14 are 0.10. The designs are [the typed-boundary
  note](../../implemented/architecture/2026-12-03-typed-boundary-ids-and-sealed-ports.md)
  and [the error-contract
  note](../../implemented/process/2026-12-03-error-and-rustdoc-contracts.md); the
  read-only Triton gap assessment is [the parity
  report](../../proposed/feature/2026-12-03-triton-parity-gap-assessment.md).
