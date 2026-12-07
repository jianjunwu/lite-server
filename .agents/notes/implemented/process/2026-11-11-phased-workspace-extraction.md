# Agent Note: Phased workspace extraction and file-size ratchet

Status: implemented

## Problem

Before this proposal, the 0.9.0 order deferred all physical crate extraction to
Phase 8/H14, but the accepted 0.9 scope now starts it earlier:

1. **Dependency isolation and reuse are the primary goal.** The Rust worker SDK
   and the client-protocol codecs must be consumable without pulling the HTTP,
   gRPC, queue, and registry stack. Today `src/protocol/mod.rs` imports `axum`,
   and `src/application/ir.rs` and `src/protocol/mod.rs` depend on each other.
2. **Extraction starts in 0.9 and continues through 0.9.x**, while the public
   `lite_server::...` API and published worker imports stay source-compatible.
3. **Worker backends and client protocols each become multiple crates**, and
   every Rust file stays at or below 1000 non-comment lines.
4. **Internal crate names are short** (no `lite-server-` prefix). Public names
   remain behind compatibility facades.

The module graph explains why this cannot be done by moving modules as they
stand. `tools/architecture/module-graph.json` records 34 modules and one
strongly connected component of 23 modules; the cycle-breaking back edges
include worker/ensemble, HTTP/gRPC, error/protocol, metrics/telemetry,
config/gRPC, TLS/HTTP, and request-context/HTTP. Cargo requires an acyclic crate
graph, so extraction has to follow the refactors that remove those edges:

- Phase 6 freezes the worker and codec contracts (`P10/P11`, `W20`,
  `O3-O11`).
- Phase 7's H9-H11 remove the remaining control-flow inversions (ports, error
  boundaries, resolved configuration).
- H8's use cases and the AdminUseCase extraction remove the HTTP/gRPC handler
  coupling.

The file-size limit also cannot be enforced as an immediate hard gate: 26 Rust
files currently exceed 1000 non-comment lines, 10 of them with more than 1000
production lines. The largest are `src/inference_queue.rs` (5,422 non-comment
lines, 2,050 production), `src/http/handlers/stream.rs` (4,969 / 2,358), and
`src/worker/lifecycle.rs` (4,185 / 1,633). Several oversized files are mostly
tests (`src/http/handlers/files.rs` is 3,366 / 9, `src/grpc/mod.rs` is
3,541 / 899, `src/http/handlers/upload_sessions.rs` is 1,593 / 16), so
production and test counts are reported separately during the burn-down; the
1000-line limit still applies to the whole file.

Two crate names are not available: a package named `core` breaks
`::core::primitive::...` paths in consumers, and a package named `http` shadows
the external `http` crate (`http::HeaderMap` resolves to the local package).
Both were reproduced with `cargo check`.

See the [layered context and seams](../architecture/2026-11-10-layered-request-context-and-seams.md)
note for the module-level target, the [worker backend contract](../architecture/2026-11-10-pluggable-worker-backend-contract.md)
for the backend axis, the [protocol adapter IR](../architecture/2026-11-10-protocol-adapter-ir.md)
for the codec axis, and the [Rust engineering standards](2026-11-11-rust-engineering-standards.md)
for runtime robustness. This note owns the physical sequencing and the
file-size gate.

## Decision

### Wave placement

Add Phase 6.5 between Phase 6 and Phase 7, expand H13, and leave the
`WorkerManager`/`InferenceQueue`/ZMQ decomposition in H14/Phase 8.

| Wave | Timing | Scope |
|---|---|---|
| 6.0 | Phase 6 tail | Workspace metadata, short-name scheme, file-size ratchet baseline. No `src/` moves. |
| 6.5 | Phase 6 exit | H13a/H13b/H13c/H16: worker SDK crates, protocol codec crates, public facades, ratchet. |
| 7 | H9-H13 | H13d `engine`; H15 `transport-http`/`transport-grpc` after H8 and P8; may slip to 0.9.x. |
| 0.9.x | After release | Transport/infra completion and ratchet burn-down; no public API change. |
| 0.10/H14 | Post-0.9 | Decompose `WorkerManager`, `InferenceQueue`, ZMQ actor; optional `engine` sub-crates. |

Phase 6.5 exists because it is the first point where the worker (`W7`,
`W13-W21`) and codec (`P3-P11`) contracts are frozen. Starting earlier rebases
the remaining Phase 6 PRs and moves code into still-moving shapes. Starting
later keeps `dispatch.rs` and the codec files above the line limit and delays
the reuse goal for no dependency reason: the worker SDK and codec crates do not
depend on H14.

### Target crate graph

```
client-protocol           IR, ProtocolCodec, CodecRegistry, CanonicalError,
  ├── codec-native        ApiProtocol, detection; no axum/tonic/zmq
  ├── codec-kserve
  └── codec-openai

engine                    application use cases, ports, registry, queue, worker
                          supervisor, ensemble, config/error/metrics/telemetry,
                          zmq; no axum/tonic

launcher-python           launch adapter; engine WorkerLauncher port + worker-protocol
launcher-rust             launch adapter; engine port + worker-protocol + worker-runtime
connector-external        deferred to 0.10; uses WorkerTransport

transport-http            axum; depends on engine + client-protocol + codecs
transport-grpc            tonic; same

worker-protocol           pb, handshake, capabilities, backend identity
  └── worker-sdk          contexts, errors, metrics, sender, routes/ServerProxy
        └── worker-backend Backend/ChatBackend traits, callback chain
              └── worker-runtime ZMQ loop, dispatch, pipeline, args, echo bin

testkit                   dev-only fakes, scripted worker, codec harness
lite-server               composition root, bin, PyO3 cdylib, re-export facade
```

The graph is deliberately a DAG. `client-protocol` is the leaf that codecs and
`engine` share; `codec-*` must not depend on `engine`. `engine` must not depend
on `transport-*` or on a concrete `launcher-*`/`connector-*` adapter. `worker-*`
is independent of `engine`; only `launcher-rust` depends on `worker-runtime`.

### Public API compatibility

- The published package remains `lite-server` (library `lite_server`); its
  module tree re-exports the internal crates, so existing `lite_server::...`
  paths keep compiling.
- If `lite-server-worker` has not shipped, rename it in Phase 6.5 without a
  shim. If it has shipped, keep a facade with the old name and re-export the
  short-named crates for one release.
- Internal crates set `publish = false`; only public facades stay publishable.
- Add `[workspace.dependencies]` and `resolver = "2"` before the crate count
  grows, so versions do not drift across manifests.
- W12/H13a's semver gate remains the check, not convention.

### Phase 6.5: worker SDK crates

| Crate | Files | Dependency rule |
|---|---|---|
| `worker-protocol` | Existing protocol crate: pb, handshake, capabilities, identity | serde/prost only |
| `worker-sdk` | `wire.rs`, `error.rs`, `metrics.rs`, `context.rs`, `sender.rs`, `routes.rs` | `worker-protocol`; `hyper` only for `ServerProxy` |
| `worker-backend` | `backend.rs`, `chat.rs`, `callback.rs` | `worker-sdk` + `worker-protocol` |
| `worker-runtime` | `runtime/*`, `pb.rs`, `bin/echo-worker` | `worker-backend` + `worker-sdk`; tokio/zmq |

`runtime/dispatch.rs` is 1,901 lines; split it by frame shape
(unary/batch/stream/bidi) in the same wave. `worker-sdk` must not depend on
`worker-runtime` or `zmq`; that is the test for a valid cut.

### Phase 6.5: client-protocol crates

- `client-protocol` owns the boundary IR moved out of `src/application/ir.rs`,
  the `ProtocolCodec` trait, `CodecRegistry`, `CanonicalError`, `ApiProtocol`,
  and detection. It has no `axum`, `tonic`, or `zmq` dependency.
- `codec-native`, `codec-kserve`, and `codec-openai` each implement the trait
  and depend only on `client-protocol` plus serialization crates.
- The application composition root assembles the registry from concrete
  codecs; do not use Cargo features to model codec or backend presence.
- `openai_codec.rs` is 1,200 lines; split it by endpoint (chat, completions,
  embeddings) while extracting the crate.

Prerequisites: P10/P11 must remove axum rendering from `src/protocol/mod.rs`,
and the IR/`CanonicalError` cycle must be resolved by moving both into the leaf
`client-protocol` crate. This supersedes the module-level "IR in application"
wording in the [layered context and
seams](../architecture/2026-11-10-layered-request-context-and-seams.md) note
for the physical layout; application code depends downward on
`client-protocol`.

### Phase 7: engine and transports

- **H13a**: workspace metadata, short names, `[workspace.dependencies]`,
  `publish = false`, public facades, semver check. The 6.0 prep records the
  metadata; the rename and facade changes land in Phase 6.5.
- **H13b/H13c**: worker and codec crates, as above.
- **H13d**: extract `engine` after H9-H11. This is the application layer plus
  the current infrastructure and control plane; a 25-30k production-line
  `engine` crate is accepted. Do not split it further until a measured need.
- **H15**: extract `transport-http` and `transport-grpc` after H8b/c, P8, and
  the AdminUseCase extraction. The AdminUseCase seam has landed:
  `engine::application::admin::AdminUseCase` owns repository lifecycle,
  upload/download, and config use cases, and the gRPC admin handlers no longer
  call `crate::http::handlers::*`. `AppState` ownership is also settled: it
  lives in `transport-common` with the shared admission, rate-limit, and
  shutdown state, and the core re-exports the historical paths. The TLS split
  has also landed: the certificate store, principal extraction, and rotation
  driver live in `transport-common::tls`, while the axum-server accept and
  tonic incoming adapters stay with their transports. `transport-http` owns
  the whole HTTP stack (`http` and `protocol` modules, admission slot, TLS
  acceptors) and `transport-grpc` owns the gRPC stack (tonic server, RPCs,
  reflection, proto stubs, TLS incoming). The core re-exports both, so
  `lite_server::http`, `lite_server::grpc`, `lite_server::protocol`, and
  `lite_server::proto` keep working, and the composition root only assembles.
  H15 may slip to 0.9.x without blocking 0.9.0.
  The gate now scans the core `src/` tree and every `crates/*/src` root.
  Module rules are scoped to the crates that own the module, crate rules
  enforce the extracted-crate boundaries, and the checked-in module graph
  qualifies crate modules and records workspace edges. The queue consumes the
  `transport::WorkerTransport` port, so the gate has no baseline exceptions;
  the concrete ZMQ client is erased at the queue boundary.
- **H16**: file-size ratchet, described below.

The H13a-d/H15/H16 slice IDs are recorded in the
[work breakdown](2026-11-10-0-9-0-work-breakdown.md); this note owns their
sequencing and crate-shape rationale.

Core-side worker launchers and connectors are separate from the worker SDK
crates:

- `launcher-python` and `launcher-rust` own only their launch spec, discovery,
  argv/env projection, and diagnostics. They depend on H9's `WorkerLauncher`
  port and, for Rust, on `worker-runtime`.
- `launcher-python` must not leak interpreter assumptions into `engine`;
  `launcher-rust` must not make `engine` depend on the SDK runtime.
- `connector-external` is deferred to 0.10 and uses `WorkerTransport`.

### File-size ratchet

Add a baseline gate alongside the module-graph gate:

- Count non-comment, non-blank lines per `.rs` file. Report production code and
  inline `#[cfg(test)]` code separately for burn-down, but enforce the limit on
  the whole file; sibling `tests.rs` files are subject to the same limit. A
  file at 900 production plus 900 test lines still fails.
- CI rule: `count <= max(1000, baseline[path])`. A new file must be at or below
  1000. A baseline entry may only decrease and must be removed when the file
  reaches 1000.
- Baseline entries carry an owner and an expiry, matching
  `tools/architecture/allowlist.json`; a stale or expired entry fails the gate.
- Burn-down belongs to the extraction waves: `dispatch.rs` and
  `openai_codec.rs` in Phase 6.5; `stream.rs`, `config.rs`, and `lifecycle.rs`
  at the use-case seams; `inference_queue.rs` and the worker supervisor in
  H14/0.10.
- The limit is a forcing function, not a substitute for responsibility
  boundaries. `stream.rs` must be split by concern (framing, deadlines,
  ensemble, callbacks, metrics), not by line-count arithmetic.

### Out of scope

- `WorkerManager`, `InferenceQueue`, and the ZMQ actor decomposition (H14).
- `connector-external` (0.10). The `WorkerTransport` port now exists; the
  external connector is its second adapter.
- Micro-crates for 100-700-line leaf modules (`tls`, `deadline`, `sequence`,
  `client_ip`, `validation`, `rate_limit` stay modules inside their owner).
- Cargo features per codec or backend; the composition root wires concrete
  types.

## Alternatives considered

**Defer all physical extraction to H14/Phase 8.** Rejected: the worker SDK and
codec crates do not depend on H14, so waiting postpones the reuse goal and keeps
oversized worker and codec files through 0.9.

**Insert extraction in the middle of Phase 6.** Rejected: Phase 6 still owns
`inference.rs`, `stream.rs`, `config.rs`, `request_context.rs`, and
`lifecycle.rs`, and W20 is not green; every extraction PR would rebase against
active feature work.

**One crate per module.** Rejected: 34 manifests, a more fragmented dependency
graph, and no isolation benefit for small leaves. The codex workspace's
80-line `utils/process` crate with 17 dependents is the scale warning.

**Enforce the 1000-line cap immediately for every file.** Rejected: 26 existing
files fail today, so the gate would block the release instead of ratcheting new
code. Baseline plus monotonic burn-down keeps the rule honest without a
flag day.

**Keep the `lite-server-` prefix for internal crates.** Rejected: it encodes the
product name in every boundary and keeps public and internal naming coupled.
Public facades preserve compatibility without imposing the prefix internally.

**Name the core crate `core` and the transports `http`/`grpc`.** Rejected:
`core` shadows the sysroot crate and `http` shadows the external crate; both
fail in consumers. Use `engine`, `transport-http`, and `transport-grpc`.

**Keep `engine` as one crate and skip the worker/codec split.** Rejected:
dependency isolation and reuse are the stated goals, and the worker SDK and
codecs have external consumers and distinct heavy dependencies. The coarse
`engine` boundary is accepted; the protocol and worker axes are not.

**Keep `protocol` + `worker-protocol` and `backend-*`.** Rejected: `protocol`
is ambiguous next to `worker-protocol`, and `backend-*` repeats the worker-side
`Backend` term for core-side process launchers. Use `client-protocol`,
`launcher-*`, and `connector-external`.

**Keep the IR in `application` exactly as the architecture note says.**
Rejected for the physical layout: codec crates would then depend on `engine`.
Move the IR, `ProtocolCodec`, `CanonicalError`, and `CodecRegistry` into the
leaf `client-protocol` crate, and update the architecture note in the same
change.

## Verification

- The new note, the [implementation order](2026-11-10-0-9-0-implementation-order.md),
  and the [work breakdown](2026-11-10-0-9-0-work-breakdown.md) agree;
  `python tools/verify_agent_notes.py` passes.
- Phase 6.5 exits with `worker-protocol`, `worker-sdk`, `worker-backend`,
  `worker-runtime`, `client-protocol`, `codec-native`, `codec-kserve`, and
  `codec-openai`; the crate graph is acyclic.
- `client-protocol` and every `codec-*` crate have no `axum`, `tonic`, or
  `zmq` dependency; `engine` has no `axum`/`tonic`; transports depend
  downward.
- Public `lite_server::...` paths and published worker imports still compile;
  internal crates are `publish = false`; W12's semver gate is green.
- The file-size gate fails a new file above 1000 non-comment lines, fails a
  baseline increase, and fails an expired baseline entry; the current baseline
  is recorded with owners.
- No behavior change: W20, C0-C4, and byte snapshots stay green after each
  extraction wave. Each wave records incremental `cargo check`, debug clean
  build, release build, and test-compile times before and after; a wave that
  does not improve or preserve the measured build stops.
- Phase 7 extracts `engine` only after H9-H11; transport extraction may slip to
  0.9.x without blocking 0.9.0. H14 remains post-0.9.

## Consequences

- **Extraction competes with release hardening.** Mitigation: Phase 6.5 is
  limited to worker and codec crates; `engine`/transport extraction can slip to
  0.9.x; H14 stays post-0.9.
- **Hot-file conflicts.** Mitigation: no `src/` moves before Phase 6 exits; if
  an extraction needs a serialized file, land the Phase 6 PR first.
- **Public API drift.** Mitigation: keep `lite-server` and any published worker
  crate as facades; re-export the internal crates; keep the semver gate.
- **Micro-crate overhead.** Mitigation: split only where dependency direction
  or a public consumer justifies it; merge small leaves.
- **Test migration cost.** 66% of the tree is tests. Mitigation: move tests with
  their code, keep integration tests at the root, and let `testkit` absorb
  shared fixtures.
- **Build-time illusion.** The release profile uses `lto = true` and
  `codegen-units = 1`, so a crate split may not speed release builds.
  Mitigation: measure debug incremental and release separately; stop if the
  numbers regress.
- **Crate-name collisions.** Mitigation: `core` and `http` are forbidden; use
  `engine`, `transport-http`, and `transport-grpc`.
- **Worker SDK rename breakage.** Mitigation: if the crate has shipped, keep a
  facade and deprecate over one release; otherwise rename in Phase 6.5.
- **IR ownership contradicts an existing note.** Mitigation: update the layered
  context note in the same change that moves the IR; the module-level ownership
  table remains valid, the physical crate changes.
- **Extraction before the ports stabilize.** Mitigation: H9-H11 gate H13d;
  `engine` is not extracted while the concrete queue/worker types still move.
