# Agent Note: 0.9.0 implementation order

Status: implemented

## Problem

Nine proposals now define the 0.9.0 scope: the [layered context and
seams](../architecture/2026-11-10-layered-request-context-and-seams.md), the
[worker backend contract](../architecture/2026-11-10-pluggable-worker-backend-contract.md),
the [protocol codec IR](../architecture/2026-11-10-protocol-adapter-ir.md), the
[OpenAI surface](../feature/2026-11-10-openai-first-class.md), the [work
breakdown](2026-11-10-0-9-0-work-breakdown.md), the [Rust worker SDK trait
surface](../architecture/2026-11-10-rust-worker-sdk-trait-surface.md), the
[phased workspace extraction](2026-11-11-phased-workspace-extraction.md), the
[Rust engineering standards](2026-11-11-rust-engineering-standards.md), and the
[worker parity contract suite](../../implemented/testing/2026-11-10-worker-parity-contract-suite.md).

The work breakdown catalogues slices, but its "first six PRs" predates four
decisions that changed the critical path:

1. Rust/Python **full parity is now a 0.9.0 requirement**, not a later additive
   fill. The highest-risk unknown is the SDK trait surface (associated types,
   async/Send spelling, callback object safety); starting W13-W19 before
   validating it invites a rewrite.
2. The [trait surface](../architecture/2026-11-10-rust-worker-sdk-trait-surface.md)
   and [parity suite](../../implemented/testing/2026-11-10-worker-parity-contract-suite.md)
   now exist and must be validated before they become the contract for P, O,
   and W20.
3. Physical crate extraction now starts in 0.9 and continues through 0.9.x:
   dependency isolation and reuse are the primary goal, internal crates use
   short names, public names stay behind facades, and every Rust file is held
   to 1000 non-comment lines. See the [phased workspace
   extraction](2026-11-11-phased-workspace-extraction.md) note.
4. Runtime robustness now has an explicit standards track (E1-E9):
   cancellation and task ownership, overload protection, panic policy, typed
   boundaries, error/docs contracts, test tiers, observability, workspace
   gates, and zero-copy profiling. E1-E3 gate 0.9.0; E4-E7 complete in 0.9.x.
   See the [Rust engineering standards](2026-11-11-rust-engineering-standards.md)
   note.

**Update (2026-12-03):** E4 (typed boundaries) and E5 (error/rustdoc
contracts) moved into the 0.9.0 gate, so the gate is E1-E5; E6/E7 remain
0.9.x, E8 stays folded into H13a, and E9/H14 are 0.10. Designs: [the
typed-boundary
note](../../implemented/architecture/2026-12-03-typed-boundary-ids-and-sealed-ports.md)
and [the error-contract
note](../../implemented/process/2026-12-03-error-and-rustdoc-contracts.md).

There is no authoritative sequencing across the four tracks. Starting O before
the IR/capability contracts, or H8 use-case extraction before T2/T3 contexts,
would create rework and merge conflicts.

## Decision

### Ordering principles

1. **Risk-first.** Validate the Rust SDK trait API with a short compile spike
   before committing W13-W19.
2. **Contract-first.** Shared types (`CapabilitySet`, `InferEnvelope`/
   `ProtocolCodec`, `Backend`) land before the features that consume them.
3. **Foundation in parallel, not blocking.** H1 (gate) and the
   behavior-preserving H2/H3 refactors run alongside the W/P tracks; they do not
   gate feature work.
4. **One live PR per shared file.** Follow the work breakdown's file-conflict
   list; parallel tracks serialize on `inference.rs`, `stream.rs`,
   `lifecycle.rs`, `config.rs`, and `request_context.rs`.
5. **No feature before its contract.** O does not start before P1/P2 + W3 +
   W7's backend contract; W13-W19 do not start before W7's trait is stable.
6. **Full parity is a release gate.** W20 must be green before 0.9.0; a
   capability cannot be silently deferred.
7. **Physical boundaries follow contract freeze.** Worker and codec crates
   are extracted at Phase 6 exit; `engine` follows H9-H11, and transports
   follow H8/P8. Extraction never starts inside an unfinished contract or a
   file listed under File serialization.
8. **Robustness before abstraction.** E1-E3 (cancellation, overload, panic)
   land before E4-E7; no new type or crate structure is added without a
   measured failure mode or a concrete consumer.

### Phase 0 — risk spike (1-2 days, not necessarily merged)

- W7 API spike: the `Backend` trait, an echo backend, `ScriptedBackend`/
  `FakeCore`, and one `unary_json` fixture from the parity suite.
- Exit: the trait compiles, one C1/C2 fixture passes, and the spike records any
  API adjustments (async `Send` spelling, associated-type ergonomics, callback
  object safety).
- Do not build production W7 beyond the spike until W2/W3/W6 land.

### Phase 1 — first mergeable PRs (parallel)

- H1: architecture gate baseline (module graph + allowlist + CI).
- W2: `WorkerLaunchSpec` + Python factory; unify initial spawn and respawn.
- Exit: the gate runs in CI; Python spawn/respawn uses one launch spec; no
  behavior change.

### Phase 2 — shared contracts (parallel)

- W3: `CapabilitySet` + handshake v2 types.
- P1 + P2: `InferEnvelope`/`InferOutput` + `ProtocolCodec` trait (one PR; they
  compile together).
- H2: move `AppState` out of `http`; H3: `InferenceDeps`, remove
  `ensemble -> http`.
- Exit: contracts compile; existing Python behavior and byte snapshots are
  unchanged; no feature code depends on an unlanded contract.

### Phase 3 — worker and foundation interfaces

- W1: `backend`/`BackendKind` config and discovery.
- W4: Python worker emits v2; core parses v2 and legacy v1 with a warning.
- W5: capability gating (load-time matrix, request-time `501`/`400`).
- W6: minimal workspace + `lite-server-worker-protocol`.
- H4: T1 cleanup (`ProtocolHint`); H5/H6: T2/T3 contexts; H7a: `RequestMeta`
  on HTTP unary.
- Exit: v2 handshake with a one-release v1 window; gating; minimal workspace;
  T2/T3 used on the HTTP unary path.

### Phase 4 — Rust core and protocol codecs

- Production W7 (unary), W8 (batch), W9 (stream), W10 (lifecycle parity).
- P3: Native codec + HTTP adapter; P4/P5: KServe request/response migration;
  P6: SSE codec.
- H7b-d: `RequestMeta` on HTTP stream/bidi/gRPC; H8a: `InferUseCase`.
- Exit: Rust unary/batch/stream plus lifecycle; native/KServe byte-identical;
  the use-case seam is in place.

### Phase 5 — full parity methods and adapters

- W13: bidi + decoupled; W14: continuous batching; W15: routes + `ctx.server`;
  W16: callbacks; W17: metrics; W19: sequence/tracing/error parity.
- P7: WS/h2 codecs; P8: gRPC adapter; P9: app-owned registry and route mounting.
- O1/O2: OpenAI capability flags + Chat IR/`ChatBackend`; W18 after O2.
- Exit: every Python method/feature has a Rust implementation; all transports
  route through the codec registry.

### Phase 6 — OpenAI and parity gate

- O3-O11: unary/streaming chat, tools, structured outputs, logprobs,
  completions/embeddings/models.
- P10/P11: codec error rendering + conformance.
- W20: full parity contract suite; W21: `on_file_changed` restart-only hook.
- H8b/c: SSE/WS `StreamUseCase`.
- Exit: `worker-parity.toml` complete; C0-C4 green; `openai-python` conformance
  passes for Python and Rust; error mappings frozen.

### Phase 6.5 — workspace extraction wave 0

- H13a: workspace metadata, short crate names, `[workspace.dependencies]`,
  `publish = false` for internal crates, public facades, semver check, and the
  `cargo-semver-checks`/`cargo-hack`/MSRV/`--locked` gates.
- H13b: split the worker runtime into `worker-protocol`, `worker-sdk`,
  `worker-backend`, and `worker-runtime`; split `runtime/dispatch.rs` by frame
  shape in the same wave.
- H13c: split the client-protocol module (`src/protocol`) into
  `client-protocol`, `codec-native`, `codec-kserve`, and `codec-openai`; move
  the IR, `ProtocolCodec`, `CodecRegistry`, and `CanonicalError` into the leaf
  `client-protocol` crate.
- H16: record the file-size ratchet baseline; no new file above 1000
  non-comment lines.
- E0 prep: lint baseline, nextest/insta/fuzz/mutants tooling, and the snapshot
  harness; no hot-file edits.
- Exit: the worker and codec crates compile with an acyclic graph;
  `lite_server::...` and published worker imports are unchanged; W20, C0-C4,
  and byte snapshots stay green; no source move happens before Phase 6 exits.

### Phase 7 — hardening and release

- H9-H12: ports, error boundaries, config resolver, testkit/module graph.
- H13d: extract `engine` after H9-H11 (application, ports, registry, queue,
  worker supervisor, ensemble, infrastructure, ZMQ).
- H15: extract `transport-http` and `transport-grpc` after H8b/c, P8, and the
  AdminUseCase extraction. H15 may slip to 0.9.x without blocking 0.9.0.
- E1-E3: cancellation safety and task ownership, overload protection, panic
  policy and lint baseline.
- E5-E7 low-risk parts: rustdoc contracts, snapshot harness, and tracing
  fields. E4-E7 complete in 0.9.x.
  **Update (2026-12-03):** Phase 7 carries E1-E5; E4/E5 are full gate work,
  not the earlier "low-risk parts". E6/E7 remain 0.9.x.
- W11/W12: scaffold, docs, public API/semver gate.
- O12/O13: auth/rate-limit/cancel consistency, helper deprecation + M12.
- Exit: W20 is the release gate; public crate API source-compatible; crate
  graph acyclic; file-size ratchet passes; E1-E3 closed; docs, migration, and
  benchmarks complete; 0.9.0 is releasable.

### Phase 8 — post-0.9.0

- H14: split `WorkerManager`, `InferenceQueue`, and the ZMQ actor; optional
  `engine` sub-crates.
- ONNX reference backend, external backend, `WorkerTransport`.

### Parallel tracks

| Track | Phase 0-1 | Phase 2 | Phase 3-4 | Phase 5 | Phase 6 | Phase 6.5 | Phase 7 |
|---|---|---|---|---|---|---|---|
| **W** | W7 spike; W2 | W3 | W1/W4/W5/W6; W7-W10 | W13-W19; W18 after O2 | W20/W21 | — | W11/W12 |
| **P** | — | P1+P2 | P3-P6 | P7-P9 | P10/P11 | — | — |
| **H** | H1 | H2/H3 | H4-H7a; H7b-d/H8a | H8a | H8b/c | H13a-c/H16 | H9-H12/H13d/H15 |
| **O** | — | — | — | O1/O2 | O3-O11 | — | O12/O13 |
| **E** | — | — | — | — | E0 prep | — | E1-E5 |

E4-E7 complete in 0.9.x; E8-E9 stay in 0.10. E1-E2 touch the same stream,
gRPC, queue, and worker files as the feature tracks and follow the file
serialization rules below.

**Update (2026-12-03):** the Phase 7 E row is E1-E5 (E4/E5 moved up from
0.9.x); E6/E7 remain 0.9.x; E8 is folded into H13a and E9/H14 are 0.10.

### File serialization

The work breakdown's list remains authoritative:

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

If a phase needs two of these files, land the smaller change first and keep the
second PR rebased; do not run both tracks on the same file concurrently.

The Phase 6.5 extraction slices are mechanical and must not touch any file in
this list before Phase 6 exits. If an extraction needs one, land the remaining
Phase 6 PR first.

### First PRs

1. **W7 API spike** — trait + echo + testkit + `unary_json` (branch/spike; not
   necessarily merged).
2. **H1** — architecture gate baseline.
3. **W2** — launch seam (the first low-risk, mergeable W PR).
4. **W3** — `CapabilitySet` + handshake v2 types.
5. **P1 + P2** — IR + `ProtocolCodec` trait.
6. **H2** — move `AppState` out of `http`.
7. **H3** — `InferenceDeps`, remove `ensemble -> http`.
8. **W1** — `backend` config and discovery.
9. **W4** — Python v2 + legacy v1 parsing.
10. **H4** — T1 cleanup (`ProtocolHint`).

This order puts the first *mergeable* PRs (H1, W2) before the heavier
foundation changes, while the W7 spike runs first as a risk probe.

### Phase 6.5 PRs

These land after Phase 6 exits and before H13d:

1. **H13a** — workspace metadata, short names, `[workspace.dependencies]`,
   `publish = false`, public facades, semver/feature-matrix/MSRV/`--locked`
   gates.
2. **H13b** — `worker-protocol`/`worker-sdk`/`worker-backend`/`worker-runtime`;
   split `runtime/dispatch.rs` by frame shape.
3. **H13c** — `client-protocol`/`codec-native`/`codec-kserve`/`codec-openai`;
   move the IR and canonical error types into the leaf `client-protocol`
   crate.
4. **H16** — file-size ratchet baseline and CI gate.

### Decision log

The order encodes the accepted decisions:

- Full Rust/Python method parity in 0.9.0; `on_file_changed` source reload is
  restart-only.
- Unknown config keys warn in 0.9.0 and error in 1.0.
- Legacy worker v1 handshake accepted for one release; v2 required in 0.10.
- `lite-server` is a public semver API; new worker crates are additive.
- `WorkerTransport` is deferred to 0.10; `InferenceQueue` keeps the concrete
  client as a gate exception.
- 0.8 HTTP/gRPC status/code mapping is frozen in 0.9.0.
- One `CapabilitySet`; pure `ProtocolCodec`. At the module level the IR lives
  in application; physically the IR, `ProtocolCodec`, `CodecRegistry`, and
  `CanonicalError` live in the leaf `client-protocol` crate that codecs and
  `engine` depend on.
- Physical extraction starts at Phase 6.5 and continues through 0.9.x; H14
  remains core-internal decomposition.
- E1-E3 (cancellation, overload, panic/lints) gate 0.9.0; E4-E7 complete in
  0.9.x; E8-E9 stay in 0.10. Robustness work is behavior-preserving and
  measured, not a rewrite. **Update (2026-12-03):** E4 (typed boundaries) and
  E5 (error/rustdoc contracts) also gate 0.9.0; E6/E7 are 0.9.x; E8 is folded
  into H13a and E9/H14 are 0.10.
- The E track uses nextest/insta/fuzz/mutants as CI signals; mutation testing
  runs in-diff on PRs and full only nightly, never as a per-commit gate.
- Internal crates use short, role-based names: `client-protocol`, `codec-*`,
  `engine`, `transport-*`, `worker-*`, `launcher-*`, `connector-external`, and
  `testkit`. Public facades keep the `lite-server-*` names where they have
  shipped. `core` and `http` are forbidden crate names (sysroot/external
  collisions).
- The engine-side worker port is `WorkerLauncher`; the adapters are
  `launcher-*`; the worker-side crate remains `worker-runtime`.
- Every Rust file stays at or below 1000 non-comment lines; existing offenders
  are a ratchet baseline with owner and expiry.

## Alternatives considered

**H-first (finish the hexagon before features).** Rejected: H is large but
behavior-preserving, and H1 is the only piece that needs to start early; H2/H3
can run in parallel. Starting H8 before T2/T3 would create rework, and the
highest-risk unknown (full-parity SDK) would stay undiscovered.

**P-first (protocol codec before the worker).** Rejected: P1/P2 are small and
can start in Phase 2, but P3+ migration is not the critical path; O depends on
the codec contract, and the worker trait is consumed by the registry. Starting
migration before W3 would rebase the same handlers twice.

**O-first.** Rejected: O depends on P1/P2 (Chat IR/codec), W3 (capability), and
the W7 backend contract (Rust ChatBackend). Starting O first guarantees rework.

**Keep the work breakdown's original first-six order.** Rejected as stale: it
predates the full-parity decision and the W7 trait spike. It remains the slice
catalogue, but the sequencing is owned by this note.

**Build production W7 directly, no spike.** Rejected: the trait API is the
highest-risk unknown; a 1-2 day spike is cheaper than rewriting W13-W19.

**Strict waterfall.** Rejected: the W/P/H/O tracks are independent after the
contracts land; parallelizing within phases is faster and keeps review capacity
balanced.

**All tracks in parallel from day one.** Rejected: contract ordering and shared
files make this a merge-conflict generator.

**Defer full parity to 0.10.** Rejected by the 0.9.0 scope decision; the larger
schedule and test matrix are accepted.

**Defer all physical extraction to H14/Phase 8.** Rejected: the worker SDK and
codec crates do not depend on H14. Waiting postpones the reuse goal and keeps
oversized worker and codec files through 0.9.

**Insert extraction in the middle of Phase 6.** Rejected: Phase 6 still owns
the hot files and W20. Extraction PRs would rebase against active feature work.

**Enforce the 1000-line cap immediately for every file.** Rejected: 26 existing
files fail today. A ratchet gives new code the hard rule without blocking the
release.

**Adopt every Rust engineering standard as a 0.9.0 gate.** Rejected: the
release would absorb a full quality program. E1-E3 are release-blocking;
E4-E9 are staged.

**Defer all robustness work to 0.10.** Rejected: cancellation leaks, unbounded
queues, and panic paths are production risks that the 0.9.0 hardening phase
should close.

**Run mutation and fuzz suites on every commit.** Rejected: slow and noisy as
a gate. Mutation runs in-diff on PRs and full nightly; fuzz keeps a corpus and
runs on a schedule.

**Keep the IR in application.** Rejected for the physical layout: codec crates
would then depend on `engine`. Move the IR into the leaf `client-protocol`
crate and update the [layered context and
seams](../architecture/2026-11-10-layered-request-context-and-seams.md) note in
the same change.

**Keep `protocol` + `worker-protocol` and `backend-*`.** Rejected: `protocol`
is ambiguous next to `worker-protocol`, and `backend-*` repeats the worker-side
`Backend` term for core-side process launchers. Use `client-protocol`,
`launcher-*`, and `connector-external`.

**Name the core crate `core` and the transports `http`/`grpc`.** Rejected: both
collide in consumers (the sysroot `::core` path and the external `http` crate).
Use `engine`, `transport-http`, and `transport-grpc`.

## Verification

- This note is the authoritative sequencing; the work breakdown remains the
  slice catalogue and file-conflict list.
- Phase 0 exits with a compiling trait spike and one C1/C2 fixture; Phase 1
  lands H1 and W2; no later phase starts before its contracts land.
- The first-PR list is followed unless the note is updated in the same change.
- No feature starts before its contract and capability gate; O and P3 do not
  start before P1/P2 + W3; W13-W19 do not start before W7's trait is stable.
- The file-conflict rules are followed; one live PR per shared file.
- Phase 6.5 exits with `worker-protocol`/`worker-sdk`/`worker-backend`/
  `worker-runtime` and `client-protocol`/`codec-native`/`codec-kserve`/
  `codec-openai`; the crate graph is acyclic. `client-protocol` and the codecs
  have no `axum`/`tonic`/`zmq`; `engine` has no `axum`/`tonic`; transports
  depend downward.
- Public `lite_server::...` paths and published worker imports still compile;
  internal crates are `publish = false`.
- H13d extracts `engine` only after H9-H11; H15 may slip to 0.9.x without
  blocking the release.
- E1-E3 are closed before 0.9.0: cancellation audit complete, every task owned,
  queues/channels bounded, boundary timeouts and load shedding in place, panic
  lints enforced, and panic containment at transport/worker/PyO3 boundaries.
- E4-E7 are tracked for 0.9.x and E8-E9 for 0.10; no E slice is silently
  dropped. E6/E7 add nextest, snapshots, fuzz, mutation, trybuild, span
  fields, traceparent propagation, and metric-cardinality checks.
  **Update (2026-12-03):** E4/E5 now gate 0.9.0; E6/E7 are 0.9.x; E8 is
  folded into H13a and E9/H14 are 0.10.
- The file-size gate fails a new file above 1000 non-comment lines, a baseline
  increase, and an expired baseline entry.
- W20 is green before 0.9.0: full parity matrix, C0-C4, no unregistered skips,
  only `file_changed_source_reload` as a behavioral exception.
- H14's `WorkerManager`/`InferenceQueue`/ZMQ decomposition, ONNX, the external
  backend, and `WorkerTransport` remain post-0.9. Physical crate extraction is
  not H14-only: Phase 6.5 and Phase 7 own the worker, codec, `engine`, and
  transport crates.
- `python tools/verify_agent_notes.py` passes.

## Consequences

- **Spike findings change the trait.** The W7 spike may reveal associated-type
  or async-`Send` problems. Mitigation: update the [trait
  surface](../architecture/2026-11-10-rust-worker-sdk-trait-surface.md) before
  Phase 5; the spike is explicitly a risk probe, not a production commitment.
- **Full-parity schedule.** W13-W19 are now 0.9.0 work. Mitigation: run them in
  parallel after W7; W20 is the release gate; a slipping capability needs an
  explicit scope decision, not a silent deferral.
- **Parallel-track drift.** W/P/H/O can diverge in naming and contracts.
  Mitigation: contract-first phases, one `CapabilitySet`, one IR, and a weekly
  cross-track check of the mapping table.
- **Mechanical-refactor conflicts.** H2/H3 touch many imports. Mitigation: land
  them early, in separate mechanical commits, and rebase feature branches.
- **CI cost.** C4 parity boots both runtimes. Mitigation: nightly/release C4,
  fast C0-C2 in PR CI, and sharded fixtures.
- **Review capacity.** Several phases have parallel PRs. Mitigation: phase exit
  criteria, small slices, and one live PR per shared file.
- **Extraction competes with release hardening.** Mitigation: Phase 6.5 is
  limited to worker and codec crates; `engine`/transport extraction can slip to
  0.9.x; H14 stays post-0.9.
- **Hot-file conflicts during extraction.** Mitigation: no `src/` moves before
  Phase 6 exits; land the remaining Phase 6 PR first if an extraction needs a
  serialized file.
- **Public API drift from renaming.** Mitigation: keep `lite-server` and any
  published worker crate as facades; re-export internal crates; keep the semver
  gate.
- **File-size ratchet noise.** Mitigation: baseline per file with owner and
  expiry; report production and test counts separately for planning, but
  enforce the limit on the whole file; burn down during extraction.
- **Build-time illusion.** Release uses `lto = true` and `codegen-units = 1`,
  so a crate split may not speed release builds. Mitigation: measure debug
  incremental and release separately; stop a wave that regresses.
- **Crate-name collisions.** Mitigation: `core` and `http` are forbidden; use
  `engine`, `transport-http`, and `transport-grpc`.
- **Worker SDK rename breakage.** Mitigation: if the crate has shipped, keep a
  facade and deprecate over one release; otherwise rename in Phase 6.5.
- **Extraction before ports stabilize.** Mitigation: H9-H11 gate H13d; do not
  extract `engine` while the concrete queue and worker types still move.
- **Engineering-standards scope creep.** E1-E9 can absorb the release.
  Mitigation: only E1-E3 gate 0.9.0; E4-E7 are 0.9.x; E8-E9 are 0.10.
  **Update (2026-12-03):** E1-E5 gate 0.9.0; E6/E7 are 0.9.x; E8 is folded
  and E9/H14 are 0.10.
- **Cancellation audit churn.** Many `select!` sites change mechanically.
  Mitigation: behavior-preserving commits, testkit fakes, and a checklist
  rather than a rewrite.
- **Tool flakiness and CI cost.** nextest, fuzz, and mutants can be slow or
  noisy. Mitigation: nextest profiles, fuzz corpus caching, mutants in-diff on
  PRs and full nightly.
- **Typed-boundary and observability churn.** Newtypes, `non_exhaustive`,
  spans, and metric contracts can break public APIs or add overhead.
  Mitigation: facade re-exports, semver checks, sampling, and cardinality
  review.
- **Performance regression.** Cancellation tokens, bounds, and tracing add
  work to the hot path. Mitigation: benchmark before/after and stop a change
  that regresses.
- **Spec drift.** The actual order may change under review or feature pressure.
  Mitigation: update this note in the same PR that changes the order; do not
  leave the work breakdown and this note disagreeing.

## Implementation notes

The phase order held, with two pieces landing earlier than this sequence
planned: the queue's `Arc<dyn WorkerTransport>` migration (2623d28) and most
of the H14 `InferenceQueue` decomposition (26f5731, 06e57d7, fb0bc3c,
3e37b5b, c097ef2, 59fb058) shipped inside 0.9.0; only the
`WorkerManager`/ZMQ-actor split remains for 0.10. The full list of divergences
is recorded in [the work
breakdown](2026-11-10-0-9-0-work-breakdown.md).

- **2026-12-03 re-scope.** E4 (typed boundaries) and E5 (error/rustdoc
  contracts) moved from 0.9.x into Phase 7/0.9.0; E6/E7 remain 0.9.x, E8 stays
  folded into H13a, and E9/H14 are 0.10. Designs: [the typed-boundary
  note](../../implemented/architecture/2026-12-03-typed-boundary-ids-and-sealed-ports.md)
  and [the error-contract
  note](../../implemented/process/2026-12-03-error-and-rustdoc-contracts.md); the
  read-only Triton gap assessment is [the parity
  report](../../proposed/feature/2026-12-03-triton-parity-gap-assessment.md).
