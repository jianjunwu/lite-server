# Agent Note: 0.9.0 implementation order

Status: proposed

## Problem

Seven proposals now define the 0.9.0 scope: the [layered context and
seams](../architecture/2026-11-10-layered-request-context-and-seams.md), the
[worker backend contract](../architecture/2026-11-10-pluggable-worker-backend-contract.md),
the [protocol codec IR](../architecture/2026-11-10-protocol-adapter-ir.md), the
[OpenAI surface](../feature/2026-11-10-openai-first-class.md), the [work
breakdown](2026-11-10-0-9-0-work-breakdown.md), the [Rust worker SDK trait
surface](../architecture/2026-11-10-rust-worker-sdk-trait-surface.md), and the
[worker parity contract suite](../../implemented/testing/2026-11-10-worker-parity-contract-suite.md).

The work breakdown catalogues slices, but its "first six PRs" predates two
decisions that changed the critical path:

1. Rust/Python **full parity is now a 0.9.0 requirement**, not a later additive
   fill. The highest-risk unknown is the SDK trait surface (associated types,
   async/Send spelling, callback object safety); starting W13-W19 before
   validating it invites a rewrite.
2. The [trait surface](../architecture/2026-11-10-rust-worker-sdk-trait-surface.md)
   and [parity suite](../../implemented/testing/2026-11-10-worker-parity-contract-suite.md)
   now exist and must be validated before they become the contract for P, O,
   and W20.

There is no authoritative sequencing across the four tracks. Starting O before
the IR/capability contracts, or H8 use-case extraction before T2/T3 contexts,
would create rework and merge conflicts.

## Proposal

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

### Phase 7 — hardening and release

- H9-H13: ports, error boundaries, config resolver, testkit/module graph,
  public API/workspace prep.
- W11/W12: scaffold, docs, public API/semver gate.
- O12/O13: auth/rate-limit/cancel consistency, helper deprecation + M12.
- Exit: W20 is the release gate; public crate API source-compatible; docs,
  migration, and benchmarks complete; 0.9.0 is releasable.

### Phase 8 — post-0.9.0

- H14: split `WorkerManager`, `InferenceQueue`, the ZMQ actor, full physical
  crate extraction.
- ONNX reference backend, external backend, `WorkerTransport`.

### Parallel tracks

| Track | Phase 0-1 | Phase 2 | Phase 3-4 | Phase 5 | Phase 6-7 |
|---|---|---|---|---|---|
| **W** | W7 spike; W2 | W3 | W1/W4/W5/W6; W7-W10 | W13-W19; W18 after O2 | W20/W21; W11/W12 |
| **P** | — | P1+P2 | P3-P6 | P7-P9 | P10/P11 |
| **H** | H1 | H2/H3 | H4-H7a; H7b-d/H8a | H8b/c | H9-H13 |
| **O** | — | — | O1/O2 | O3-O11 (after P/W contracts) | O12/O13 |

### File serialization

The work breakdown's list remains authoritative:

- `src/http/handlers/inference.rs`: H5, H7a, H8a, P3, P8.
- `src/http/handlers/stream.rs`: H7b, H8b, P6, P7a, O4.
- `src/worker/lifecycle.rs`: W2, W3, W4, W10.
- `src/config.rs`: W1, H11.
- `src/request_context.rs`: H4.
- `src/transport/mod.rs`: post-0.9 only (`WorkerTransport` deferral).

If a phase needs two of these files, land the smaller change first and keep the
second PR rebased; do not run both tracks on the same file concurrently.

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
- One `CapabilitySet`; pure `ProtocolCodec`; IR in application; the worker wire
  crate is `lite-server-worker-protocol`, the client codec crate is
  `client-protocol`.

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

## Acceptance criteria

- This note is the authoritative sequencing; the work breakdown remains the
  slice catalogue and file-conflict list.
- Phase 0 exits with a compiling trait spike and one C1/C2 fixture; Phase 1
  lands H1 and W2; no later phase starts before its contracts land.
- The first-PR list is followed unless the note is updated in the same change.
- No feature starts before its contract and capability gate; O and P3 do not
  start before P1/P2 + W3; W13-W19 do not start before W7's trait is stable.
- The file-conflict rules are followed; one live PR per shared file.
- W20 is green before 0.9.0: full parity matrix, C0-C4, no unregistered skips,
  only `file_changed_source_reload` as a behavioral exception.
- Post-0.9 items (H14, ONNX, external backend, `WorkerTransport`) are not pulled
  into the 0.9 phases.
- `python tools/verify_agent_notes.py` passes.

## Risks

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
- **Spec drift.** The actual order may change under review or feature pressure.
  Mitigation: update this note in the same PR that changes the order; do not
  leave the work breakdown and this note disagreeing.
