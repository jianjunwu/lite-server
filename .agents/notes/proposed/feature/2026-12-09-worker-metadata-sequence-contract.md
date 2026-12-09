# Agent Note: Worker metadata callback and sequence lifecycle contract

Status: proposed

## Problem

Two Triton-facing capabilities both bottom out in the same place — the worker
wire contract — and both are currently partial:

- **Model metadata.** `GET /v2/models/{m}[/versions/{v}]` returns empty
  inputs/outputs because no worker metadata callback exists and the core
  cannot know a Python model's tensor schema on its own. The gap
  assessment in
  [the Triton parity gap assessment](../../implemented/feature/2026-12-03-triton-parity-gap-assessment.md)
  classifies this as partial with a document-only disposition today.
- **Sequence lifecycle.** Triton's sequence batching carries
  `sequence_start`/`sequence_end` per request and runs a per-sequence state
  machine in the backend. lite-server carries only a `sequence_id` routing-
  affinity hint (`crates/engine/src/domain/hints.rs`); a worker never learns
  that a sequence opened or closed, so stateful models (streaming ASR,
  session-carrying LLM frontends) cannot manage per-sequence state.

The joint evaluation matters because both features extend the same handshake
and request path: designing a metadata callback without considering how
sequence lifecycle events will also ride the worker protocol invites two
incompatible extensions of one contract.

This note is a proposal for evaluation only; no implementation is scheduled.

## Proposal

If approved, evaluate the two capabilities as one worker-protocol design
exercise:

- **Metadata callback.** A worker capability declaring inputs/outputs (names,
  datatypes, shapes) at handshake or on demand, surfaced through the existing
  model-metadata endpoint. The evaluation must decide push-at-handshake versus
  pull-on-request, caching, and behavior for workers that do not implement it
  (today's empty lists remain the fallback).
- **Sequence lifecycle.** Optional `sequence_start`/`sequence_end` flags on
  the request path, surfaced to the worker through the callback/context
  mechanism established in
  [the worker callback and sequence context note](../../implemented/feature/2026-12-05-rust-worker-cb-sequence-context.md).
  The evaluation must decide whether the core enforces lifecycle invariants
  (no request after `end`, no reuse of a closed id) or merely forwards them,
  and how lifecycle interacts with affinity routing when the pinned worker
  changes.
- Either feature, if adopted, touches the full parity set in one change per
  the repository invariant: `crates/worker-protocol` (handshake/capabilities),
  `crates/engine/src/worker/protocol.rs`, `crates/worker-runtime`,
  `src/proto/liteserver.proto` and the regenerated pb2, and
  `python/lite_server/worker/` — with the contract test suite
  (`crates/testkit`) extended so Python and Rust workers stay in lockstep.
- Only after both evaluations conclude does the HTTP surface change:
  populated metadata is already conformant, and `sequence_start`/`sequence_end`
  request parameters would join the KServe parameters surface (see
  [the scheduling parameters note](../../implemented/feature/2026-12-09-kserve-scheduling-parameters.md))
  with a `sequence` extension claim only when the semantics actually exist.

## Alternatives considered

**Ship metadata and sequence support independently.** Rejected as the default:
two separate extensions of the worker handshake risk conflicting capability
negotiation and double the parity-test churn; evaluating them together is
cheaper than reconciling them later. If the evaluations conclude on very
different timelines, independent shipment becomes acceptable and this note
should be updated.

**Infer metadata by inspecting the model at load time in Python.** Rejected:
the core deliberately does not introspect user model objects, and schema-by-
convention breaks for dynamic shapes; an explicit callback is the honest
contract.

**Implement sequence lifecycle purely in the core (sticky routing only).**
Rejected as already-insufficient: affinity routing without start/end events is
today's state, and it leaves stateful workers unable to free per-sequence
resources — the lifecycle events are the actual feature.

## Acceptance criteria

- A written evaluation for each capability covering the wire shape, the
  capability-negotiation story, backward compatibility with workers that do
  not implement it, and the parity-test impact.
- An explicit joint decision: adopt both, adopt one, adopt neither — with the
  reasoning recorded in this note's eventual implemented or rejected form.
- If adopted, the implementation plan names the full parity file set and the
  contract-suite additions before any code lands.
- No `/v2` extension claim (`sequence`) is added before the semantics exist.

## Risks

- **Protocol-version skew.** Extending the handshake must keep older workers
  functional; capability negotiation, not protocol bumps, is the compatibility
  mechanism, and the evaluation must prove mixed-version fleets still boot.
- **Lifecycle enforcement complexity.** Core-enforced sequence invariants add
  a state machine to the hot path; forwarding-only is simpler but pushes
  correctness onto model authors. This is the central trade-off of the
  evaluation.
- **False metadata confidence.** Worker-declared schemas can drift from what
  the model actually accepts; the metadata is descriptive, not a validation
  contract, and the docs must say so.
