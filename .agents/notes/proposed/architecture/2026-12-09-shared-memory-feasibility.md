# Agent Note: Shared memory transport feasibility assessment

Status: proposed

## Problem

Triton offers system (CPU) shared memory and CUDA shared memory as a
request/response transport: clients register memory regions and inference
inputs/outputs reference them instead of traveling through the request body,
eliminating a serialization and copy round-trip for large tensors. The gap
assessment in
[the Triton parity gap assessment](../../implemented/feature/2026-12-03-triton-parity-gap-assessment.md)
recorded all six shared-memory RPCs and their HTTP routes as a **non-goal**,
with no lite-server-side analysis behind that classification beyond "large
severity, intentional deviation".

This note proposes re-examining that non-goal. It is not a reversal: the
prior classification stands unless this assessment produces evidence against
it, and nothing in the current work changes the protocol, the worker wire
contract, or any `/v2` surface.

## Proposal

If approved, produce a staged feasibility assessment:

- **Stage one, CPU shared memory.** Evaluate POSIX shared-memory transport
  between the Rust core and Python workers for large tensor payloads: what the
  copy/serialization cost on today's IPC path actually is (measurement first),
  whether shared memory removes it, what the lifecycle and cleanup story is
  (orphaned segments after worker crash), and how it interacts with the worker
  protocol's existing framing.
- **Stage two, CUDA shared memory.** Only if stage one is positive: evaluate
  CUDA IPC handles between clients, the core, and GPU-resident workers,
  including the security boundary (which processes may open which handles)
  and the operational complexity for model authors.
- **Client-facing surface.** Separately assess whether the Triton HTTP/gRPC
  shared-memory registration endpoints make sense at all for lite-server's
  client model, given that lite-server's primary hop cost is core-to-worker,
  not client-to-core.
- **Recommendation.** Adopt in stages, adopt core-internal only (no client
  surface), or uphold the non-goal with the measured evidence attached —
  each outcome recorded durably so the question stops recurring.

## Alternatives considered

**Keep the non-goal without re-examination.** Rejected: the original
classification was made for scope control during the parity audit, not from a
cost analysis; large-tensor workloads (vision, audio, embeddings) are common
enough that the copy-cost question deserves one measured answer.

**Implement the full Triton shared-memory surface now.** Rejected before
assessment: it spans client endpoints, core transport, and worker protocol —
three parity-sensitive layers — and the benchmark evidence for where the time
actually goes does not exist yet.

**Skip shared memory and optimize serialization instead.** Not rejected, but
subordinated: faster serialization (zero-copy codecs, shared buffers within a
process) may capture most of the win with none of the lifecycle complexity;
the assessment must compare the two honestly rather than assuming shared
memory is the only lever.

## Acceptance criteria

- A written assessment with measured numbers for the current core-to-worker
  IPC cost on representative tensor sizes, so the potential win is quantified
  rather than assumed.
- Stage one concludes with adopt/reject reasoning covering lifecycle, crash
  cleanup, and protocol impact; stage two is explicitly gated on stage one.
- The client-facing endpoint question is answered separately from the
  core-internal transport question, since they have different cost/benefit.
- The final disposition either updates the gap assessment's non-goal row with
  evidence or records a reasoned continuation of the non-goal.
- No protocol, worker-contract, or endpoint changes ship as part of this
  assessment.

## Risks

- **Complexity magnet.** Shared memory introduces lifecycle, permissions, and
  crash-recovery problems that serialization never has; a positive verdict
  must be strong enough to justify owning those problems permanently.
- **Cross-platform divergence.** POSIX shared memory behaves differently on
  Linux and macOS and poorly on Windows; the assessment must state the
  platform matrix, and the worker cross-platform parity commitments constrain
  any design.
- **Premature reversal optics.** Re-examining a recorded non-goal can read as
  indecision; the framing here — scope-control classification revisited with
  measurements — should be preserved in whatever the assessment concludes.
- **Security surface.** CUDA IPC handles and shared segments widen the
  process-trust boundary; the assessment must treat the security model as a
  first-class section, not an afterthought.
