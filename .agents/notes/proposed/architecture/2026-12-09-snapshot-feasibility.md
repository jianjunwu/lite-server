# Agent Note: Snapshot capability feasibility assessment

Status: proposed

## Problem

"Snapshot" in the Triton ecosystem refers to capturing a server's loaded-model
state so another instance can start serving it quickly — and in current Triton
documentation this is largely an external capability built on Dynamo and
Kubernetes orchestration rather than a self-contained `tritonserver` feature.
lite-server has model loading, hot reload, and version management, but no
record of whether a snapshot-style capability — fast cold start from a
captured state, or state handoff between instances — is applicable to its
architecture, and the topic resurfaces whenever fast-scaling deployments come
up.

This note proposes an applicability and interface assessment only. It does not
commit to replicating Triton's external Dynamo/Kubernetes machinery, and it
does not schedule any implementation.

## Proposal

If approved, produce a written assessment covering:

- **What Triton actually offers.** A precise account, pinned to a Triton and
  Dynamo version, of what the snapshot capability does, which parts live in
  the server versus the orchestration layer, and which parts have no meaning
  outside Kubernetes.
- **Applicability to lite-server.** Whether the problem the capability solves
  (fast cold start, pre-warmed scale-out) exists in lite-server's target
  deployments, given its existing mechanisms (model repository on disk,
  `.lma` artifacts, worker pre-warming via warmup requests).
- **Interface sketch, not design.** If applicability is positive: the seams a
  snapshot facility would touch — registry state capture, worker spawn
  bypassing re-initialization, artifact formats — stated as questions a future
  proposal must answer, not as a design.
- **Recommendation.** Pursue as a lite-server-native capability, treat as
  deployment-layer tooling outside this repository, or record as a non-goal —
  with reasoning durable enough to stop re-litigating.

## Alternatives considered

**Build Triton-style snapshot support now.** Rejected before assessment: the
Triton capability is entangled with an external orchestration stack; importing
it wholesale would drag deployment-layer concerns into the server without
evidence that lite-server deployments need them.

**Dismiss it as out of scope without analysis.** Rejected: fast cold start is
a real operational need in autoscaling inference, and a reasoned non-goal is
more durable than an unexplained omission — it tells the next person what was
weighed and why it lost.

**Implement only artifact-level snapshotting (serialize loaded weights).**
Rejected as a premature commitment: it presumes the bottleneck is weight
loading, when it may be worker startup, warmup inference, or dependency
import; the assessment must locate the actual cold-start cost first.

## Acceptance criteria

- A written assessment pinned to specific Triton/Dynamo versions explains what
  the external capability does and which parts are orchestration-only.
- The assessment identifies where lite-server cold-start time actually goes
  (worker spawn, model load, warmup) from measurement or existing evidence.
- The recommendation is one of: native capability (with a follow-up proposal),
  deployment-layer tooling (with the boundary documented), or non-goal (with
  re-examination conditions).
- No code, config, or protocol surface changes as part of this assessment.

## Risks

- **Chasing an external moving target.** Dynamo and Triton's integration
  evolve quickly; pinning versions and recording re-examination conditions is
  the mitigation.
- **Conflating layers.** A "snapshot" that belongs in deployment tooling could
  pressure the server to absorb orchestration concerns; the assessment's
  boundary recommendation is the guard.
- **Assessment without teeth.** If the write-up stays abstract it will not
  prevent re-litigation; the acceptance criteria require the cold-start cost
  breakdown that makes the recommendation checkable.
