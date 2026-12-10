# Agent Note: Dynamic batching parity evaluation

Status: rejected — no concrete Triton migration requirement justifies a standalone scheduler parity evaluation

## Problem

Triton's dynamic batcher coalesces concurrent requests into one backend
execution under a per-model policy: `max_batch_size`,
`preferred_batch_size`, `max_queue_delay_microseconds`, queue-policy options
(`MAX_UTILIZATION`, `GUARANTEED_SUCCESS`), and priority-level-aware batching.
lite-server has an inference queue and batch execution in the engine
(`crates/engine/src/`), but its coalescing policy, tunables, and guarantees
differ, and there is no single record of how far the two systems are apart or
whether closing the distance is worth it. The gap assessment in
[the Triton parity gap assessment](../../implemented/feature/2026-12-03-triton-parity-gap-assessment.md)
deliberately did not score the scheduler internals; this note scopes that
evaluation.

This is an architecture evaluation proposal only; no scheduler changes are
scheduled.

## Proposal

If approved, produce a written comparison and a go/no-go recommendation
covering:

- **Vocabulary mapping.** Which Triton dynamic-batching concepts already exist
  in lite-server's queue (max batch size, queue delay, priority interaction)
  under what names and defaults, and which have no counterpart.
- **Semantic gaps.** Whether the queue honors a strict latency bound
  (`max_queue_delay_microseconds` semantics), how batch formation interacts
  with the priority rules from
  [the scheduling parameters note](../../implemented/feature/2026-12-09-kserve-scheduling-parameters.md),
  and what happens at batch-size boundaries under mixed-version traffic.
- **Guarantee gaps.** Whether anything like `GUARANTEED_SUCCESS` (never
  reject a request the scheduler accepted) maps onto lite-server's admission
  tiers and backpressure, or whether rejection-under-load is a deliberate
  design difference.
- **Cost of parity.** For each gap: the scheduler change, the config surface,
  the benchmark evidence needed, and the regression risk to the existing
  queue-ordering tests.
- **Recommendation.** Adopt specific alignments, document intentional
  differences, or both — with the reasoning recorded durably.

## Alternatives considered

**Implement Triton's batcher wholesale.** Rejected before evaluation:
rebuilding the scheduler around Triton's policy vocabulary would discard
lite-server's admission-tier and priority-clamp design, which encodes its own
anti-starvation decisions; alignment must be argued gap by gap, not imported.

**Declare the queues equivalent and document nothing.** Rejected: operators
porting Triton tuning (`max_queue_delay_microseconds` especially) will set
knobs that do not exist or behave differently; an explicit comparison is the
cheapest way to prevent silent misconfiguration.

**Expose every Triton tunable as pass-through config.** Rejected as a
reflex: adding config keys that the scheduler does not truly honor would be
worse than missing keys; each adopted tunable needs implemented semantics and
tests.

## Acceptance criteria

- A written comparison names, for every Triton dynamic-batching tunable and
  guarantee, the lite-server counterpart, the semantic difference, and the
  disposition (align / document as intentional / defer).
- The queue-delay and priority-interaction sections are backed by measurements
  from the existing benchmark tooling, not only code reading.
- The recommendation states explicitly which differences are intentional and
  why, so future "why doesn't this knob exist" questions have a durable answer.
- No scheduler code, config key, or `/v2` extension claim changes as part of
  this evaluation itself.

## Risks

- **Benchmark validity.** Scheduler comparisons are load-shape sensitive;
  conclusions drawn from one synthetic workload may not transfer. The
  evaluation must state its workload assumptions.
- **Parity pressure.** A written list of gaps creates pressure to close all of
  them; the disposition column exists to make "deliberately different" a
  first-class outcome.
- **Moving reference.** Triton's scheduler evolves; the comparison pins a
  Triton version the same way the gap assessment does, and re-audit is
  required when the reference moves.
