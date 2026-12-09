# Agent Note: Response cache feasibility

Status: proposed

## Problem

Triton offers a response cache: repeated identical inference requests for a
model can be answered from a cache instead of re-running the backend. For
expensive models with repetitive query traffic this is a large, cheap win, and
its absence is part of the Triton parity gap recorded in
[the Triton parity gap assessment](../../implemented/feature/2026-12-03-triton-parity-gap-assessment.md).
lite-server has no caching layer anywhere on the inference path today, so
every request pays the full queue-plus-worker cost even when the answer is
deterministic and already computed.

This note is a proposal for evaluation only; nothing is scheduled or
committed.

## Proposal

If approved, evaluate and then, only on a positive verdict, implement a
per-model opt-in response cache:

- **Enablement.** Off by default; enabled per model through model config
  (`config.yaml`) so a model author explicitly asserts their inference is
  deterministic and cacheable. No global on-switch.
- **Key.** Model name + version + a content hash over the canonical request
  payload (post-codec bytes and relevant parameters). Version is in the key so
  an active-version switch invalidates naturally.
- **Placement.** In the engine in front of the inference queue, so a hit skips
  queueing and worker dispatch entirely. Rust owns the cache; Python workers
  never see it.
- **Bounds.** Bounded capacity with eviction (LRU or similar), per-model byte
  budgets, and no caching of streaming responses, error responses, or
  sequence-affine requests.
- **Observability.** Hit/miss counters per model; the model statistics surface
  (see [the model statistics note](../../implemented/feature/2026-12-09-triton-model-statistics.md))
  gains honest `cache_hit`/`cache_miss` values only when the cache ships —
  until then those fields stay documented as unobserved.
- **Invalidation.** Version unload purges that version's entries; there is no
  TTL-based freshness promise beyond capacity eviction, because inference
  results are keyed by content, not time.

The evaluation phase must first answer whether real workloads have enough
exact-duplicate traffic to justify the memory, and whether hashing large
binary payloads costs more than the cache saves.

## Alternatives considered

**Cache in the Python worker.** Rejected: a per-worker cache fragments
capacity across workers, misses the queue-skipping benefit, and violates the
Rust-owns-I/O boundary; hits would still pay dispatch cost.

**Cache at the HTTP edge (reverse-proxy semantics).** Rejected: generic HTTP
caching cannot see model versions, worker state, or invalidation events, and
would cache by URL rather than by request content — wrong key, wrong
invalidation.

**Always-on cache with a global switch.** Rejected: caching a
non-deterministic model (sampling, time-dependent behavior) silently changes
model semantics; opt-in per model makes the determinism assertion the model
author's explicit choice.

## Acceptance criteria

- A feasibility write-up quantifies duplicate-request rates and hash cost on
  at least one realistic workload before any code lands.
- If implemented: a repeated identical unary request returns a byte-identical
  response without a worker dispatch, proven by worker-call counting.
- Cache hits never occur across versions, across models, for streaming
  requests, or for error responses.
- Capacity bounds hold under adversarial unique-input load (no unbounded
  growth), and version unload purges entries.
- Hit/miss metrics are exported and the statistics fields reflect reality
  only when the cache exists.
- A model without the opt-in sees zero behavioral change.

## Risks

- **Stale-by-design results.** A model author who enables caching on a
  non-deterministic model changes its observable behavior; the opt-in and
  docs must make that consequence explicit.
- **Memory pressure.** Cached tensors can be large; per-model budgets and a
  global cap are mandatory, and eviction storms under unique traffic are the
  failure mode to test.
- **Hash cost exceeding benefit.** Hashing megabyte-scale binary payloads on
  every request could cost more than a cache hit saves for some models;
  the evaluation gate exists precisely to catch this before commitment.
- **Key-completeness bugs.** Omitting a semantically relevant field (a
  parameter, a codec variant) from the key returns wrong answers; the key
  definition must enumerate what is hashed and the tests must cover each
  field.
