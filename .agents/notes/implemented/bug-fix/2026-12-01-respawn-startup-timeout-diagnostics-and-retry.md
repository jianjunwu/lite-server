# Agent Note: Respawn startup-timeout diagnostics and bounded self-heal

Status: implemented

## Problem

A production log showed a rolling-recycle respawn failing with the bare
`worker startup timeout` after 60s, followed by `model_not_ready` on every
request. Two independent defects made that failure worse than it should be:

1. **The replacement's startup output was discarded.** Worker stderr is not
   streamed to the server log until the ready handshake succeeds, and the
   timeout path returned without draining it. The operator could not tell
   whether the replacement was still importing, loading weights, or blocked on
   an external dependency — the only trace was the timeout itself.
2. **A failed respawn permanently stranded the slot.** Once the respawn
   fails, the slot has no process. With the default
   `health_check_kill_threshold = 0` the health checker only ejects, and a slot
   that never takes traffic never reaches a `max_requests` recycle again, so
   nothing re-spawns it until an operator reloads the model. One environmental
   hiccup (load spike, slow network disk) cost the slot for good.

The whole-model outage that prompted the investigation is already fixed on
`main` by the readiness split (one tripped worker now yields `Impaired`, not
`Degraded`); the two gaps above are what remained.

## Decision

**Timeout diagnostics.** On `startup_timeout`, kill the replacement first (so
its stderr pipe reaches EOF instead of waiting out the drain deadline), retain
the bounded stderr tail with the existing `drain_worker_stderr`, and attach it
— plus any partial ready line — to the `InferenceTimeout` error.
Implementation: `startup_timeout_message` and the timeout branch of
`respawn_worker_inner` in [process.rs](../../../../crates/engine/src/worker/process.rs).

**Bounded self-heal.** A failed respawn on the serial listener schedules up to
`respawn_max_retries` retries (a per-model config field, default 2, `0`
disables), with the delay doubling from a 2s base (50ms under `cfg(test)`),
from a detached task so the global listener is never blocked. Only transient
errors are retried — `InferenceTimeout`, `WorkerCrashed`, `Io`, `Python`;
`ModelNotFound`, `Config`, and `Internal` (stale signal, handshake corruption)
are deterministic and end the streak. A retry is skipped when the slot
regained a live process, the version was unloaded, or the server is shutting
down. Retries are re-sent as non-graceful signals, so the recycling-claim
guard applies. Retry bookkeeping lives in `WorkerManager` (keyed by model,
version, worker id), keeping the public `RespawnSignal` shape stable; it is
cleared on a successful respawn and on version teardown. The count is
plumbed through `model_defaults` / `--respawn-max-retries` like the other
worker-resilience tunables.

The retry behavior is user-visible and documented next to `startup_timeout` in
[configuration.md](../../../../docs/configuration.md).

## Alternatives considered

**Retry inline inside `respawn_worker_inner`.** Simpler (no detached task,
no bookkeeping map), but each failed attempt already costs up to
`startup_timeout`; retrying inline would hold the global serial respawn
listener for minutes and delay crash recovery for every other model. The
existing re-warm code deliberately goes background for the same reason.

**Add an `attempt` field to the public `RespawnSignal`.** Would avoid the
separate map, but `RespawnSignal` is a public struct with public fields, so
that is a semver-visible API change for internal bookkeeping. The map keeps
the wire/API surface untouched.

**Hard-code the retry count.** Rejected in review: operators need to tune the
budget per model (a model whose cold start is close to `startup_timeout` may
want more attempts; a model that must fail fast wants `0`). The count is
therefore a `ModelConfig` field with `model_defaults` and CLI plumbing; the
delay policy stays fixed at a doubling 2s base, and is only revisited if a
real need appears.

**Only raise `startup_timeout`.** Addresses slow-but-successful starts but does
nothing for a genuinely failed replacement, and leaves the diagnostics gap
(the operator would just wait longer for the same opaque error).

## Consequences

- A stuck replacement is now diagnosable from the failure log line itself;
  the `worker startup timeout` error carries the stderr tail and a bounded
  partial stdout fragment.
- Transient failures recover without operator action; persistent ones still
  surface, now after a bounded extra window (`(1 + respawn_max_retries) ×
  startup_timeout` plus ≤6s of backoff at the default of 2) and with a
  `Respawn retry budget exhausted; slot stays out of rotation` error.
- Each retry attempt counts in `WORKER_RESPAWN_FAILURES_TOTAL`, so a broken
  model is visible in metrics rather than hidden by retries.
- A retry can still race a recovery won by another signal between the
  live-process check and the re-send; the narrow window costs at most one
  extra restart and always converges.

## Verification

Unit tests in `crates/engine/src/worker/process.rs`:

- `startup_timeout_surfaces_replacement_stderr` — the hung replacement's
  stderr marker must appear in the timeout error.
- `failed_respawn_is_retried_up_to_the_budget` — the listener retries a
  failing replacement exactly `1 + respawn_max_retries` times, then stops.
- `respawn_retry_policy_is_bounded_and_skips_permanent_errors` — retryable vs
  permanent error classification, the budget cap, and `0` disabling retries.
- Config tests cover the default (`2`), YAML parsing (`0` disables), and
  `model_defaults` application.
