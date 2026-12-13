# Agent Note: Default crash recovery and event-driven worker status

Status: implemented

## Problem

A worker that exits unexpectedly was marked dead and routed around but never
replaced unless an operator enabled `health_check_kill_threshold` or a rolling
`max_requests` recycle fired. OOM kills are routine for model workers, so the
default posture turned one transient fault into a permanently degraded model:
a single-worker version answered `503 NoLiveWorkers` until a manual reload.
The crash handler also did not reconcile the version status, so `/readyz` and
gRPC health could keep reporting `Ready` until the status coordinator ticked,
or forever when `health_check_interval` was 0. `MAX_CONSECUTIVE_KILLS` stopped
health-kill escalation permanently, and exits during an intentional drain were
counted as crashes.

## Decision

An unexpected worker exit now recovers the slot by default instead of leaving
the version permanently degraded.

- **Trigger.** `spawn_worker_monitor` classifies a non-zero exit outside a
  drain as `Crash`; `crash_exit_handler_with_grace` fails in-flight requests,
  marks the slot dead, flips the registry entry to `Stopped`, refreshes the
  version status, and enqueues a `RespawnSignal { reason: "crash" }`.
  Non-zero exits observed while draining classify as `Killed`, so crash
  metrics and `on_error` hooks stay quiet during intentional teardown.
- **Backoff.** The serial respawn listener schedules the first crash signal
  behind a per-slot delay: `initial × 2^(attempt−1)` capped at `max_delay`,
  with deterministic jitter derived from (model, version, worker, attempt).
  After `max_fast_attempts` the slot uses `slow_delay` and keeps retrying.
  A crash-free `reset_secs` window resets the streak; successful respawns do
  not. The delayed re-send is checked against shutdown, registry presence,
  serving status, and the outlier death flag, so a rolling recycle or another
  recovery path that won the race is not disturbed. The crashed
  `WorkerProcess` entry deliberately stays in the slot map until the respawn
  removes it, so liveness comes from the outlier flag, not map presence.
- **Budget.** A process-wide sliding one-minute window admits at most
  `rate_limit_per_minute` crash restarts (0 = unlimited). When full, the
  restart is deferred to the slow interval rather than dropped, and the
  deferred attempt does not consume a budget ticket.
- **Config.** `crash_restart_enabled` (true), `crash_restart_initial_delay_secs`
  (2), `crash_restart_max_delay_secs` (60), `crash_restart_max_fast_attempts`
  (5), `crash_restart_slow_delay_secs` (300), `crash_restart_reset_secs`
  (600), `crash_restart_rate_limit_per_minute` (6). All are `ModelConfig`
  fields and `model_defaults` overlays.
- **Readiness.** The crash handler invokes a status-refresh closure built from
  a `Weak<WorkerManager>`; it spawns `reconcile_status_now`, which derives
  `Ready`/`Impaired`/`Degraded` from live worker facts. `/readyz` and gRPC
  health therefore reflect a death immediately even when
  `health_check_interval = 0`; the periodic coordinator remains a fallback.
- **Exit signals.** On Unix the monitor reads the terminating signal and
  records `liteserver_worker_crash_signals_total{model,version,signal}`, so
  SIGKILL (OOM) and SIGSEGV/SIGILL (native faults) are distinguishable without
  log parsing.
- **Health kills.** `MAX_CONSECUTIVE_KILLS` no longer stops escalation
  forever. Past the cap, a slot is killed again only after
  `health_check_kill_slow_interval_secs` (300; 0 restores permanent give-up).
  A successful probe clears both the kill streak and the cooldown.

## Alternatives considered

- **Keep crash restart opt-in and rely on the orchestrator.** A pod restart
  loses every model on the host and reloads weights; respawning the slot
  reuses the bound PAIR socket and the loaded model directory.
- **Unbounded immediate respawn.** A model that OOMs during `setup()` would
  fork in a tight loop; exponential backoff plus a process-wide budget bounds
  the blast radius.
- **Treat crashes like hangs and require health kills.** A crash is an
  observed reap, not a probe timeout; waiting for the opt-in kill switch adds
  latency and turns a default deployment into a permanent outage.
- **Mark the version `Failed` on a runtime crash.** `Failed` is load-phase
  only; runtime impairment stays `Impaired`/`Degraded` so a replacement can
  recover it without a reload.
- **Use the slot map to decide whether a delayed restart is still needed.**
  The crashed process entry remains until the respawn removes it; that check
  suppressed every crash restart after the first signal.

## Consequences

- A default deployment recovers from OOM/native crashes without an operator,
  with bounded restart rate.
- A deterministically crashing model still burns one spawn per slow interval
  indefinitely; operators can set `crash_restart_enabled = false` or bound
  the slow interval. The crash-signal metric makes OOM pressure visible.
- Duplicate crash restarts are avoided by the serial listener plus the
  outlier death flag; the delayed task re-checks version state before sending.
- A status reconcile from the crash handler races the coordinator, but both
  derive from the same live facts and write only on change.
- Review evidence: `cargo test -p engine --lib worker::` (232 passed),
  `cargo clippy -p engine --all-targets -- -D warnings` clean.
