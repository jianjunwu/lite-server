# Agent Note: Parallel isolation for real-server e2e tests

Status: proposed

## Problem

Most Rust e2e targets boot the real `lite-server-core` binary but allocate
listeners from per-file `AtomicU16` port ranges, PID-based temporary paths,
or blanket unkeyed `#[serial]` attributes. Those conventions force
`--test-threads=1` in libtest, CI, and nextest, leave 15 of 16 threads parked
on a suite lock, and still break when two copies of the same test binary run
concurrently: the port counters are per-process, `kill_stale_on_port` kills
processes by port rather than ownership, and PID-only temp paths collide
after PID reuse or across binaries.

[OS-assigned e2e ports](../../implemented/testing/2026-12-04-os-assigned-e2e-ports.md)
added port-0 prebinding and the `LITESERVER_BOUND_FILE` announcement, but
only `dynamic_ports_e2e` used them; each other suite kept its own spawn,
readiness, and teardown helpers.

## Proposal

Extract a reusable harness in [tests/common/server_harness.rs](../../../../tests/common/server_harness.rs)
and migrate every real-server e2e target to it in groups, starting with
[dynamic_ports_e2e.rs](../../../../tests/dynamic_ports_e2e.rs) and
[audit_ensemble_stream.rs](../../../../tests/audit_ensemble_stream.rs).

- **`TestDir`**: a short UUID-suffixed directory under the system temp dir,
  removed on drop (including panic unwinding). Every repo, YAML config,
  bound-address file, log, and Unix socket lives inside it. Short labels keep
  macOS `sun_path` well below ~104 bytes; the random suffix avoids PID-reuse
  collisions across concurrent test processes.
- **`BoundEndpoints`**: parses and validates the `LITESERVER_BOUND_FILE`
  JSON written after all listeners bind and before initial model loading.
  Disabled listeners must announce `null`, nonzero OS-assigned ports are
  required, and wildcard binds are normalized to loopback only for client
  URLs. HTTP, WebSocket (`ws`/`wss`), gRPC, metrics, and UDS accessors all
  come from this announcement.
- **`ServerConfig`**: explicit YAML generation where every enabled listener
  binds port 0 by default and every disabled listener is explicitly turned
  off, so no config implicitly claims default ports 8001 or 8002. Builders
  cover TLS/mTLS, UDS HTTP, `grpc.admin_bind`, orchestration `load_models`,
  orchestration/server/top-level YAML extras, and child-scoped environment
  variables. Fixed nonzero ports remain available only for conflict tests
  that hold their own `TcpListener`.
- **`RunningServer`**: owns both the `TestServer` process guard and the
  `TestDir`, with field drop order stopping the core and sweeping
  repo-scoped workers before deleting their files. Binary lookup honors
  `CARGO_TARGET_DIR` (including relative paths) and the platform executable
  suffix. Startup waits for the bound-address announcement and `/health`
  (TCP or UDS), dumps the per-server log tail on early exit or timeout, and
  passes `LITESERVER_DIE_WITH_PARENT=1`, `LITESERVER_BOUND_FILE`, and
  `LITESERVER_PYTHON` to the child only.
- **Bounded startup semaphore**: a Tokio semaphore (defaulting to 2–4 based
  on available parallelism, overridable via
  `LITESERVER_E2E_STARTUP_PERMITS`) bounds only the spawn-to-ready window so
  default libtest threads cannot launch dozens of Python worker trees at
  once. The permit is released before the test body runs, so streaming,
  cancellation, and concurrency assertions execute concurrently.
- **Read-only shared servers**: suites such as `audit_ensemble_stream` keep
  `OnceCell<RunningServer>` amortization for stateless callers while
  stateful or metric-asserting scenarios use dedicated servers. Because
  statics are not dropped at process exit, the shared server is reaped by
  the parent-death watchdog.

Consequences: migrated targets run under default libtest parallelism and
nextest without cross-process port collisions or port-based process kills;
startup failures are diagnosable from per-server log tails; and shrinking
suites lower their file-size baselines rather than raising them. The
one-time cost is migrating each suite's boot helper and replacing parsed
`http_port` strings with announced endpoint accessors.

## Alternatives considered

**Keep disjoint fixed port ranges plus a static ownership checker.** Rejected
because counters reset in every process, so nextest or two concurrent copies
of the same test binary still collide, and fixed ranges can conflict with
unrelated local services.

**Bind port 0, close the listener, and reuse the number (or hold a listener
only for conflict setup).** Rejected for normal servers because the gap
between close and server bind is a TOCTOU race; prebinding in the core plus
`LITESERVER_BOUND_FILE` keeps ownership continuous. Holding a `TcpListener`
remains valid only for deliberate port-conflict tests.

**Keep blanket `#[serial]` or global locks.** Rejected because a global serial
lock hides isolation bugs instead of fixing them, wastes libtest threads,
and provides no cross-process exclusion under nextest or concurrent binary
invocations.

**Move inference or readiness into a Python test HTTP layer.** Rejected
because Rust owns I/O and lifecycle; readiness must come from the real
core's announced endpoints and `/health` / `/v2/models/{name}/ready`.

## Acceptance criteria

- Migrated e2e targets pass `cargo test --test <target>` with default
  libtest parallelism and no unkeyed `#[serial]`, `AtomicU16` port
  allocators, `kill_stale_on_port`, or implicit default listener ports.
- Every server client (HTTP, SSE, WS, gRPC, metrics, custom routes) uses the
  announced bound address; `/v2/server/config` still reports configured
  values.
- Dropping a dedicated `RunningServer` leaves no process referencing its
  repo and removes its temp directory; concurrent runs of the same test
  binary do not interfere.

## Risks

- Launching many Python workers at once can exhaust CPU or memory on small
  runners; the bounded startup semaphore mitigates this without serializing
  test bodies, and `LITESERVER_E2E_STARTUP_PERMITS` allows tuning.
- Migrating very large suites touches many call sites; keeping assertions
  intact and splitting fixtures by domain keeps each change reviewable and
  within the file-size ratchet.
- A shared `OnceCell` server intentionally outlives individual tests and
  relies on the parent-death watchdog for process cleanup.
