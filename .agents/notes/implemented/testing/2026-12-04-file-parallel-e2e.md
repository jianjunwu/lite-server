# Agent Note: File-parallel e2e execution

Status: implemented

## Problem

The Rust integration suite boots real core servers and Python or Rust workers.
Running every test serially avoids resource conflicts but makes local feedback
slow. Enabling libtest or nextest concurrency without changing the fixtures is
not safe: several tests share fixed ports and Unix socket paths, per-process
port counters reuse values across processes, and stale-port cleanup can kill a
sibling test's server.

The suite also contains two different fixture models. Some tests own a
dedicated server, while others amortize one shared server across many tests in
the same integration binary. A runner must preserve the second model rather
than assuming every test is independently parallelizable.

Real parallel runs exposed two additional ownership gaps that a serial suite
does not reveal: gRPC and dedicated Prometheus listeners are enabled by default
on ports 8001 and 8002, so YAML harnesses that omitted their configuration
collided even when their HTTP ports were disjoint. Rust workers can also detach
from the core's process group, so killing that group leaves workers running and
consuming resources after a successful test.

## Decision

### File-level runner

[`tools/e2e_parallel.py`](../../../../tools/e2e_parallel.py) schedules one root
integration-test binary per slot. It builds once, runs each binary with libtest
`--test-threads=1`, defaults to two concurrent binaries, and never retries or
fails fast. Measured long-running targets start first by default; positional
target names provide focused runs in caller-specified order. The runner writes a
build log and one log per binary under a fresh `/tmp` directory, flushes
progress even when redirected, aggregates all failures, and returns nonzero on
build, test, or timeout failure. Optional per-target timeout and interruption
handling terminate runner-owned process groups. The repository `.venv/bin` is
prepended to `PATH` so spawned Python workers use the project interpreter.

The existing CI test execution remains serial. The new runner is an opt-in
local workflow, not a replacement for the CI signal.

### Resource ownership

Every monotonic port allocator has a declared upper bound and each integration
binary owns a disjoint range. Fixed ports are unique across binaries, while
repeated use inside one serial binary remains allowed. Unix socket, config, and
model-repository paths that were previously shared are scoped to unique
per-test temporary directories.

[`tools/check_e2e_ports.py`](../../../../tools/check_e2e_ports.py) rejects
overlapping dynamic ranges, fixed ports with multiple binary owners, fixed
ports inside dynamic ranges, and unbounded allocators. It also treats omitted
default-enabled gRPC and metrics configuration as claims on ports 8001 and
8002. YAML that does not use those listeners disables them explicitly; the
main HTTP `/metrics` route remains available and is unaffected by disabling the
dedicated listener. The checker runs before the parallel build and as the
`e2e-ports` job in [checks.yml](../../../../.github/workflows/checks.yml).

### Worker teardown

The shared [`TestServer`](../../../../tests/common/process_guard.rs) guard gives
each core its own process group, sends SIGTERM for a bounded graceful shutdown,
and forces core-group teardown after the window. It also retains the unique
model-repository path and kills any remaining processes referring to that path,
because detached Rust workers do not necessarily belong to the core's group.
Repository-scoped assertions poll until no core or worker process remains;
process-group-only assertions were rejected as insufficient.

## Alternatives considered

**Increase libtest threads globally.** Rejected because `#[serial]` does not
protect non-serial tests from shared fixture mutation and fixed resources, and
it does not coordinate independent test processes.

**Enable nextest concurrency for the whole suite.** Rejected because nextest
runs tests in separate processes. Shared-server fixtures would be recreated
with the same fixed ports, per-process counters would reuse port values, and
in-process serial locks would no longer provide mutual exclusion.

**Give every test a dedicated server immediately.** Rejected as the initial
increment because it multiplies Python worker startup cost and loses the
existing shared-fixture amortization. It can be introduced selectively after
resource ownership is explicit.

**Allocate ports by binding and closing temporary listeners.** Rejected as the
long-term design because another process can claim the port before the server
binds it. Disjoint static ranges are acceptable for the opt-in runner; actual
bound-address discovery is the robust follow-up.

**Treat core-process or core-group exit as complete cleanup.** Rejected after
repository-scoped checks showed detached Rust workers surviving both. The
supervisor gets a graceful window, but the test guard must retain a final
ownership key for forced cleanup.

## Consequences

File-level parallelism preserves shared-server amortization and keeps process
globals isolated, but the longest integration binary still bounds wall-clock
speedup. Static ranges need headroom and the checker cannot infer ports built
through arbitrary arithmetic or configuration indirection. The gRPC checker
recognizes `{grpc_port_line}` paired with either `{grpc_block}` or
`{grpc_enabled}` as explicit ownership; other indirection is conservatively
treated as an implicit default claim. Default concurrency stays at two because
each binary can start several workers.

The runner is proven for root `tests/*.rs` targets. The [runtime optimization
work](2026-12-04-e2e-runtime-optimization.md) has extracted
`integration_orchestration` and consolidated stateless ensemble fixtures.
The subsequent [OS-assigned bound-address
mechanism](2026-12-04-os-assigned-e2e-ports.md) is implemented separately.
Migrating existing fixtures and enabling per-test nextest execution for
independently isolated fixtures remain separate work.

## Verification

- 132 tool self-tests pass, including runner scheduling, failure aggregation,
  timeout cleanup, progress flushing, dynamic/fixed port ownership, and implicit
  default listener detection.
- The complete root integration run passed 27 of 27 targets with `--jobs 2`;
  logs are written outside the worktree.
- Formerly colliding port owners and the default-listener failure pair pass in
  parallel.
- `rust_worker_e2e` passes all 14 tests and `worker_parity_e2e` passes with
  repository-scoped cleanup assertions; the process table contains no residual
  core or worker processes after the runs.
- Focused clippy, rustfmt, comment-language, workflow YAML, and Agent Note
  checks pass.
