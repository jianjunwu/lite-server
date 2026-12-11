# Agent Note: Parallel isolation for real-server e2e tests

Status: implemented

## Problem

Rust e2e targets allocated listeners from per-file `AtomicU16` ranges, shared
PID-based temporary paths, and used blanket `#[serial]` attributes plus
`--test-threads=1`. Those conventions did not provide isolation: nextest runs
each test in a separate process, counters restart per process, in-process locks
do not cross process boundaries, and `kill_stale_on_port` can kill a sibling
server. Fixed ports also conflict with unrelated local services. Python tests
had a related bind-close-rebind race when selecting a supposedly free port.

[OS-assigned e2e ports](2026-12-04-os-assigned-e2e-ports.md) added port-0
prebinding and `LITESERVER_BOUND_FILE`, but most suites still had private spawn,
readiness, and teardown helpers.

## Decision

The common [server harness](../../../../tests/common/server_harness.rs) owns the
complete server lifecycle:

- A short UUID `TestDir` holds each test's repository, YAML, announcement, log,
  and Unix socket. Dedicated servers stop their process group and sweep only
  processes belonging to that repository before deleting the directory.
- Every enabled listener binds port 0; unused gRPC and metrics listeners are
  explicitly disabled. Clients use the announced HTTP, WebSocket, gRPC, or
  metrics endpoint. Conflict tests instead hold a port-0 listener continuously
  and use its actual port as the conflicting address.
- Startup waits for the atomic bound-address announcement, then health and
  model readiness separately. A bounded spawn-to-ready semaphore limits libtest
  startup stampedes without serializing test bodies.
- Read-only suites may retain a process-local shared `OnceCell<RunningServer>`
  to amortize startup. Every mutable, metrics-cumulative, registry-global,
  lifecycle, or ambiguous scenario uses a dedicated server.
- Worker inspection and cleanup match both the unique repository and worker
  identity. Port-based and generic process-name kills are forbidden.

All root e2e targets use this model, including the main integration suite,
orchestration, ensemble/audit streams, TLS, workers, Triton, and Unix-socket
feature tests. Integration-only fixtures are scoped to their owning target so
unrelated binaries do not compile them. Python core tests use the same port-0
announcement contract, and the WebUI uvicorn fixture passes an owned listening
socket directly to the server.

True process-global state keeps narrow named locks: OTel, Prometheus custom
metrics, accelerator state, file-operation semaphore exhaustion, TCP connection
gauge assertions, and logging initialization. Environment mutations use Drop
guards. Download cleanup tests inject a per-test temp root in the engine rather
than scanning the shared system temp directory.

[cargo-nextest](../../../../.config/nextest.toml) uses four processes in both
default and CI profiles, with an environment override for larger runners. CI
retains one visible retry; default local runs do not retry. The retired
file-level `e2e_parallel.py` wrapper has no replacement because nextest already
provides process-level scheduling.

[The isolation gate](../../../../tools/check_e2e_isolation.py) rejects fixed
port allocators and constants, nonzero listener YAML outside held-listener or
port-0 template exceptions, port/name-based cleanup, unkeyed serial attributes,
and PID-only temp paths. Its self-tests include attempts to reintroduce fixed
ports through template replacement.

## Alternatives considered

**Keep disjoint fixed port ranges plus the old ownership checker.** Rejected
because counters reset in each process, fixed ranges conflict with unrelated
services, and the checker could not make same-binary concurrent runs safe.

**Bind port 0, close the socket, then reuse its number.** Rejected for normal
servers because another process can claim the number before the core binds.
Prebinding and announcement preserve ownership continuously. A held listener is
used only to create deterministic conflict scenarios.

**Retain blanket serial locks or a serial wrapper.** Rejected because they waste
libtest threads, hide mutable shared state, and provide no cross-process
exclusion under nextest.

**Start every test with a dedicated server.** Rejected for read-only callers
where a port-0 shared server preserves startup amortization without sharing
mutable state.

## Consequences

Default `cargo test` now runs the full suite in parallel without
`--test-threads=1`. The complete local run passed 3169 tests across 79 test
binaries with zero failures; four existing tests remained ignored. Telemetry
unit and integration runs also passed, as did full clippy, rustfmt, and the
repository gates.

Nextest passed all 243 tests in the two largest real-server suites with two
existing skips. Main integration, audit, and worker suites also passed duplicate
concurrent invocations of the same compiled binaries. Local full nextest was not
used as the exhaustive oracle because this macOS host serializes new process
startup at roughly four seconds per test; CI retains the complete nextest
matrix. This environmental cost does not affect default libtest execution.

The UI passed 310 tests. Python network suites passed under their default xdist
scheduler and repeated stress runs. No test scenarios were removed; two tests
that formerly verified monotonic allocator uniqueness now verify that port-0
servers receive distinct announced ports and that concurrent repositories are
unique.

Shared process-lifetime servers rely on the parent-death watchdog rather than
Rust static destruction. Their directories are short and unique, so abnormal
exit cannot cause cross-test interference. Dedicated servers retain full RAII
process and directory cleanup.
