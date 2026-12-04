# Agent Note: E2E runtime optimization through fixture ownership

Status: implemented

## Problem

The file-parallel runner makes independent integration binaries concurrent, but
its critical path was dominated by `integration_test` at about 278 seconds and
`audit_ensemble_stream` at about 146 seconds. Source and log analysis showed
that repeated core and worker startup, rather than fixed polling intervals or
assertion-specific sleeps, accounted for most of that time.

Two different improvements were needed. Moving an independent group to another
binary reduces file-parallel wall time without reducing serial work. Sharing a
server across stateless scenarios reduces both serial work and wall time, but
can weaken isolation when tests mutate model plans, rely on cumulative metrics,
or require distinct listener configuration. Alphabetical runner scheduling also
started the longest binaries too late to realize the full benefit of extraction.

## Decision

### Extract orchestration

Fourteen rolling-recycle, LRU, auto-poll, and canary tests moved unchanged from
`integration_test.rs` to
[`integration_orchestration.rs`](../../../../tests/integration_orchestration.rs),
together with their block-local fixtures and a small process harness. The new
binary owns ports 20800-20899. The original allocator and its range-pin tests
remain with `integration_test`. All 167 Tokio tests and two allocator unit tests
are preserved; load-bearing timing observations and per-test dedicated servers
were not changed.

The file-size baseline records the split explicitly: the main integration entry
decreased to 9242 non-comment lines and the new target has a bounded entry at
1600. No new production code or protocol behavior was introduced.

### Share only stateless ensemble scenarios

Seven stateless `ens_stream`/`pre`/`tail` scenarios now obtain one lazily
initialized gRPC-enabled server through `shared_ens_stream` in
[`audit_ensemble_stream.rs`](../../../../tests/audit_ensemble_stream.rs). Their
seven boots became one. Tests remain separate and serial for failure
attribution, and the guard and repository live for the test process lifetime.
The reload scenario and cumulative streaming-step metrics scenario retain
independent servers because sharing would respectively poison the model plan
and allow earlier traffic to satisfy the assertion.

The gRPC and HTTP YAML writers were unified without changing listener
configuration. The port checker recognizes both existing explicit gRPC
placeholder forms. A drift-metric readiness bug exposed by parallel load was
fixed by waiting for both explicitly loaded models before issuing the request;
no retry or assertion relaxation was added.

### Reuse cleanup and schedule long targets first

The worker process guard is shared through
[`tests/common/process_guard.rs`](../../../../tests/common/process_guard.rs)
instead of duplicated in two worker targets. This preserves graceful plus
repo-scoped forced cleanup and brings `worker_parity_e2e` back within the
file-size ratchet.

The runner starts `integration_test`, `audit_ensemble_stream`, and
`integration_orchestration` before other targets by default, so long-running
work does not enter the final scheduling wave. Explicitly requested target
order remains unchanged.

## Alternatives considered

**Shrink sleeps and readiness timeouts.** Rejected because several waits are
the behavior under test, and arbitrary reductions convert useful contracts into
load-sensitive flakes. Existing readiness polling was already frequent and was
not the main cost.

**Merge scenarios into fewer test functions.** Rejected because it reduces
failure attribution without saving additional boots beyond fixture sharing.

**Extract every large group immediately.** Rejected in favor of one cohesive
orchestration extraction with measured benefit and limited helper duplication.
More extraction remains optional after reviewing the new critical path.

**Share all identical model sets indiscriminately.** Rejected because reload,
metrics-cumulative, capacity, retry-counter, and configuration-specific tests
have real state or listener requirements. Only explicitly audited stateless
scenarios share a server.

**Start the dynamic-port production redesign in the same change.** Rejected to
keep runtime optimization independent from listener startup ordering and
loopback address propagation. That design is recorded separately in the
[OS-assigned port proposal](../../proposed/testing/2026-12-04-os-assigned-e2e-ports.md).

## Consequences

The integration critical path dropped from 278.3 seconds to 227.9 seconds in
the focused parallel run and was 229.4 seconds in the final full run. The new
orchestration target takes about 54 seconds and runs concurrently with other
work. `audit_ensemble_stream` dropped from 144.4 seconds to 129.8 seconds in an
isolated full-file run and took 133.8 seconds in the final full run. These gains
come from fewer boots and better scheduling, not weaker assertions.

The shared ensemble server keeps three workers alive for the test binary
lifetime and relies on the existing parent-death cleanup. The main integration
binary is still the longest target, so further fixture-group extraction may be
useful, but additional sharing must be audited for model state and cumulative
metrics. The [file-parallel execution model](2026-12-04-file-parallel-e2e.md)
remains opt-in; CI test execution remains serial.

## Verification

- The orchestration target passes all 14 tests alone and concurrently with the
  remaining integration target.
- The ensemble target passes all 92 tests, including the shared-fixture
  identity pin and independent reload/metrics controls.
- The final complete root integration run passed 27 of 27 targets with two-way
  parallelism and left no server or worker processes.
- `rust_worker_e2e` passes all 14 tests and `worker_parity_e2e` passes with the
  shared process guard.
- 132 tool self-tests, port ownership, file-size, clippy, rustfmt,
  comment-language, workflow YAML, and Agent Note checks pass.
