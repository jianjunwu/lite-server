# Agent Note: Default cargo test runner

Status: implemented

## Problem

The Rust suite ran under cargo-nextest in CI, backed by a checked-in profile
that bounded process-per-test concurrency and added one CI retry. That made a
second runner the authoritative signal even though the e2e fixes had already
made the suite safe under libtest's default in-process parallelism, and
contributors had to install and remember a non-default tool to reproduce CI.

## Decision

`cargo test` is the default and CI runner for the Rust suite. It runs unit,
integration, and doc tests with libtest's default parallelism: test binaries
run one at a time, and test bodies within a binary share the process and run
concurrently. The nextest profile file was deleted, and
[build-wheels.yml](../../../../.github/workflows/build-wheels.yml) installs no
extra runner and runs `cargo test`.

The isolation model that keeps this safe is owned by
[the parallel e2e isolation note](2026-12-10-parallel-e2e-isolation.md) and
[the file-parallel e2e note](2026-12-04-file-parallel-e2e.md): every listener
binds port 0 and announces its address through `LITESERVER_BOUND_FILE`, state
lives in per-test UUID directories, the harness startup semaphore
(`LITESERVER_E2E_STARTUP_PERMITS`) bounds simultaneous core and worker startup,
and [the isolation gate](../../../../tools/check_e2e_isolation.py) rejects
fixed ports, port/name-based cleanup, unkeyed serial locks, and PID-only temp
paths.

Known-flaky targets keep their explicit retry loop in the separate
`cargo-test-flaky` job; the default run never retries.

## Alternatives considered

**Keep cargo-nextest as the CI runner.** Rejected because the isolation rework
removed the reason to force a process per test, and a second runner diverges
from the command contributors run locally.

**Keep the nextest profile only for CI.** Rejected because it would preserve
two runners with different scheduling and retry semantics while still requiring
the extra tool.

**Cap libtest threads in CI to reproduce the old concurrency bound.** Rejected
because the harness startup semaphore already bounds the load that mattered
(simultaneous core and worker startup), without serializing test bodies.

## Consequences

Tests in one binary now share a process, so true process-global state still
needs the existing named `#[serial]` locks; the isolation gate enforces that
discipline. Per-test process isolation, nextest retries, and JUnit output are
gone; flaky retries are scoped to the dedicated flaky job instead. A full local
run before the switch passed 3174 tests across 80 test binaries with zero
failures.
