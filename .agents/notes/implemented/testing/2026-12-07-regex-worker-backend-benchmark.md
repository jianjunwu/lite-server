# Agent Note: Regex worker backend benchmark

Status: implemented

## Problem

We needed to answer whether a Rust worker is faster than a Python worker for a
real CPU-bound model, using regex scanning as the workload. The comparison is
easy to get wrong:

- both workers share the same Rust HTTP/scheduling core, so total throughput can
  be capped by the core rather than by the worker;
- Python `re` and Rust `regex` are different engines (backtracking vs linear
  time), so a raw end-to-end delta mixes engine, runtime, and concurrency;
- Rust workers run one tokio task per request on a multi-thread runtime, while
  Python's unary dispatch runs `predict` inline on a single event loop;
- laptop thermals and run order can move a 15-second cell by tens of percent.

## Decision

Add a standalone benchmark under `benchmarks/` instead of extending the
product test suite:

- `benchmarks/workers/regex_worker`: `Backend` implementation using the `regex`
  crate, with a `loops` config that repeats the scan to move the bottleneck
  from the core into the worker.
- `benchmarks/models/regex_python`: stdlib `re` model with the same contract.
- `benchmarks/workers/regex_ffi` plus `benchmarks/models/regex_python_ffi`: the
  same-engine control. The Python worker calls a Rust `regex` cdylib through
  ctypes, so the remaining delta is worker runtime plus FFI overhead.
- `benchmarks/scripts/compare_regex_backends.py`: builds both workers, runs
  each variant behind the same release `lite-server-core`, checks that both
  return the same match count and offset checksum, then runs a wrk matrix with
  three repeats, alternating variant and concurrency order. Odd runs that
  complete fewer than 20% of a cell's maximum requests, or that report wrk
  errors, are excluded and listed. Raw runs are written next to the report as
  `.raw.json`.

The matrix covers `email`, `log_level`, and a `pathological` pattern, with
text sizes from 4 KiB to 128 KiB, `workers_per_device` 1 and 2, concurrency 1,
8, and 32, and Rust workers with one runtime thread and with Tokio's default.
Use `.venv/bin/python`, never `uv run`, so the release PyO3 extension is not
replaced by an editable debug build.

## Alternatives considered

- **Only compare total rps.** Rejected: the core and the regex engine both
  dominate different cells, and the aggregate hides which one is speaking.
- **Pure Python loop vs pure Rust loop.** Rejected: that measures interpreter
  vs compiler, not a realistic inference worker; the engine control separates
  the two.
- **Use the built-in `echo-worker`.** Rejected for the unary benchmark: it
  reports metrics and a timestamp per request, adding synchronization that the
  minimal benchmark backends avoid.
- **Benchmark the worker wire directly.** Deferred: a fake-core harness would
  isolate worker plumbing, but it is more work and the current core-share
  metric already shows when the HTTP/core layer is the limiter.
- **Run it in CI.** Rejected: laptop frequency and thermal behavior make the
  numbers unstable; this stays a manual measurement tool.

## Consequences

Observed on an i9-9880H (8P/16L), Python 3.12.14, regex 1.13.2, 15-second runs
with three repeats:

- Realistic single-scan 128 KiB email: Rust is roughly 5-8x faster at a fixed
  worker count; p99 falls from 40-149 ms to 13-51 ms.
- The FFI control splits that into roughly 3-4x from the regex engine and a
  further 1.4-2.4x from the worker runtime. A Python model that calls a native
  regex library already captures most of the engine win.
- Rust's per-request worker CPU is about 0.6-1.0 ms vs Python's 3.6-4.1 ms.
  The core is then 51-65% of Rust's total CPU, so Rust throughput is
  core-capped (about 2-3k rps at 128 KiB and 6-7k at 32 KiB).
- With `loops=20`, the worker becomes the bottleneck: Rust's default
  multi-thread worker is 2.9-3.2x its single-thread variant, while Python is
  70x+ slower. In shallow scans the same default multi-threading is neutral or
  worse at c=32 because the core is already saturated.
- The `pathological` pattern shows the algorithmic gap: Python's backtracking
  engine is about 66x slower at c=8; Rust stays linear and core-capped.
- Startup is about 205 ms for Rust and 260-560 ms for Python. Rust workers are
  small at rest, but peak RSS under 128 KiB concurrency can be high, especially
  with the default multi-thread runtime; in-flight concurrency and worker
  thread count need to be controlled if memory matters.

The benchmark crates are standalone workspaces and are not part of the fixed
CI matrix. Re-run the reproduce command in the generated report after changing
the core, the worker runtime, or either regex engine. Treat the `loops` result
as a synthetic compute amplifier, not as a typical single-request speedup.
