# Agent Note: Mutation-guided unit test hardening

Status: implemented

## Problem

The successful Nightly run `48209629402` tested 423 root-crate mutants and
reported 226 survivors. The run executes only library tests, so startup wrappers
and server lifecycle survivors need to be reconciled with Python and e2e coverage
rather than treated as an undifferentiated backlog. Several pure decision points
nevertheless had direct, cheap regression gaps: mixed HTTP/gRPC preflight binds,
model-level CORS warning boundaries, failed artifact unpacking, watcher event
classification, and size-based log rotation.

## Decision

Add focused unit tests in four independently reviewable changes:

- Preflight: exercise mixed loopback/remote HTTP and gRPC binds and model-level
  single-origin CORS.
- Scanner: prove a non-zero unpack exit cannot publish staging content, and cover
  model grouping, artifact freshness, and ordered multi-wildcard matching.
- Watcher: cover notify-kind conversion, ignored paths, cooldown boundaries,
  non-matching reload patterns, and hot-reload flag recomputation. Use the paused
  Tokio clock for the exact cooldown boundary and assert event order so comparison
  mutations cannot merely swap which event reaches each gate.
- Logging: cover the `warning` alias, exact size thresholds, write results, and
  rotated backup contents.

The watcher decision tests live in `server/watcher/tests/decisions.rs` so the
existing test module remains within the file-size ratchet. Production behavior is
unchanged; no new defect was exposed by the final tests. Mutation scope is also
unchanged: excluding Python test-support wrappers remains a separate
signal-to-noise decision.

## Alternatives considered

- **Add tests for every surviving mutant.** Rejected: test-support and PyO3
  wrappers account for much of the report, and lifecycle paths may already be
  covered by pytest or e2e suites outside the Nightly `--lib` scope.
- **Run the full e2e suite per mutant.** Rejected: the previous Nightly design
  exceeded the runner's time and disk budgets; focused unit assertions provide
  the missing signal without restoring that cost.
- **Use real timing and filesystem watchers everywhere.** Rejected where direct
  event conversion, injected processing inputs, and paused time exercise the same
  logic deterministically.
- **Keep all watcher tests in one file and extend the size baseline.** Rejected:
  splitting the decision tests preserves the ratchet and gives the new coverage a
  clearer ownership boundary.

## Consequences

The selected preflight, scanner, watcher, and logging behavior mutations now have
assertions that distinguish correct behavior rather than only executing the code.
The failed-unpack test uses an interpreter-explicit shim and unique directories;
it does not mutate `LITESERVER_PYTHON`. Cooldown coverage uses no real sleeps.
Log rotation coverage checks file contents and backup retention directly.

The watcher debounce multiplier, wall-clock daily/hourly appenders, and a regular
file's flush system call remain outside this slice. A flush visibility assertion
was deliberately omitted because `write_all` already makes bytes visible and such
a test would also pass with an empty `flush` implementation. Runtime and wrapper
survivors still require separate reconciliation with e2e and Python coverage.

## Verification

- Root library suite: 134 tests passed with default parallelism.
- Watcher suite after the module split: 24 tests passed.
- Focused scanner suite: 19 tests passed; focused logging suite: 37 tests passed;
  focused preflight suite: 11 tests passed.
- `cargo clippy -p lite-server --lib --tests -- -D warnings` passed.
- rustfmt, the 1000-line file-size ratchet, comment-language gate, and Agent Notes
  gate passed.

## Risks

- **Mutation-driven overfitting.** Tests assert behavioral contracts rather than
  incidental implementation details; equivalent mutants remain documentation
  signals, not reasons to weaken assertions.
- **Filesystem and timing flakes.** Temporary paths are unique per invocation, and
  the cooldown test uses paused time. Existing real-watcher tests retain their
  original timing characteristics.
- **Scope expansion.** The survivor report also contains lifecycle and wrapper
  noise; this work deliberately stops after the reviewed high-value gaps instead
  of turning the full count into a zero-survivor target.
