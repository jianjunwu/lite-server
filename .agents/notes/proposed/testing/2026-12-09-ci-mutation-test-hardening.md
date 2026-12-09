# Agent Note: Mutation-guided unit test hardening

Status: proposed

## Problem

The successful Nightly run `48209629402` tested 423 root-crate mutants and
reported 226 survivors. The run executes only library tests, so startup wrappers
and server lifecycle survivors need to be reconciled with Python and e2e coverage
rather than treated as an undifferentiated backlog. Several pure decision points
nevertheless have direct, cheap regression gaps: mixed HTTP/gRPC preflight binds,
model-level CORS warning boundaries, failed artifact unpacking, watcher event
classification, and size-based log rotation.

## Proposal

Add focused unit tests in four independently reviewable changes:

- Preflight: exercise mixed loopback/remote HTTP and gRPC binds and model-level
  single-origin CORS.
- Scanner: prove a non-zero unpack exit cannot publish staging content, and cover
  model grouping plus ordered multi-wildcard matching boundaries.
- Watcher: cover notify-kind conversion, ignored paths, cooldown boundaries, and
  non-matching reload patterns without broadening real-server e2e scope.
- Logging: cover the `warning` alias, exact size thresholds, write results, and
  rotated backup contents.

Tests must fail against the behavior they guard, not merely execute the line. If a
test exposes a production defect, include the smallest behavior-preserving or
contract-correcting fix in the same change with its regression test. Mutation
scope itself is unchanged in this work; excluding Python test-support wrappers is
a separate signal-to-noise decision.

## Alternatives considered

- **Add tests for every surviving mutant.** Rejected: test-support and PyO3
  wrappers account for much of the report, and lifecycle paths may already be
  covered by pytest or e2e suites outside the Nightly `--lib` scope.
- **Run the full e2e suite per mutant.** Rejected: the previous Nightly design
  exceeded the runner's time and disk budgets; focused unit assertions provide
  the missing signal without restoring that cost.
- **Use real timing and filesystem watchers everywhere.** Rejected where direct
  event conversion and injected processing inputs can exercise the same logic
  deterministically.

## Acceptance criteria

- The targeted mixed-bind, CORS, failed-unpack, watcher, glob, and rotation
  behaviors have focused regression assertions.
- New tests use unique temporary paths and comply with existing serial/env
  isolation rules.
- Relevant root-library tests pass with default parallelism unless a named
  process-global lock is required.
- rustfmt, focused clippy, and the Agent Notes gate pass.
- Any production fix discovered by the tests is explained by its regression
  assertion and committed separately from unrelated test-only changes.

## Risks

- **Mutation-driven overfitting.** Tests should assert the public or internal
  behavioral contract rather than incidental implementation details; equivalent
  mutants remain documentation signals, not reasons to weaken assertions.
- **Filesystem and timing flakes.** Temporary paths must be unique per invocation,
  and time-sensitive cases should use deterministic inputs or generous boundaries
  consistent with the existing watcher tests.
- **Scope expansion.** The survivor report also contains lifecycle and wrapper
  noise; this work deliberately stops after the reviewed high-value gaps instead
  of turning the full count into a zero-survivor target.
