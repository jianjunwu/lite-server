# Agent Note: Nightly mutation scope and release-gate coverage

Status: implemented

## Problem

The first scheduled Nightly run after 0.9.0 (`48084316385`, main `1cf56ab1`)
failed twice over. It ran the full lib + e2e suite against every mutant, so
each mutant took roughly 6.5 minutes; with 423 mutants and two parallel jobs
the sweep needed more than 20 hours, far beyond the 360-minute job timeout.
The run then died at about the 2.5-hour mark with `No space left on device`
because the stock runner leaves only ~14 GB free once the Rust target tree and
Python build artifacts exist. The job was also configured to fail on
cargo-mutants exit code 2, which means surviving mutants — a state the
full-repo sweep will always report for untested startup and logging paths.

Separately, v0.9.0 was published while its tag's Checks run was red on the
file-size ratchet (`tests/integration_test.rs` grew by five lines). The
release job only depends on build-wheels' own test jobs, so a tag push can
release from a commit that fails any gate that lives only in `checks.yml`.
The follow-up commit fixed the ratchet, but nothing in the release path would
have caught the same problem next time.

## Decision

The Nightly mutation job now frees the preinstalled SDK directories it never
uses before building, materializes the pinned toolchain with `rustup show`
instead of installing an unrelated `stable`, runs each mutant against library
tests only (`cargo mutants ... -- --lib`), and uses four parallel jobs. The
baseline is scoped the same way. This keeps the sweep inside the six-hour
budget because the root package's e2e suite (which boots real servers) no
longer runs per mutant; baseline and e2e correctness remain owned by
build-wheels.

The job treats cargo-mutants exit code 2 (surviving mutants) as a warning and
keeps the run green, because the full sweep is a coverage signal rather than a
per-commit gate. Usage errors, mutant test timeouts, a failing baseline, and
internal errors still fail the job.

Build-wheels gains a `repo-gates` job that re-runs the cheap deterministic
checks from `checks.yml` (file-size ratchet, architecture layering, workspace
metadata, comment language, e2e port ownership, Agent Notes structure, worker
parity). The release job adds `repo-gates` to `needs`, so a tag can only
publish when those gates pass in the same workflow.

## Alternatives considered

- **Shard the full mutation sweep across a matrix.** Shards add wall-clock
  parallelism but each still pays the multi-minute per-mutant suite; the total
  CPU work, not the shard count, was the blocker.
- **Make the Nightly run `--in-diff` against the last tag.** This would finish
  quickly, but it duplicates the pull-request in-diff job and stops being a
  full-repo coverage signal.
- **Keep exit code 2 fatal.** The job would stay red forever on the same
  uncovered startup/logging paths, which makes the nightly signal unusable.
- **Have the release job wait on the Checks workflow run.** A cross-workflow
  dependency is not available for tag pushes, and polling the run would be
  racy with the manual approval gate. Re-running the cheap gates in
  build-wheels is deterministic and local to the release workflow.
- **Move the v0.9.0 tag to the ratchet fix.** The release was already
  published and the code content is correct; rewriting a published tag would
  invalidate the release artifacts and PyPI provenance.

## Consequences

The Nightly now reports surviving mutants without turning red, so reviewers
read its log for the signal instead of treating the job status as a gate.
Per-mutant e2e coverage is gone; e2e correctness is exercised by the Rust test
matrix and by the merge-time Checks run. The same-cheap-gates duplication costs
a few seconds on pull requests and tag builds, and the release path can no
longer publish from a commit that fails a repository-wide gate.
