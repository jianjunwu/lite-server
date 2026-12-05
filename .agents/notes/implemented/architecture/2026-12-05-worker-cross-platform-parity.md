# Agent Note: Worker cross-platform and authoring parity

Status: implemented

## Problem

The Rust worker covers the shared request protocol, but several authoring and
platform behaviors still differ from the Python worker. The confirmed
authoring gaps are pipeline-stage attribution, uni-stream chunk/byte
statistics, and per-sequence context in continuous batching. On Windows, the
Rust setup stdout guard and parent-death watchpoint are compiled out, worker
TCP endpoints are derived from a bounded hash instead of allocated by the OS,
and no Rust worker end-to-end test runs in CI. These are lifecycle and
observability gaps, not missing inference protocols.

Python's remote model load/unload proxy methods are stubs and are not a Rust
parity gap. Dynamic Python loading, `model.py` compatibility, and Python-side
analysis and web tooling remain non-goals.

## Decision

Treat Windows x86_64 MSVC as the non-Unix target. Keep the existing Unix
behavior unchanged and put process-tree ownership in the core so Python and
Rust workers receive the same protection.

- On Windows, own each worker with a non-inherited Job Object configured with
  `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`. Explicit worker termination must also
  terminate the process tree. A worker-side parent-handle wait may supplement
  this for independently launched workers; ppid comparison is not a reliable
  Windows substitute.
- Allocate Windows ZMQ TCP ports through ZMQ's wildcard bind and read back
  `ZMQ_LAST_ENDPOINT`; do not reserve a port with a std listener and close it
  before the real bind. Unix IPC endpoints remain unchanged.
- Extend the setup stdout guard on Windows to cover both the CRT descriptor
  and the Win32 standard handle, restoring both on every setup exit.
- Isolate workers from console Ctrl+C delivery and handle the Windows close
  and shutdown events without bypassing the existing graceful-stop protocol.
- Add a typed pipeline stage and shared uni-stream statistics to the worker
  request context. Extend continuous-batching active sequences with their own
  metadata, state, and generated tokens rather than exposing the first
  sequence's context as the batch context. Do not implicitly clone large model
  values merely to make failed-stage values available to error callbacks.
- Replace running executable overwrite as the documented Rust deployment
  workflow. Prefer a new version directory; for same-version replacement,
  write a new executable and switch `backend_executable` through the existing
  validated config reload path.
- Add focused Windows C0-C2 and C3 smoke coverage on pull requests. Broader
  Python/Rust C4 coverage can remain a release or nightly gate if its runtime
  is disproportionate. A build-only Windows wheel job is not a runtime parity
  signal.

Each behavioral fix ships with a regression test. Existing shared parity
fixtures must observe the new context and continuous-batching behavior so the
tests compare Python and Rust rather than only checking Rust against itself.

## Alternatives considered

**Only add a Windows ppid polling loop to the Rust worker.** Rejected: Windows
does not reparent children like Unix, and this would leave the Python worker
and descendant processes without equivalent protection.

**Keep deterministic hash ports and retry collisions.** Rejected: operating
system allocation removes collisions with both other workers and unrelated
ephemeral clients, and ZMQ can return the bound endpoint without a
reserve-close race.

**Clone every pipeline value for error callbacks.** Rejected: model inputs and
outputs may be large tensors. Stage attribution is always cheap; failed-value
snapshots must be explicit rather than imposing an unconditional copy.

**Overwrite the running executable after stopping the worker inside the
reload path.** Rejected as an external deployment contract: the replacement
happens before the watcher can stop the old process. New files and validated
config/version switching use the existing lifecycle without a deployment
window inside the core.

## Risks

- The available Docker daemon runs Linux containers, so it cannot execute
  Windows worker processes or validate Job Objects and console events. It can
  provide a clean Linux regression environment and a Windows cross-check;
  native Windows behavior still requires a Windows runner.
- Assigning a process to a Job can fail under an externally managed Job or
  nested-job policy. Startup must report that failure rather than silently
  claiming orphan protection, and CI must exercise the hosted-runner policy.
- Changing shared launch and endpoint code affects both worker runtimes. Unix
  IPC behavior and existing startup timeouts must remain unchanged.
- crates.io publication is a separate boundary issue: the public worker
  facade depends on internal `publish = false` crates, so `cargo package`
  cannot resolve those dependencies from a registry. A release automation
  change requires a separate public-crate boundary decision; this work does
  not claim to make the facade publishable.

## Consequences

- Windows workers now use OS-assigned ZMQ endpoints, CRT/Win32 setup stdout
  protection, parent-handle death detection, per-worker Job Objects with
  ordered tree reaping, console-free process groups, and console close/system
  shutdown handling. Lifecycle hooks use `cmd /C`. Unix behavior is covered by
  the existing unit and e2e suites.
- `RequestContext` exposes typed pipeline stages and shared uni-stream
  statistics. `ActiveSequence` exposes per-sequence context and generated
  tokens without cloning the history; the synthetic first-sequence `step_ctx`
  is removed and recorded as migration M24.
- Rust deployment uses content-addressed executables and atomic config
  switching. Cargo `target/` is excluded from artifacts, backend selection is
  documented, and `config-check` reports the backend and executable.
- Windows CI runs worker C0-C2, process supervision tests, and real-core C3
  smoke. The parity matrix has shared stage/statistics and CB fixtures with
  Python/Rust C4 comparisons.
- Verification passed on macOS: all-feature workspace clippy, formatting and
  structural gates, 421 focused Python tests, all library tests (including
  1127 engine and 188 worker-runtime tests), C2/C3/C4 worker suites, template
  e2e, and cached-advisory cargo audit. A clean Linux Docker run with Rust
  1.97.1 also passed all worker library tests, engine transport tests, and
  both real-core smoke cases.
- Native Windows execution was not available in this session. Windows-only
  modules were type-checked where the cross toolchain allowed, but Job
  Objects, console events, and TCP respawn still require the new
  `windows-latest` CI job to run after the branch is pushed. crates.io
  publication remains the separate boundary issue recorded above.
