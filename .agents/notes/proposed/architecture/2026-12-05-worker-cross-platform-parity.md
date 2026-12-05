# Agent Note: Worker cross-platform and authoring parity

Status: proposed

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

## Proposal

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

## Acceptance criteria

- Existing worker C0-C2 and Linux/macOS C3-C4 suites remain green.
- New unit tests cover stage attribution, stream statistics, and independent
  per-sequence state/generated tokens.
- Windows-only code is type-checked where the local toolchain permits; CI owns
  native Windows execution and process-tree termination tests.
- A setup helper that writes directly to stdout cannot corrupt the ready
  handshake on any supported platform.
- Multiple Windows workers obtain distinct OS-assigned endpoints and survive
  restart cycles without orphaning descendants.
- Rust model update documentation and templates never require overwriting a
  running executable.
- `python tools/verify_agent_notes.py`, architecture checks, formatting, and
  focused clippy pass for each integrated change.
