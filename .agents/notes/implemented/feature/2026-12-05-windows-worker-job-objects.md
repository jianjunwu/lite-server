# Agent Note: Windows worker process-tree supervision (Job Objects)

Status: implemented

## Problem

On Unix, worker orphan protection is process-group detach plus SIGKILL via
`kill_on_drop` (which crosses process groups). Windows has no equivalent:
`kill_on_drop` maps to `TerminateProcess` on the direct child only, so a
worker's descendants (model servers, dataloader subprocesses) outlived both
the worker and the core. Worse, tokio's drop-based reaping never runs when
the core dies by panic/abort/`TerminateProcess`, so on Windows nothing
reaped the worker tree when the core disappeared.

## Decision

One Job Object per worker, created and owned by the core
(`crates/engine/src/worker/win_job.rs`):

- The job is created with NULL security attributes (handle not inheritable)
  and no name, and configured with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`.
  The core holds the only handle, so the tree dies when the handle closes —
  explicitly on kill paths, and implicitly by the OS when the core process
  exits for any reason, which no Rust destructor can cover.
- The guard rides bundled with the child (`SupervisedChild`) from spawn
  through `WorkerReady`/respawn into the monitor task. After child reaping,
  the monitor closes the job before invoking the exit callback or signalling
  completion, so waiters cannot observe a reaped worker while its descendants
  are still alive. Graceful stop (ZMQ stop → worker teardown → reap) finishes
  before the job is released, and every load-error unwind kills the tree.
- Assignment failure is honest, not fatal: hosted CI runners and debuggers
  can place the core inside a restrictive job where `AssignProcessToJobObject`
  fails (nested-job rules). The spawn then proceeds with a plain warning
  that tree supervision is NOT active; `kill_on_drop` remains the
  direct-child fallback. Failing the spawn would break Windows hosts for a
  protection downgrade.
- `CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW` on the worker launch mirrors
  the Unix `process_group(0)` detach. Workers use inherited stdout/stderr
  pipes and need no console, so suppressing console creation also prevents
  Ctrl+C and console-close broadcasts from racing the core-owned graceful
  shutdown with worker-local teardown.
- Unix behavior is untouched: the guard is a no-op unit type there, the
  monitor's kill arm calls a no-op, and SIGKILL semantics are unchanged.

## Alternatives considered

- Keeping `kill_on_drop` as the only Windows mechanism: rejected because it
  covers only the direct child and cannot run when the core itself dies.
- Relying only on worker-side parent-death watchpoints: rejected because they
  do not own descendants, and Python's ppid comparison is not a reliable
  Windows parent-lifetime signal. Core-side job ownership covers both worker
  runtimes with one mechanism.
- One server-wide Job Object: rejected because explicit recycle and health
  kills must terminate one worker tree without killing its siblings.
- Failing the spawn when job assignment fails: rejected to keep workers
  available under restrictive outer jobs; the downgrade is warned explicitly
  and the direct-child fallback remains. Windows CI asserts assignment success
  so the full protection path is still exercised rather than assumed.

## Consequences

- `windows-sys 0.61` is a `cfg(windows)`-only dependency of `engine`; the
  default Unix build graph is unchanged.
- `spawn_worker_monitor` now takes `SupervisedChild` instead of `Child`;
  tests wrap children with `SupervisedChild::unsupervised`.
- File-size ratchet: the guard plumbing was made line-neutral in the two
  baselined files (`process.rs`, `lifecycle.rs`) by the bundle type, two
  one-line dedups (redundant `let rx = rx;`, duplicate `child.id()`), and an
  inlined `hooks_arc`; the baseline entries moved down accordingly.
- Windows verification limit: the Job Object code and its cfg(windows) tests
  were type-checked for `x86_64-pc-windows-msvc` off-host (the full crate
  cannot cross-check because `zmq-sys` does not cross-compile from macOS);
  runtime behavior of the tree-kill tests needs a Windows runner.
