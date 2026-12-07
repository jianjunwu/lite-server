#![allow(unsafe_code)]

//! Per-worker process-tree supervision.
//!
//! Unix detaches each worker into its own process group and relies on
//! SIGKILL via `kill_on_drop` (which crosses process groups), so no extra
//! tree object exists there. Windows has no equivalent: `kill_on_drop` maps
//! to `TerminateProcess` on the direct child only, so a worker's descendants
//! (model servers, dataloader subprocesses) would outlive both the worker
//! and the core. A Job Object with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`
//! closes that gap: the core owns the only handle, so the worker tree dies
//! when the handle is closed — explicitly on kill paths, and implicitly by
//! the OS when the core process exits for any reason (panic, abort,
//! TerminateProcess), which `kill_on_drop` cannot cover because tokio's
//! drop-based reaping never runs then.

#[cfg(not(windows))]
mod imp {
    /// Unix no-op guard: process-group detach plus SIGKILL-on-drop already
    /// provide the supervision a Job Object adds on Windows, so this type
    /// only exists to keep the call sites platform-uniform.
    #[derive(Debug)]
    pub(crate) struct WorkerJobGuard {
        _private: (),
    }

    impl WorkerJobGuard {
        /// No-op on Unix: there is no tree object to attach. Always succeeds.
        pub(crate) fn attach(
            _child: &tokio::process::Child,
            _model_name: &str,
            _version: &str,
            _worker_id: u32,
        ) -> Option<Self> {
            Some(Self { _private: () })
        }

        /// No-op on Unix: the monitor's `child.kill()` (SIGKILL) is the kill
        /// path, unchanged.
        pub(crate) fn terminate_tree(&self) {}
    }
}

#[cfg(windows)]
mod imp {
    use std::io;

    use windows_sys::Win32::Foundation::{CloseHandle, HANDLE};
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JobObjectExtendedLimitInformation,
        SetInformationJobObject, TerminateJobObject, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
        JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    };

    /// Owns the core's handle to one worker's Job Object.
    ///
    /// Handle ownership: the job is created with NULL security attributes
    /// and an empty name, so the handle is NOT inheritable and invisible to
    /// other processes — the core holds the only handle for the job's whole
    /// lifetime. `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` makes closing the last
    /// handle terminate every process in the job, which gives two guarantees:
    /// dropping the guard (kill/abort paths, load unwinding) kills the whole
    /// tree, and the OS closing the handle when the core process exits kills
    /// the tree even when no Rust destructor runs.
    ///
    /// The guard must outlive the child it supervises: it is moved into the
    /// worker monitor task and dropped only after the child is reaped, so a
    /// graceful stop (ZMQ stop → worker teardown → reap) always completes
    /// before the job is released.
    pub(crate) struct WorkerJobGuard {
        handle: HANDLE,
    }

    // The handle is a kernel object reference usable from any thread; the
    // guard is moved into the monitor task at spawn time.
    unsafe impl Send for WorkerJobGuard {}
    unsafe impl Sync for WorkerJobGuard {}

    impl std::fmt::Debug for WorkerJobGuard {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("WorkerJobGuard").finish_non_exhaustive()
        }
    }

    impl WorkerJobGuard {
        /// Create a kill-on-close Job Object and assign a freshly spawned
        /// worker to it.
        ///
        /// Assignment can legitimately fail: on a host where the core itself
        /// runs inside a restrictive job (hosted CI runners, debuggers) the
        /// child may already belong to a job that nesting rules cannot
        /// extend. That must not fail the spawn — but it must not be silent
        /// either, so the failure is logged plainly: tree supervision is
        /// then NOT active and only the direct child is covered by
        /// `kill_on_drop`.
        pub(crate) fn attach(
            child: &tokio::process::Child,
            model_name: &str,
            version: &str,
            worker_id: u32,
        ) -> Option<Self> {
            match Self::try_attach(child) {
                Ok(guard) => Some(guard),
                Err(error) => {
                    tracing::warn!(
                        model = %model_name,
                        version = %version,
                        worker_id,
                        %error,
                        "could not assign worker to a Job Object; Windows \
                         process-tree supervision is NOT active for this \
                         worker (only the direct child is covered by \
                         kill_on_drop)"
                    );
                    None
                }
            }
        }

        fn try_attach(child: &tokio::process::Child) -> io::Result<Self> {
            let process = child.raw_handle().ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, "child process handle unavailable")
            })?;
            // SAFETY: NULL security attributes (handle not inheritable) and
            // a NULL name (anonymous) are both valid; the returned handle is
            // checked for null before use and owned by the guard from here.
            let handle = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
            if handle.is_null() {
                return Err(io::Error::last_os_error());
            }
            // From here the guard owns the handle; every early return closes
            // it through Drop (an empty job, so the close kills nothing).
            let guard = Self { handle };

            let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe {
                // SAFETY: the struct is a plain C aggregate for which
                // all-zero is a valid baseline; only LimitFlags is set below.
                std::mem::zeroed()
            };
            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            // SAFETY: `info` outlives the call and its size is passed
            // correctly; `handle` is a live job handle owned by `guard`.
            let ok = unsafe {
                SetInformationJobObject(
                    guard.handle,
                    JobObjectExtendedLimitInformation,
                    &info as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION
                        as *const core::ffi::c_void,
                    std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
                )
            };
            if ok == 0 {
                return Err(io::Error::last_os_error());
            }

            // SAFETY: `process` is the live process handle of the just
            // spawned child (borrowed from the tokio Child, which stays
            // alive at the call site); `guard.handle` is a live job handle.
            let ok = unsafe { AssignProcessToJobObject(guard.handle, process as HANDLE) };
            if ok == 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(guard)
        }

        /// Terminate every process in the job — the worker and all its
        /// descendants. Best-effort: the caller still runs `child.kill()`
        /// as the direct-child fallback, and an already-empty job makes this
        /// a no-op.
        pub(crate) fn terminate_tree(&self) {
            // SAFETY: `handle` stays valid until Drop; a failing call (e.g.
            // the job already empty) needs no handling.
            unsafe {
                TerminateJobObject(self.handle, 1);
            }
        }
    }

    impl Drop for WorkerJobGuard {
        fn drop(&mut self) {
            // Closing the core's only handle fires KILL_ON_JOB_CLOSE and
            // terminates any process still in the job.
            // SAFETY: `handle` was returned by CreateJobObjectW and is
            // closed exactly once here.
            unsafe {
                CloseHandle(self.handle);
            }
        }
    }
}

pub(crate) use imp::WorkerJobGuard;

/// Close the job after the child is reaped, before completion is observable.
#[cfg(windows)]
pub(crate) fn close_job(job: Option<WorkerJobGuard>) {
    drop(job);
}

/// Unix has no job handle to close; the no-op guard can simply go away.
#[cfg(not(windows))]
pub(crate) fn close_job(_job: Option<WorkerJobGuard>) {}

/// A spawned worker child bundled with its process-tree guard.
///
/// Bundling makes "the guard rides wherever the child goes" structural: the
/// monitor cannot be handed a child without its guard, and dropping the
/// bundle (load-error unwinding, failed handshakes) releases the job after
/// the child's `kill_on_drop`, so the whole tree dies instead of just the
/// direct child.
pub(crate) struct SupervisedChild {
    pub(crate) child: tokio::process::Child,
    pub(crate) job: Option<WorkerJobGuard>,
}

impl SupervisedChild {
    /// Wrap a freshly spawned child, attaching tree supervision (a Windows
    /// Job Object; a Unix no-op). An attach failure is logged by
    /// `WorkerJobGuard::attach` and degrades to the direct-child
    /// `kill_on_drop` fallback.
    pub(crate) fn supervise(
        child: tokio::process::Child,
        model_name: &str,
        version: &str,
        worker_id: u32,
    ) -> Self {
        let job = WorkerJobGuard::attach(&child, model_name, version, worker_id);
        Self { child, job }
    }

    /// Wrap a child without tree supervision. Tests use this to exercise the
    /// monitor's direct-child paths; production spawns must use `supervise`.
    #[cfg(test)]
    pub(crate) fn unsupervised(child: tokio::process::Child) -> Self {
        Self { child, job: None }
    }

    /// Mirrors `tokio::process::Child::id`.
    pub(crate) fn id(&self) -> Option<u32> {
        self.child.id()
    }

    /// Mirrors `tokio::process::Child::start_kill`.
    pub(crate) fn start_kill(&mut self) -> std::io::Result<()> {
        self.child.start_kill()
    }

    /// Mirrors `tokio::process::Child::wait`.
    pub(crate) async fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        self.child.wait().await
    }

    /// Mirrors taking `tokio::process::Child::stdout`.
    pub(crate) fn take_stdout(&mut self) -> Option<tokio::process::ChildStdout> {
        self.child.stdout.take()
    }

    /// Mirrors taking `tokio::process::Child::stderr`.
    pub(crate) fn take_stderr(&mut self) -> Option<tokio::process::ChildStderr> {
        self.child.stderr.take()
    }
}

/// Terminate the whole supervised tree when a guard is active; no-op
/// otherwise (Unix, or a logged Windows assignment failure). The monitor's
/// direct-child kill stays the universal fallback after this.
pub(crate) fn terminate_tree(job: Option<&WorkerJobGuard>) {
    if let Some(job) = job {
        job.terminate_tree();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Stdio;

    fn long_running_child() -> tokio::process::Child {
        #[cfg(unix)]
        let mut command = {
            let mut command = tokio::process::Command::new("sh");
            command.args(["-c", "sleep 30"]);
            command
        };
        #[cfg(windows)]
        let mut command = {
            let mut command = tokio::process::Command::new("cmd");
            command.args(["/c", "ping", "-n", "30", "127.0.0.1"]);
            command
        };
        command
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn long-running child")
    }

    /// Attach must never fail hard: on Unix it is a no-op guard, on Windows
    /// a failure must degrade to None (kill_on_drop fallback) instead of an
    /// error that would break the spawn path.
    #[tokio::test]
    async fn attach_never_fails_the_spawn_path() {
        let mut child = long_running_child();
        let guard = WorkerJobGuard::attach(&child, "test_model", "1", 0);
        #[cfg(unix)]
        assert!(guard.is_some(), "the Unix no-op guard always attaches");
        #[cfg(windows)]
        assert!(
            guard.is_some(),
            "Windows CI must exercise full Job Object protection"
        );
        let _ = child.kill().await;
    }

    /// Dropping the guard must not disturb the platform behavior contract:
    /// on Unix (no job semantics) the child keeps running; on Windows the
    /// kill-on-close semantics are covered by the dedicated test below.
    #[cfg(unix)]
    #[tokio::test]
    async fn dropping_the_noop_guard_leaves_the_child_running() {
        let mut child = long_running_child();
        {
            let _guard = WorkerJobGuard::attach(&child, "test_model", "1", 0);
        }
        assert!(
            child.try_wait().expect("try_wait").is_none(),
            "the Unix no-op guard must not kill the child on drop"
        );
        let _ = child.kill().await;
    }

    /// KILL_ON_JOB_CLOSE: dropping the guard kills the whole tree — the
    /// direct child AND a grandchild the child spawned after assignment.
    #[cfg(windows)]
    #[tokio::test]
    async fn dropping_the_guard_kills_child_and_grandchild() {
        let pid_file =
            std::env::temp_dir().join(format!("lite-server-job-test-{}.pid", std::process::id()));
        let _ = std::fs::remove_file(&pid_file);
        // powershell (direct child) starts ping (grandchild), records its
        // pid, then waits on it — so the grandchild demonstrably exists
        // before the job closes.
        let mut child = tokio::process::Command::new("powershell")
            .args([
                "-NoProfile",
                "-Command",
                &format!(
                    "$p = Start-Process -PassThru -NoNewWindow ping -ArgumentList '-n','60','127.0.0.1'; \
                     $p.Id | Out-File -FilePath '{}' -Encoding ascii; Wait-Process -Id $p.Id",
                    pid_file.display()
                ),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn powershell child");

        let guard = WorkerJobGuard::attach(&child, "test_model", "1", 0)
            .expect("job assignment must succeed on the test host");

        // Wait until the grandchild exists before closing the job.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while !pid_file.exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "grandchild pid file never appeared"
            );
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        let grandchild_pid: u32 = std::fs::read_to_string(&pid_file)
            .expect("read grandchild pid file")
            .trim()
            .parse()
            .expect("grandchild pid parses");

        drop(guard);

        tokio::time::timeout(std::time::Duration::from_secs(10), child.wait())
            .await
            .expect("direct child must die when the job closes")
            .expect("wait on direct child");

        // tasklist /FI prints a row containing the pid only while the
        // process exists; the localized "no tasks" line contains no digits.
        let mut grandchild_gone = false;
        for _ in 0..50 {
            let out = std::process::Command::new("tasklist")
                .args(["/FI", &format!("PID eq {grandchild_pid}")])
                .output()
                .expect("tasklist runs");
            if !String::from_utf8_lossy(&out.stdout).contains(&grandchild_pid.to_string()) {
                grandchild_gone = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
        let _ = std::fs::remove_file(&pid_file);
        assert!(
            grandchild_gone,
            "grandchild pid {grandchild_pid} survived the job close"
        );
    }

    /// Explicit tree termination (the monitor's kill path) kills the direct
    /// child, which `child.wait()` then reaps as usual.
    #[cfg(windows)]
    #[tokio::test]
    async fn terminate_tree_kills_the_child() {
        let mut child = long_running_child();
        let guard = WorkerJobGuard::attach(&child, "test_model", "1", 0)
            .expect("job assignment must succeed on the test host");
        guard.terminate_tree();
        tokio::time::timeout(std::time::Duration::from_secs(10), child.wait())
            .await
            .expect("terminated child must be reaped")
            .expect("wait on terminated child");
    }
}
