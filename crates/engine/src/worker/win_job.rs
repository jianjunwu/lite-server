#![allow(unsafe_code)]

//! Per-worker process-tree supervision.
//!
//! `kill_on_drop` maps to SIGKILL/TerminateProcess on the DIRECT child only,
//! so a worker's descendants (model servers, dataloader subprocesses) would
//! outlive both the worker and the core unless something supervises the tree.
//!
//! Unix: each worker is spawned as its own process-group leader
//! (`process_group(0)`), and the guard records that group. Signalling `-pgid`
//! reaches the worker and every descendant that stayed in the group; it runs
//! on explicit kill paths, after a natural exit (a crashed worker may have
//! forked helpers), and from the guard's `Drop` as the backstop.
//!
//! Windows: a Job Object with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` closes the
//! same gap. The core owns the only handle, so the worker tree dies when the
//! handle is closed — explicitly on kill paths, and implicitly by the OS when
//! the core process exits for any reason (panic, abort, TerminateProcess),
//! which `kill_on_drop` cannot cover because tokio's drop-based reaping never
//! runs then.

#[cfg(not(windows))]
mod imp {
    /// Owns the worker's process-group id and signals the whole group.
    ///
    /// `kill_on_drop` alone only SIGKILLs the direct child; descendants that
    /// stay in the group (the default for fork/exec'd helpers) need the
    /// negative-pid signal handled here.
    #[derive(Debug)]
    pub(crate) struct WorkerJobGuard {
        /// Process-group id, which equals the worker's pid because the launch
        /// spec starts it with `process_group(0)`.
        pgid: i32,
    }

    impl WorkerJobGuard {
        /// Record the child's pid as the group to supervise later. A child
        /// without an id is already reaped (nothing left to supervise), so
        /// attach degrades to `None`.
        pub(crate) fn attach(
            child: &tokio::process::Child,
            _model_name: &str,
            _version: &str,
            _worker_id: u32,
        ) -> Option<Self> {
            child.id().map(|pid| Self { pgid: pid as i32 })
        }

        /// SIGKILL every process in the worker's process group.
        ///
        /// Best-effort and idempotent: an already-empty group returns ESRCH,
        /// which is the normal repeated-call case (explicit termination,
        /// natural-exit cleanup, then the guard's Drop).
        pub(crate) fn terminate_tree(&self) {
            // SAFETY: a negative pid signals the process group; SIGKILL cannot
            // be handled or ignored. A missing group (ESRCH) needs no action.
            unsafe {
                libc::kill(-self.pgid, libc::SIGKILL);
            }
        }
    }

    impl Drop for WorkerJobGuard {
        fn drop(&mut self) {
            // The monitor drops the guard after the direct child is reaped;
            // descendants may still be alive (natural crash, OOM kill), so the
            // group is signalled here too. A preceding explicit kill is
            // repeated harmlessly.
            self.terminate_tree();
        }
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

/// Unix has no job handle; dropping the guard signals the process group
/// (the natural-exit cleanup for descendants the dead worker left behind).
#[cfg(not(windows))]
pub(crate) fn close_job(job: Option<WorkerJobGuard>) {
    drop(job);
}

/// A spawned worker child bundled with its process-tree guard.
///
/// Bundling makes "the guard rides wherever the child goes" structural: the
/// monitor cannot be handed a child without its guard, and dropping the
/// bundle (load-error unwinding, failed handshakes) releases the guard after
/// the child's `kill_on_drop`, so the whole tree dies instead of just the
/// direct child.
pub(crate) struct SupervisedChild {
    pub(crate) child: tokio::process::Child,
    pub(crate) job: Option<WorkerJobGuard>,
}

impl SupervisedChild {
    /// Wrap a freshly spawned child, attaching tree supervision (a Windows
    /// Job Object or a Unix process-group guard). An attach failure is logged
    /// by `WorkerJobGuard::attach` and degrades to the direct-child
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

/// Terminate the whole supervised tree when a guard is active; no-op when the
/// guard is absent (a logged Windows assignment failure). On Unix this signals
/// the worker's process group; on Windows it terminates the Job Object. The
/// monitor's direct-child kill stays the universal fallback after this.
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

    /// Attach must never fail hard: on Unix a fresh child always has a pid to
    /// record, on Windows a failure must degrade to None (kill_on_drop
    /// fallback) instead of an error that would break the spawn path.
    #[tokio::test]
    async fn attach_never_fails_the_spawn_path() {
        let mut child = long_running_child();
        let guard = WorkerJobGuard::attach(&child, "test_model", "1", 0);
        #[cfg(unix)]
        assert!(guard.is_some(), "the Unix guard records the child's pid");
        #[cfg(windows)]
        assert!(
            guard.is_some(),
            "Windows CI must exercise full Job Object protection"
        );
        let _ = child.kill().await;
    }

    /// Unique per-test pid-file path so parallel runs never share state.
    #[cfg(unix)]
    fn unique_pid_file(tag: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "lite-server-{tag}-{}-{}.pid",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ))
    }

    /// A worker-shaped tree: `sh` is the process-group leader, backgrounds a
    /// `sleep` grandchild, records its pid, then waits — mirroring a model
    /// worker that forks dataloaders/helpers into its own group.
    #[cfg(unix)]
    fn long_running_tree(pid_file: &std::path::Path) -> tokio::process::Child {
        tokio::process::Command::new("sh")
            .arg("-c")
            .arg(format!(
                "sleep 300 & echo $! > '{}'; wait",
                pid_file.display()
            ))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .process_group(0)
            .spawn()
            .expect("spawn process tree")
    }

    #[cfg(unix)]
    async fn grandchild_pid(pid_file: &std::path::Path) -> i32 {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            if let Ok(contents) = std::fs::read_to_string(pid_file) {
                if let Ok(pid) = contents.trim().parse::<i32>() {
                    return pid;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "grandchild pid file never appeared"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    #[cfg(unix)]
    fn pid_alive(pid: i32) -> bool {
        // SAFETY: signal 0 only probes existence; ESRCH means the pid is gone.
        unsafe { libc::kill(pid, 0) == 0 }
    }

    /// Wait (bounded) for `pid` to disappear; kills it on failure so a failing
    /// test never leaks the process it spawned.
    #[cfg(unix)]
    async fn assert_pid_gone(pid: i32, context: &str) {
        let gone = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while pid_alive(pid) {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .is_ok();
        if !gone {
            // SAFETY: best-effort cleanup of our own descendant.
            unsafe { libc::kill(pid, libc::SIGKILL) };
        }
        assert!(gone, "grandchild pid {pid} survived {context}");
    }

    /// Explicit tree termination must reach descendants that `child.kill()`
    /// misses: the worker's forked helpers stay in its process group, not in
    /// the direct-child handle.
    #[cfg(unix)]
    #[tokio::test]
    async fn terminate_tree_kills_child_and_grandchild() {
        let pid_file = unique_pid_file("job-tree-terminate");
        let _ = std::fs::remove_file(&pid_file);
        let mut child = long_running_tree(&pid_file);
        let guard = WorkerJobGuard::attach(&child, "test_model", "1", 0)
            .expect("the Unix guard records the process group");
        let grandchild = grandchild_pid(&pid_file).await;

        guard.terminate_tree();

        tokio::time::timeout(std::time::Duration::from_secs(10), child.wait())
            .await
            .expect("direct child must die with its group")
            .expect("wait on direct child");
        assert_pid_gone(grandchild, "terminate_tree").await;
        let _ = std::fs::remove_file(&pid_file);
    }

    /// Dropping the guard must clean up descendants too: the monitor closes it
    /// after a natural exit, when no explicit terminate_tree ran.
    #[cfg(unix)]
    #[tokio::test]
    async fn dropping_the_guard_kills_child_and_grandchild() {
        let pid_file = unique_pid_file("job-tree-drop");
        let _ = std::fs::remove_file(&pid_file);
        let mut child = long_running_tree(&pid_file);
        let guard = WorkerJobGuard::attach(&child, "test_model", "1", 0)
            .expect("the Unix guard records the process group");
        let grandchild = grandchild_pid(&pid_file).await;

        drop(guard);

        tokio::time::timeout(std::time::Duration::from_secs(10), child.wait())
            .await
            .expect("direct child must die when the guard drops")
            .expect("wait on direct child");
        assert_pid_gone(grandchild, "guard drop").await;
        let _ = std::fs::remove_file(&pid_file);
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
