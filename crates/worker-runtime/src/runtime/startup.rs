//! Worker startup/lifecycle parity with the Python worker.
//!
//! Two guarantees must hold around the ready handshake:
//!
//! * **stdout protection** — native inference libraries (CUDA, CANN, ONNX
//!   Runtime, ...) write init logs straight to fd 1. The core reads the first
//!   stdout line as the handshake, so any such write would corrupt it and the
//!   worker would be treated as crashed. [`StdoutGuard`] points fd 1 at stderr
//!   for the setup window and restores it on drop.
//! * **parent-death watchpoint** — the core can die without warning (SIGKILL),
//!   orphaning the worker. [`install_parent_watchpoint`] compares the parent
//!   pid captured before setup against the live ppid and self-terminates on a
//!   mismatch, mirroring the Python worker's `_start_parent_watchpoint`.

/// Redirect fd 1 (stdout) to stderr for the duration of backend setup.
///
/// C-level inference libraries often write init logs directly to fd 1. Since
/// the core uses the first stdout line for the worker-ready handshake, any
/// pollution turns into a JSON parse error and the worker is treated as
/// crashed. The guard points fd 1 at fd 2 for the setup window and restores it
/// on drop — covering success, setup failure, and panic unwinds — so the ready
/// (or error) handshake is emitted on a clean stdout while setup chatter still
/// reaches the core through the stderr forwarder.
pub(crate) struct StdoutGuard {
    #[cfg(unix)]
    saved: Option<std::os::unix::io::RawFd>,
}

impl StdoutGuard {
    pub(crate) fn new() -> Self {
        #[cfg(unix)]
        {
            use std::io::Write;
            // Flush any buffered stdout so pre-existing content reaches the
            // real fd 1 before it is retargeted.
            let _ = std::io::stdout().flush();
            // SAFETY: dup/dup2 operate on the well-known fds 1 and 2. `saved`
            // owns a fresh descriptor from dup and is restored exactly once in
            // Drop; a failed dup (fd exhaustion) leaves fd 1 untouched and the
            // guard inert.
            #[allow(unsafe_code)]
            let saved = unsafe {
                let fd = libc::dup(1);
                if fd >= 0 {
                    libc::dup2(2, 1);
                    Some(fd)
                } else {
                    None
                }
            };
            if saved.is_none() {
                tracing::warn!("could not redirect stdout during setup; handshake may be polluted");
            }
            Self { saved }
        }
        #[cfg(not(unix))]
        {
            Self {}
        }
    }
}

#[cfg(unix)]
impl Drop for StdoutGuard {
    fn drop(&mut self) {
        if let Some(saved) = self.saved.take() {
            use std::io::Write;
            // Flush setup chatter (now on stderr) before restoring fd 1.
            let _ = std::io::stdout().flush();
            // SAFETY: `saved` is a live descriptor we own; pointing fd 1 back at
            // it and closing the duplicate is the exact inverse of `new`.
            #[allow(unsafe_code)]
            unsafe {
                libc::dup2(saved, 1);
                libc::close(saved);
            }
        }
    }
}

/// Capture the parent (core) pid before argument parsing / model setup.
///
/// The snapshot is compared against the live ppid later so a core that dies
/// during the (potentially slow) model setup is still detected. Returns `None`
/// on platforms without a portable parent pid; the watchpoint is a no-op there.
#[allow(unsafe_code)]
pub(crate) fn capture_parent_pid() -> Option<i32> {
    #[cfg(unix)]
    {
        // SAFETY: getppid takes no arguments and has no failure mode.
        Some(unsafe { libc::getppid() })
    }
    #[cfg(not(unix))]
    {
        None
    }
}

/// Exit if the parent already died during setup, else install a 1 Hz watcher
/// that self-terminates the worker if the parent dies later (including via
/// SIGKILL, which the core's own watchdog cannot catch).
///
/// `captured` is the parent pid snapshot from [`capture_parent_pid`]; `None`
/// disables the watchpoint. The check compares against the snapshot rather
/// than `ppid == 1`, so a worker whose parent legitimately is pid 1 (the core
/// running as pid 1 in a container) is not falsely terminated.
pub(crate) fn install_parent_watchpoint(captured: Option<i32>) {
    #[cfg(unix)]
    {
        let Some(captured) = captured else {
            return;
        };
        // The parent died during argument parsing / model setup: exit now
        // rather than printing ready to a dead core (or panicking on the
        // broken stdout pipe).
        if parent_gone(captured, current_ppid()) {
            terminate();
        }
        if let Err(error) = std::thread::Builder::new()
            .name("lite-worker-parent-watch".to_string())
            .spawn(move || loop {
                std::thread::sleep(std::time::Duration::from_secs(1));
                if parent_gone(captured, current_ppid()) {
                    terminate();
                }
            })
        {
            // Losing parent-death protection must not abort the worker.
            tracing::warn!(%error, "could not spawn parent watchpoint; continuing without it");
        }
    }
    #[cfg(not(unix))]
    {
        let _ = captured;
    }
}

/// True when the live ppid differs from the startup snapshot — i.e. the
/// original parent died and this process was reparented.
#[cfg(any(unix, test))]
fn parent_gone(captured: i32, current: i32) -> bool {
    current != captured
}

#[cfg(unix)]
#[allow(unsafe_code)]
fn current_ppid() -> i32 {
    // SAFETY: getppid takes no arguments and has no failure mode.
    unsafe { libc::getppid() }
}

/// Terminate immediately, skipping graceful teardown.
///
/// The core is gone, so the ZMQ PAIR peer and the stdout pipe are dead and
/// graceful teardown would only hang on them. `_exit` skips destructors and
/// atexit handlers for an immediate, hang-free exit, mirroring the Python
/// worker's `os._exit(0)`. Exit code 0: an expected lifecycle event, not a
/// crash.
#[cfg(unix)]
#[allow(unsafe_code)]
fn terminate() -> ! {
    // SAFETY: `_exit` terminates the process; it does not return.
    unsafe { libc::_exit(0) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parent_gone_only_on_reparent() {
        // Same ppid: parent alive, keep serving.
        assert!(!parent_gone(4321, 4321));
        // Reparented to init after the parent died: terminate.
        assert!(parent_gone(4321, 1));
        // Parent legitimately pid 1 (the core as container init): the snapshot
        // matches the live ppid, so this is not a false positive.
        assert!(!parent_gone(1, 1));
    }
}
