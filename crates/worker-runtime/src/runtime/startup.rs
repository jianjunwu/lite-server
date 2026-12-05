//! Worker startup/lifecycle parity with the Python worker.
//!
//! Two guarantees must hold around the ready handshake:
//!
//! * **stdout protection** — native inference libraries (CUDA, CANN, ONNX
//!   Runtime, ...) write init logs straight to stdout. The core reads the
//!   first stdout line as the handshake, so any such write would corrupt it
//!   and the worker would be treated as crashed. [`StdoutGuard`] points
//!   stdout at stderr for the setup window and restores it on drop. Unix
//!   dup2s fd 1; Windows must cover both write paths native code uses: the
//!   CRT fd table (`_dup2(2, 1)`) and the Win32 standard handle
//!   (`SetStdHandle(STD_OUTPUT_HANDLE, ...)`).
//! * **parent-death watchpoint** — the core can die without warning
//!   (SIGKILL), orphaning the worker. [`install_parent_watchpoint`] watches
//!   the parent identity captured before setup and self-terminates when the
//!   parent dies, mirroring the Python worker's `_start_parent_watchpoint`.
//!   Unix polls the ppid once per second; Windows blocks on a waitable
//!   handle to the parent process, which the kernel signals at exit, so
//!   detection is immediate and immune to pid reuse.

/// Captured parent (core) identity, acquired before argument parsing / model
/// setup and consulted by [`install_parent_watchpoint`].
///
/// Unix snapshots the ppid; a later mismatch against the live ppid means the
/// original parent died and the worker was reparented. Windows holds an open
/// handle to the parent process; the kernel signals a process handle exactly
/// when that process exits, so waiting on it cannot be fooled by pid reuse.
#[cfg(unix)]
pub(crate) type ParentIdentity = i32;

#[cfg(windows)]
pub(crate) struct ParentIdentity {
    /// Waitable handle to the parent process (`SYNCHRONIZE` access), closed
    /// on drop. Owned by the watchpoint thread once installed.
    handle: std::os::windows::io::OwnedHandle,
}

/// Redirect stdout to stderr for the duration of backend setup.
///
/// C-level inference libraries often write init logs directly to stdout.
/// Since the core uses the first stdout line for the worker-ready handshake,
/// any pollution turns into a JSON parse error and the worker is treated as
/// crashed. The guard retargets stdout for the setup window and restores it
/// on drop — covering success, setup failure, and panic unwinds — so the
/// ready (or error) handshake is emitted on a clean stdout while setup
/// chatter still reaches the core through the stderr forwarder.
pub(crate) struct StdoutGuard {
    /// CRT-level duplicate of the original fd 1, restored and closed on drop.
    #[cfg(unix)]
    saved: Option<std::os::unix::io::RawFd>,
    /// CRT-level duplicate of the original fd 1, restored and closed on drop.
    #[cfg(windows)]
    saved_fd: Option<i32>,
    /// Original Win32 `STD_OUTPUT_HANDLE` value. Borrowed, not owned: the
    /// process's standard handles belong to the process and are never closed
    /// by the guard.
    #[cfg(windows)]
    saved_handle: Option<windows_sys::Win32::Foundation::HANDLE>,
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
        #[cfg(windows)]
        {
            use std::io::Write;
            // Flush any buffered stdout so pre-existing content reaches the
            // real stdout before it is retargeted.
            let _ = std::io::stdout().flush();
            // SAFETY: _dup/_dup2 operate on the CRT's well-known fds 1 and 2.
            // `saved_fd` owns a fresh descriptor from _dup and is restored
            // exactly once in Drop; a failed _dup (fd exhaustion) leaves fd 1
            // untouched and the CRT half of the guard inert.
            #[allow(unsafe_code)]
            let saved_fd = unsafe {
                let fd = crt::_dup(1);
                if fd >= 0 {
                    crt::_dup2(2, 1);
                    Some(fd)
                } else {
                    None
                }
            };
            // SAFETY: GetStdHandle/SetStdHandle only read and replace entries
            // in the process standard-handle table. `saved_handle` is the
            // pre-existing STD_OUTPUT_HANDLE value (borrowed, never closed).
            // NULL/INVALID_HANDLE_VALUE (no standard handle was ever set)
            // skips the Win32 half while the CRT half still applies.
            #[allow(unsafe_code)]
            let saved_handle = unsafe {
                use windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE;
                use windows_sys::Win32::System::Console::{
                    GetStdHandle, SetStdHandle, STD_ERROR_HANDLE, STD_OUTPUT_HANDLE,
                };
                let out = GetStdHandle(STD_OUTPUT_HANDLE);
                let err = GetStdHandle(STD_ERROR_HANDLE);
                if out.is_null()
                    || out == INVALID_HANDLE_VALUE
                    || err.is_null()
                    || err == INVALID_HANDLE_VALUE
                    || SetStdHandle(STD_OUTPUT_HANDLE, err) == 0
                {
                    None
                } else {
                    Some(out)
                }
            };
            if saved_fd.is_none() || saved_handle.is_none() {
                tracing::warn!(
                    "could not fully redirect stdout during setup; handshake may be polluted"
                );
            }
            tracing::debug!(
                saved_fd,
                win32 = saved_handle.is_some(),
                "worker setup stdout redirected"
            );
            Self {
                saved_fd,
                saved_handle,
            }
        }
        #[cfg(not(any(unix, windows)))]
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
            // SAFETY: `saved` is a live descriptor we own; pointing fd 1 back
            // at it and closing the duplicate is the exact inverse of `new`.
            #[allow(unsafe_code)]
            unsafe {
                libc::dup2(saved, 1);
                libc::close(saved);
            }
        }
    }
}

#[cfg(windows)]
impl Drop for StdoutGuard {
    fn drop(&mut self) {
        use std::io::Write;
        // Flush setup chatter (now on stderr) before restoring stdout.
        let _ = std::io::stdout().flush();
        if let Some(fd) = self.saved_fd.take() {
            // SAFETY: `fd` is a live descriptor we own; pointing CRT fd 1
            // back at it and closing the duplicate is the exact inverse of
            // `new`.
            #[allow(unsafe_code)]
            unsafe {
                crt::_dup2(fd, 1);
                crt::_close(fd);
            }
        }
        if let Some(handle) = self.saved_handle.take() {
            // SAFETY: `handle` is the original STD_OUTPUT_HANDLE value saved
            // in `new`; restoring it is the exact inverse of the redirect.
            // The handle stays owned by the process, so nothing is closed.
            #[allow(unsafe_code)]
            unsafe {
                windows_sys::Win32::System::Console::SetStdHandle(
                    windows_sys::Win32::System::Console::STD_OUTPUT_HANDLE,
                    handle,
                );
            }
        }
        tracing::debug!("worker setup stdout restored");
    }
}

/// A handshake channel captured before setup redirects process-global stdout.
///
/// Windows writes the ready/error line to an owned duplicate of the original
/// pipe handle, so CRT descriptor duplication, handle closure, and Rust's
/// stdout cache cannot swallow the handshake. Other platforms keep stdout.
pub(crate) struct HandshakeOutput {
    #[cfg(windows)]
    handle: Option<windows_sys::Win32::Foundation::HANDLE>,
}

impl HandshakeOutput {
    pub(crate) fn capture() -> Self {
        #[cfg(windows)]
        {
            use windows_sys::Win32::Foundation::{
                DuplicateHandle, DUPLICATE_SAME_ACCESS, INVALID_HANDLE_VALUE,
            };
            use windows_sys::Win32::System::Console::{GetStdHandle, STD_OUTPUT_HANDLE};
            use windows_sys::Win32::System::Threading::GetCurrentProcess;
            // SAFETY: GetStdHandle only reads the process standard-handle table.
            #[allow(unsafe_code)]
            let stdout = unsafe { GetStdHandle(STD_OUTPUT_HANDLE) };
            if stdout.is_null() || stdout == INVALID_HANDLE_VALUE {
                return Self { handle: None };
            }
            let mut duplicate = std::ptr::null_mut();
            // SAFETY: both process pseudo-handles are valid, `stdout` is the
            // inherited pipe, and the output handle is checked before use.
            #[allow(unsafe_code)]
            let ok = unsafe {
                DuplicateHandle(
                    GetCurrentProcess(),
                    stdout,
                    GetCurrentProcess(),
                    &mut duplicate,
                    0,
                    0,
                    DUPLICATE_SAME_ACCESS,
                )
            };
            if ok == 0 {
                tracing::warn!(error = %std::io::Error::last_os_error(), "could not duplicate handshake stdout");
                return Self { handle: None };
            }
            Self {
                handle: Some(duplicate),
            }
        }
        #[cfg(not(windows))]
        {
            Self {}
        }
    }

    pub(crate) fn write_line(&self, line: &str) -> std::io::Result<()> {
        #[cfg(windows)]
        if let Some(handle) = self.handle {
            use windows_sys::Win32::Storage::FileSystem::WriteFile;
            let mut bytes = line.as_bytes().to_vec();
            bytes.push(b'\n');
            let count = u32::try_from(bytes.len()).map_err(|_| {
                std::io::Error::new(std::io::ErrorKind::InvalidInput, "handshake too large")
            })?;
            let mut written = 0u32;
            // SAFETY: `handle` is an owned duplicate of the original stdout,
            // and the byte slice remains live for the synchronous call.
            #[allow(unsafe_code)]
            let ok = unsafe {
                WriteFile(
                    handle,
                    bytes.as_ptr().cast(),
                    count,
                    &mut written,
                    std::ptr::null_mut(),
                )
            };
            if ok == 0 {
                return Err(std::io::Error::last_os_error());
            }
            if written != count {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "partial handshake write",
                ));
            }
            return Ok(());
        }
        use std::io::Write;
        println!("{line}");
        std::io::stdout().flush()
    }
}

#[cfg(windows)]
impl Drop for HandshakeOutput {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            // SAFETY: the duplicate is owned by this guard and closed once.
            #[allow(unsafe_code)]
            unsafe {
                windows_sys::Win32::Foundation::CloseHandle(handle);
            }
        }
    }
}

/// CRT fd-table calls. windows-sys only exposes the Win32 API surface, but
/// native libraries linked against the C runtime write through its fd table,
/// so `_dup`/`_dup2`/`_close` (declared in `<io.h>`) are declared here and
/// resolved from the CRT the process already links.
#[cfg(windows)]
#[allow(unsafe_code)]
mod crt {
    extern "C" {
        pub(crate) fn _dup(fd: i32) -> i32;
        pub(crate) fn _dup2(fd1: i32, fd2: i32) -> i32;
        pub(crate) fn _close(fd: i32) -> i32;
    }
}

/// Capture the parent (core) identity before argument parsing / model setup.
///
/// The snapshot is consulted later so a core that dies during the
/// (potentially slow) model setup is still detected. Returns `None` when no
/// live parent identity can be acquired; the watchpoint is then a documented
/// no-op — losing protection must not abort the worker.
#[cfg_attr(unix, allow(unsafe_code))]
pub(crate) fn capture_parent() -> Option<ParentIdentity> {
    #[cfg(unix)]
    {
        // SAFETY: getppid takes no arguments and has no failure mode.
        Some(unsafe { libc::getppid() })
    }
    #[cfg(windows)]
    {
        capture_parent_windows()
    }
    #[cfg(not(any(unix, windows)))]
    {
        None
    }
}

/// Exit if the parent already died during setup, else install a watcher that
/// self-terminates the worker if the parent dies later (including via
/// SIGKILL, which the core's own watchdog cannot catch).
///
/// `captured` is the snapshot from [`capture_parent`]; `None` disables the
/// watchpoint. Unix compares the ppid against the snapshot at 1 Hz rather
/// than testing `ppid == 1`, so a worker whose parent legitimately is pid 1
/// (the core running as pid 1 in a container) is not falsely terminated.
/// Windows instead blocks a dedicated thread on the parent process handle,
/// which the kernel signals exactly once, at parent exit.
#[cfg_attr(windows, allow(unsafe_code))]
pub(crate) fn install_parent_watchpoint(captured: Option<ParentIdentity>) {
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
    #[cfg(windows)]
    {
        let Some(parent) = captured else {
            return;
        };
        // The parent died during argument parsing / model setup: exit now
        // rather than printing ready to a dead core.
        if parent_exited(&parent) {
            terminate();
        }
        if let Err(error) = std::thread::Builder::new()
            .name("lite-worker-parent-watch".to_string())
            .spawn(move || {
                // Block until the kernel signals the parent process object.
                // The closure owns `parent`, so the handle outlives the wait.
                // SAFETY: the handle is live and SYNCHRONIZE-capable.
                let status = unsafe {
                    use std::os::windows::io::AsRawHandle;
                    windows_sys::Win32::System::Threading::WaitForSingleObject(
                        parent.handle.as_raw_handle(),
                        INFINITE,
                    )
                };
                if status == WAIT_OBJECT_0 {
                    terminate();
                }
                // A failed wait (WAIT_FAILED) must not silently drop
                // parent-death protection; it must not abort the worker
                // either.
                tracing::warn!(
                    status,
                    "parent watchpoint wait failed; continuing without it"
                );
            })
        {
            // Losing parent-death protection must not abort the worker.
            tracing::warn!(%error, "could not spawn parent watchpoint; continuing without it");
        }
    }
    #[cfg(not(any(unix, windows)))]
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

/// `INFINITE` wait timeout (no `Win32_System_SystemServices` feature needed).
#[cfg(windows)]
const INFINITE: u32 = u32::MAX;

/// `WAIT_OBJECT_0`: the waited-on object is signaled.
#[cfg(windows)]
const WAIT_OBJECT_0: u32 = 0;

/// `WAIT_FAILED`: the wait itself could not be performed.
#[cfg(windows)]
const WAIT_FAILED: u32 = u32::MAX;

/// Parent pid from a Toolhelp process snapshot.
///
/// Windows has no portable getppid; the snapshot's `th32ParentProcessID` is
/// the documented user-mode source (the same one psutil uses).
#[cfg(windows)]
#[allow(unsafe_code)]
fn parent_pid_windows() -> Option<u32> {
    use windows_sys::Win32::Foundation::{CloseHandle, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::System::Diagnostics::ToolHelp::{
        CreateToolhelp32Snapshot, Process32FirstW, Process32NextW, PROCESSENTRY32W,
        TH32CS_SNAPPROCESS,
    };

    // SAFETY: the snapshot handle is checked against INVALID_HANDLE_VALUE and
    // closed exactly once before returning. `entry` is a stack value whose
    // dwSize is set as the API contract requires before the first call; each
    // iteration overwrites it fully.
    unsafe {
        let snapshot = CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0);
        if snapshot == INVALID_HANDLE_VALUE {
            tracing::warn!("could not snapshot processes; parent-death watchpoint disabled");
            return None;
        }
        let mut entry: PROCESSENTRY32W = std::mem::zeroed();
        entry.dwSize = std::mem::size_of::<PROCESSENTRY32W>() as u32;
        let mut found = None;
        let mut ok = Process32FirstW(snapshot, &mut entry);
        while ok != 0 {
            if entry.th32ProcessID == std::process::id() {
                found = Some(entry.th32ParentProcessID);
                break;
            }
            ok = Process32NextW(snapshot, &mut entry);
        }
        CloseHandle(snapshot);
        match found {
            Some(pid) if pid != 0 => Some(pid),
            _ => {
                tracing::warn!(
                    "parent pid not found in process snapshot; parent-death watchpoint disabled"
                );
                None
            }
        }
    }
}

/// Open a waitable handle to the live parent process.
///
/// Returns `None` (with a warning) when the parent cannot be identified or
/// opened — for example when it already exited between the snapshot and
/// `OpenProcess`; the watchpoint is then disabled rather than aborting the
/// worker.
#[cfg(windows)]
#[allow(unsafe_code)]
fn capture_parent_windows() -> Option<ParentIdentity> {
    use std::os::windows::io::{FromRawHandle, OwnedHandle};
    use windows_sys::Win32::System::Threading::{OpenProcess, PROCESS_SYNCHRONIZE};

    let pid = parent_pid_windows()?;
    // SYNCHRONIZE is the minimum access WaitForSingleObject needs. The handle
    // remains valid — and becomes signaled — even if the parent exits after
    // the open, so the install-time check still detects a dead parent.
    // SAFETY: OpenProcess borrows no memory; the null return is handled.
    let raw = unsafe { OpenProcess(PROCESS_SYNCHRONIZE, 0, pid) };
    if raw.is_null() {
        tracing::warn!(
            pid,
            "could not open parent process handle; parent-death watchpoint disabled"
        );
        return None;
    }
    // SAFETY: `raw` is a live handle owned solely by the returned guard;
    // OwnedHandle closes it exactly once on drop.
    let handle = unsafe { OwnedHandle::from_raw_handle(raw) };
    Some(ParentIdentity { handle })
}

/// True when the captured parent handle is already signaled — the parent
/// exited during argument parsing / model setup. A failed wait is reported
/// (not silently treated as "alive") but still answers false: a broken wait
/// must not kill a worker whose parent may be fine.
#[cfg(windows)]
#[allow(unsafe_code)]
fn parent_exited(parent: &ParentIdentity) -> bool {
    use std::os::windows::io::AsRawHandle;
    // SAFETY: the handle is owned by `parent` and outlives the call; a zero
    // timeout makes this a poll, not a wait.
    let status = unsafe {
        windows_sys::Win32::System::Threading::WaitForSingleObject(parent.handle.as_raw_handle(), 0)
    };
    if status == WAIT_FAILED {
        tracing::warn!("parent watchpoint wait failed; continuing without it");
        return false;
    }
    status == WAIT_OBJECT_0
}

/// Terminate immediately, skipping graceful teardown.
///
/// The core is gone, so the ZMQ PAIR peer and the stdout pipe are dead and
/// graceful teardown would only hang on them. Unix `_exit` skips destructors
/// and atexit handlers for an immediate, hang-free exit, mirroring the Python
/// worker's `os._exit(0)`; Windows `TerminateProcess` on the current process
/// is the equivalent. Exit code 0: an expected lifecycle event, not a crash.
#[cfg(unix)]
#[allow(unsafe_code)]
fn terminate() -> ! {
    // SAFETY: `_exit` terminates the process; it does not return.
    unsafe { libc::_exit(0) }
}

#[cfg(windows)]
#[allow(unsafe_code)]
fn terminate() -> ! {
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, TerminateProcess};
    // SAFETY: GetCurrentProcess returns a pseudo-handle that needs no close;
    // TerminateProcess on the current process cannot fail and does not
    // return on success.
    unsafe {
        TerminateProcess(GetCurrentProcess(), 0);
    }
    // Unreachable in practice; the compiler cannot see that TerminateProcess
    // on the current process always succeeds.
    std::process::exit(0);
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

    #[cfg(unix)]
    #[test]
    fn capture_parent_returns_the_live_ppid() {
        assert_eq!(capture_parent(), Some(current_ppid()));
    }

    #[cfg(windows)]
    #[test]
    #[allow(unsafe_code)]
    fn capture_parent_opens_a_live_parent_handle() {
        use std::os::windows::io::AsRawHandle;
        let captured = capture_parent().expect("the test runner has a live parent");
        // SAFETY: the handle is owned by `captured` and outlives the call; a
        // zero timeout polls instead of waiting.
        let status = unsafe {
            windows_sys::Win32::System::Threading::WaitForSingleObject(
                captured.handle.as_raw_handle(),
                0,
            )
        };
        const WAIT_TIMEOUT: u32 = 258;
        assert_eq!(status, WAIT_TIMEOUT, "live parent must not be signaled");
    }
}
