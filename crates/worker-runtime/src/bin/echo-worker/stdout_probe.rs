//! Native stdout writes used by the startup handshake contract.

/// Write `text` straight to fd 1, bypassing Rust's buffered stdout — the way a
/// native inference library emits init logs during setup. Only reached when
/// `ECHO_SETUP_FD1_NOISE` is set.
#[allow(unsafe_code)]
pub(crate) fn write_fd1(text: &str) {
    #[cfg(unix)]
    {
        let bytes = text.as_bytes();
        // SAFETY: fd 1 is the process stdout; the pointer and length describe a
        // live slice for the duration of the call. Short writes and errors are
        // ignored — this is a best-effort test probe.
        unsafe {
            libc::write(1, bytes.as_ptr().cast(), bytes.len());
        }
    }
    #[cfg(windows)]
    {
        let bytes = text.as_bytes();
        extern "C" {
            fn _write(fd: i32, buffer: *const core::ffi::c_void, count: u32) -> i32;
        }
        // SAFETY: CRT fd 1 is process stdout and the byte slice outlives the
        // call. Short writes and errors are ignored by this test probe.
        unsafe {
            _write(
                1,
                bytes.as_ptr().cast(),
                u32::try_from(bytes.len()).unwrap_or(u32::MAX),
            );
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = text;
    }
}
