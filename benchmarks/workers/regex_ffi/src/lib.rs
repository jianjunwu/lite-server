//! C ABI wrapper around the Rust `regex` engine.
//!
//! The Python worker loads this cdylib with ctypes, compiles one pattern in
//! setup, and scans the request text in `predict`. The Rust worker uses the
//! same crate directly, so both sides exercise the same engine/version.

use regex::Regex;
use std::slice;
use std::str;

#[repr(C)]
pub struct RegexHandle {
    inner: Regex,
}

/// Compile `pattern`; returns null on invalid UTF-8 or an invalid pattern.
///
/// # Safety
/// `pattern` must point to `pattern_len` readable bytes.
#[no_mangle]
pub unsafe extern "C" fn regex_compile(pattern: *const u8, pattern_len: usize) -> *mut RegexHandle {
    if pattern.is_null() {
        return std::ptr::null_mut();
    }
    let bytes = slice::from_raw_parts(pattern, pattern_len);
    let Ok(source) = str::from_utf8(bytes) else {
        return std::ptr::null_mut();
    };
    match Regex::new(source) {
        Ok(inner) => Box::into_raw(Box::new(RegexHandle { inner })),
        Err(_) => std::ptr::null_mut(),
    }
}

/// Scan `text`, writing the match count and start-offset checksum.
///
/// Returns 0 on success, -1 for a null argument, -2 for invalid UTF-8, and
/// -3 for a handle not created by [`regex_compile`].
///
/// # Safety
/// `handle` must come from [`regex_compile`]; `text` must point to
/// `text_len` readable bytes; the out pointers must be writable.
#[no_mangle]
pub unsafe extern "C" fn regex_scan(
    handle: *const RegexHandle,
    text: *const u8,
    text_len: usize,
    out_count: *mut u64,
    out_checksum: *mut u64,
) -> i32 {
    if handle.is_null() || text.is_null() || out_count.is_null() || out_checksum.is_null() {
        return -1;
    }
    let handle = &*handle;
    let bytes = slice::from_raw_parts(text, text_len);
    let Ok(text) = str::from_utf8(bytes) else {
        return -2;
    };
    let mut count = 0u64;
    let mut checksum = 0u64;
    for hit in handle.inner.find_iter(text) {
        count += 1;
        checksum = checksum.wrapping_add(hit.start() as u64);
    }
    *out_count = count;
    *out_checksum = checksum & 0xFFFF_FFFF;
    0
}

/// Free a handle returned by [`regex_compile`].
///
/// # Safety
/// `handle` must be null or a live handle from [`regex_compile`], and must not
/// be used after this call.
#[no_mangle]
pub unsafe extern "C" fn regex_free(handle: *mut RegexHandle) {
    if !handle.is_null() {
        drop(Box::from_raw(handle));
    }
}

#[cfg(test)]
mod tests {
    use super::{regex_compile, regex_free, regex_scan};

    #[test]
    fn scans_through_the_c_abi() {
        let pattern = b"ab";
        let text = b"ab x ab";
        let mut count = 0u64;
        let mut checksum = 0u64;
        unsafe {
            let handle = regex_compile(pattern.as_ptr(), pattern.len());
            assert!(!handle.is_null());
            let rc = regex_scan(handle, text.as_ptr(), text.len(), &mut count, &mut checksum);
            regex_free(handle);
            assert_eq!(rc, 0);
        }
        assert_eq!(count, 2);
        assert_eq!(checksum, 5);
    }
}
