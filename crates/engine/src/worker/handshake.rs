//! Bounded ready-handshake reading shared by the initial spawn and respawn.

use super::protocol::{HandshakeParseError, WorkerHandshake};
use crate::error::AppError;
use std::time::Duration;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt};
use tokio::time::timeout;

/// Upper bound on a worker's ready handshake line. The line is a small JSON
/// object; a worker that writes this many bytes without a newline is broken
/// or hostile. The old bare `read_line` buffered without bound, so such a
/// worker could exhaust core memory before `startup_timeout` fired.
pub(super) const READY_LINE_CAP_BYTES: usize = 64 * 1024;

/// What the bounded read found.
pub(super) enum ReadyLineRead {
    /// EOF before any byte: the worker exited before the handshake.
    Eof,
    /// A newline-terminated line was read into the caller's buffer.
    Line,
    /// The line exceeded the cap without a newline. Only the bounded prefix
    /// was buffered; the handshake must fail rather than parse a truncation.
    TooLong,
}

/// The handshake outcome after a successful (or diagnostic) line read.
pub(super) enum ReadyOutcome {
    Ready(WorkerHandshake),
    ExitedBeforeReady,
    LineTooLong,
}

/// Read ONE handshake line, capping the buffered bytes at `cap`.
///
/// Reads into the caller's buffer incrementally, so a caller that wraps this
/// in a timeout still sees the partial line for diagnostics when the read is
/// cancelled.
pub(super) async fn read_ready_line_bounded<R>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    cap: usize,
) -> std::io::Result<ReadyLineRead>
where
    R: AsyncBufRead + Unpin,
{
    buf.clear();
    let n = (&mut *reader)
        .take(cap as u64 + 1)
        .read_until(b'\n', buf)
        .await?;
    if n == 0 {
        return Ok(ReadyLineRead::Eof);
    }
    if !buf.ends_with(b"\n") {
        return Ok(ReadyLineRead::TooLong);
    }
    Ok(ReadyLineRead::Line)
}

/// Wait for (bounded by `startup_timeout`) and parse the ready handshake.
///
/// I/O, timeout, invalid-UTF-8, and parse failures become [`AppError`]s with
/// `context` (the worker identity) attached. `ExitedBeforeReady` and
/// `LineTooLong` are diagnostic outcomes the caller turns into a crash error
/// with its own stderr tail.
pub(super) async fn await_ready<R>(
    reader: &mut R,
    ready_line: &mut Vec<u8>,
    startup_timeout: Duration,
    context: &str,
) -> Result<ReadyOutcome, AppError>
where
    R: AsyncBufRead + Unpin,
{
    let outcome = match timeout(
        startup_timeout,
        read_ready_line_bounded(reader, ready_line, READY_LINE_CAP_BYTES),
    )
    .await
    {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(e)) => return Err(AppError::Io(e)),
        Err(_) => {
            return Err(AppError::InferenceTimeout(
                "worker startup timeout".to_string(),
            ))
        }
    };
    Ok(match outcome {
        ReadyLineRead::Eof => ReadyOutcome::ExitedBeforeReady,
        ReadyLineRead::TooLong => ReadyOutcome::LineTooLong,
        ReadyLineRead::Line => {
            let text = String::from_utf8(std::mem::take(ready_line)).map_err(|e| {
                AppError::Internal(format!("worker ready line is not valid UTF-8: {e}"))
            })?;
            WorkerHandshake::parse(text.trim())
                .map(ReadyOutcome::Ready)
                .map_err(|e| parse_error(context, e))?
        }
    })
}

/// Map a handshake parse failure onto the load/respawn error surface with the
/// worker context attached. A malformed JSON line is an internal protocol
/// failure; every other parse failure is actionable configuration (backend
/// mismatch, unsupported version, missing `protocol_version`).
pub(super) fn parse_error(context: &str, error: HandshakeParseError) -> AppError {
    match error {
        HandshakeParseError::Json { .. } => AppError::Internal(error.to_string()),
        _ => AppError::Config(format!("{context}: {error}")),
    }
}

/// Crash message for a worker that exited before writing its handshake.
pub(super) fn exited_before_ready_message(stderr_tail: &str) -> String {
    let stderr_tail = stderr_tail.trim();
    if stderr_tail.is_empty() {
        "worker exited before ready".to_string()
    } else {
        format!("worker exited before ready: {stderr_tail}")
    }
}

/// Crash message for a ready line that exceeded the cap.
pub(super) fn line_too_long_message(context: &str, stderr_tail: &str) -> String {
    let stderr_tail = stderr_tail.trim();
    format!(
        "{context} ready line exceeded {READY_LINE_CAP_BYTES} bytes without a newline{}",
        if stderr_tail.is_empty() {
            String::new()
        } else {
            format!(": {stderr_tail}")
        }
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    /// A normal handshake line is returned intact and the reader stops at
    /// its newline.
    #[tokio::test]
    async fn read_ready_line_bounded_returns_a_normal_line() {
        let mut cursor = std::io::Cursor::new(b"{\"status\":\"ready\"}\nafter\n".to_vec());
        let mut buf = Vec::new();
        let outcome = read_ready_line_bounded(&mut cursor, &mut buf, 1024)
            .await
            .unwrap();
        assert!(matches!(outcome, ReadyLineRead::Line));
        assert_eq!(buf, b"{\"status\":\"ready\"}\n");
    }

    /// A line that never reaches a newline within the cap must fail the
    /// handshake rather than buffer an unbounded line.
    #[tokio::test]
    async fn read_ready_line_bounded_rejects_an_overlong_line() {
        let cap = 64;
        let huge = "x".repeat(4 * 1024 * 1024);
        let mut cursor = std::io::Cursor::new(format!("{huge}\nok\n").into_bytes());
        let mut buf = Vec::new();
        let outcome = read_ready_line_bounded(&mut cursor, &mut buf, cap)
            .await
            .unwrap();
        assert!(matches!(outcome, ReadyLineRead::TooLong));
        assert!(
            buf.len() <= cap + 1,
            "an overlong ready line must stay bounded, got {} bytes",
            buf.len()
        );
    }

    /// EOF before any byte is reported as such (worker exited before ready).
    #[tokio::test]
    async fn read_ready_line_bounded_reports_eof() {
        let mut cursor = std::io::Cursor::new(Vec::new());
        let mut buf = Vec::new();
        let outcome = read_ready_line_bounded(&mut cursor, &mut buf, 1024)
            .await
            .unwrap();
        assert!(matches!(outcome, ReadyLineRead::Eof));
        assert!(buf.is_empty());
    }

    /// A line that fits exactly (newline as the last byte within the cap) is
    /// accepted; only a missing newline past the cap is an error.
    #[tokio::test]
    async fn read_ready_line_bounded_accepts_an_exact_fit() {
        let cap = 8;
        let mut cursor = std::io::Cursor::new(b"1234567\n".to_vec());
        let mut buf = Vec::new();
        let outcome = read_ready_line_bounded(&mut cursor, &mut buf, cap)
            .await
            .unwrap();
        assert!(matches!(outcome, ReadyLineRead::Line));
        assert_eq!(buf, b"1234567\n");
    }

    /// The handshake is refused, with no unbounded buffering, when a worker
    /// writes an oversized line and then a valid ready line.
    #[tokio::test]
    async fn await_ready_fails_on_an_overlong_ready_line() {
        let huge = "x".repeat(READY_LINE_CAP_BYTES + 1024);
        let mut input = huge.into_bytes();
        input.extend_from_slice(b"\n{\"status\":\"ready\",\"worker_id\":0}\n");
        let mut cursor = std::io::Cursor::new(input);
        let mut buf = Vec::new();
        let outcome = await_ready(&mut cursor, &mut buf, Duration::from_secs(1), "worker 0")
            .await
            .expect("the overlong line is a diagnostic outcome, not an IO error");
        assert!(matches!(outcome, ReadyOutcome::LineTooLong));
    }

    /// A valid ready line reaches the parser; the rest of stdout stays in the
    /// reader for the post-handshake drain.
    #[tokio::test]
    async fn await_ready_parses_a_valid_line_and_leaves_the_rest() {
        let mut cursor =
            std::io::Cursor::new(b"{\"status\":\"ready\",\"worker_id\":0}\nnoise\n".to_vec());
        let mut buf = Vec::new();
        let outcome = await_ready(&mut cursor, &mut buf, Duration::from_secs(1), "worker 0")
            .await
            .expect("valid handshake");
        match outcome {
            ReadyOutcome::Ready(handshake) => assert!(handshake.is_ready()),
            _ => panic!("expected a parsed ready handshake"),
        }
        let mut rest = Vec::new();
        cursor.read_to_end(&mut rest).await.unwrap();
        assert_eq!(rest, b"noise\n");
    }
}
