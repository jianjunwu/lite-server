//! Bounded stderr line scanning shared by the worker loggers.

use tokio::io::{AsyncBufRead, AsyncBufReadExt};

/// Consume bytes through the next newline (or EOF) without buffering them.
///
/// An overlong line is already truncated to the bounded prefix by the caller;
/// its remainder must still be skipped to resynchronize at the next line, but
/// reading it into a `Vec` would make peak memory proportional to the line
/// length. Scanning through `fill_buf`/`consume` touches only the reader's
/// fixed buffer, so memory stays bounded regardless of how long the line is.
pub(super) async fn discard_through_newline<R>(reader: &mut R) -> std::io::Result<()>
where
    R: AsyncBufRead + Unpin,
{
    loop {
        let (found, consumed) = {
            let available = reader.fill_buf().await?;
            if available.is_empty() {
                return Ok(());
            }
            match available.iter().position(|&b| b == b'\n') {
                Some(pos) => (true, pos + 1),
                None => (false, available.len()),
            }
        };
        reader.consume(consumed);
        if found {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The scan consumes through the newline and stops there, leaving the
    /// following data for the next read.
    #[tokio::test]
    async fn discard_through_newline_stops_at_the_newline() {
        let mut reader = std::io::Cursor::new(b"skip me\nkeep me".to_vec());
        tokio::io::AsyncBufReadExt::fill_buf(&mut reader)
            .await
            .unwrap();
        discard_through_newline(&mut reader).await.unwrap();
        let mut rest = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut rest)
            .await
            .unwrap();
        assert_eq!(rest, b"keep me");
    }

    /// EOF without a newline must terminate the scan instead of spinning.
    #[tokio::test]
    async fn discard_through_newline_returns_at_eof() {
        let mut reader = std::io::Cursor::new(b"no trailing newline".to_vec());
        discard_through_newline(&mut reader).await.unwrap();
    }

    /// Scanning a multi-MiB unterminated line must complete; only the reader's
    /// fixed buffer is touched, never a line-sized allocation.
    #[tokio::test]
    async fn discard_through_newline_handles_a_large_line() {
        let mut data = vec![b'x'; 4 * 1024 * 1024];
        data.push(b'\n');
        data.extend_from_slice(b"after");
        let mut reader = std::io::Cursor::new(data);
        discard_through_newline(&mut reader).await.unwrap();
        let mut rest = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut rest)
            .await
            .unwrap();
        assert_eq!(rest, b"after");
    }
}
