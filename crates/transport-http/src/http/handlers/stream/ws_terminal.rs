//! Bounded WebSocket terminal sends.
//!
//! Callers still hold the admission / in-flight / ensemble guards, so a peer
//! that stopped reading must not park the teardown on an unbounded send.

use super::{streaming, ws_coded_error_frame};
use crate::error::AppError;
use axum::extract::ws::{Message, WebSocket};
use futures::SinkExt;

/// WS error frame + close (the connection already upgraded — there is no
/// HTTP status code; the error JSON is the client contract). Contractual
/// close codes: unsupported-combination/protocol 1003, over-limit 1009,
/// server-side 1011; the error JSON is `{error:{code,message}}`.
pub(super) async fn send_error(
    sink: &mut futures::stream::SplitSink<WebSocket, Message>,
    e: &AppError,
) {
    let code: u16 = match e {
        AppError::PayloadTooLarge { .. } => 1009,
        AppError::InvalidRequestBody(_)
        | AppError::Validation(_)
        | AppError::InvalidQueryParam(_)
        | AppError::UnsupportedMediaType(_) => 1003,
        _ => 1011,
    };
    // The close reason distinguishes deadline from
    // idle — InferenceTimeout rides the literal "deadline" (its legacy
    // error_code "timeout" collapsed the two); IdleTimeout's error_code is
    // already "idle_timeout".
    let reason: &str = match e {
        AppError::InferenceTimeout(_) => "deadline",
        _ => e.error_code(),
    };
    // Bounded terminal sends: every caller still holds the admission /
    // in-flight / ensemble guards, so a client that stopped reading must not
    // park the teardown. Both frames share ONE budget — per-frame timeouts
    // would let a stopped reader stretch teardown to two windows past the
    // already-elapsed stream deadline. Frames are best-effort; the guards
    // are released when the shared budget fires.
    let until = tokio::time::Instant::now() + streaming::TERMINAL_SEND_TIMEOUT;
    let _ = tokio::time::timeout_at(
        until,
        sink.send(ws_coded_error_frame(e.error_code(), &e.to_string())),
    )
    .await;
    let _ = tokio::time::timeout_at(
        until,
        sink.send(Message::Close(Some(axum::extract::ws::CloseFrame {
            code,
            reason: reason.to_string().into(),
        }))),
    )
    .await;
}

/// Bounded graceful close; the caller holds the guards until this returns.
///
/// The explicit normal-close (1000) frame is the contract: `sink.close()`
/// alone emits a codeless Close frame (the peer observes 1005), which clients
/// that branch on 1000 treat as an abnormal disconnect. The sink close still
/// runs to flush the frame and shut the transport down.
pub(super) async fn close<S>(sink: &mut S)
where
    S: futures::Sink<Message> + Unpin,
{
    let until = tokio::time::Instant::now() + streaming::TERMINAL_SEND_TIMEOUT;
    let _ = tokio::time::timeout_at(
        until,
        sink.send(Message::Close(Some(axum::extract::ws::CloseFrame {
            code: 1000,
            reason: String::new().into(),
        }))),
    )
    .await;
    let _ = tokio::time::timeout_at(until, sink.close()).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::channel::mpsc;
    use futures::StreamExt;

    /// The graceful close must put an explicit 1000 frame on the wire before
    /// closing: `Sink::close` alone is codeless (the peer sees 1005).
    #[tokio::test]
    async fn graceful_close_sends_normal_close_frame() {
        let (mut sink, mut sent) = mpsc::unbounded::<Message>();
        close(&mut sink).await;

        let mut codes = Vec::new();
        while let Some(message) = sent.next().await {
            if let Message::Close(frame) = message {
                codes.push(frame.map(|frame| frame.code));
            }
        }
        assert_eq!(
            codes,
            vec![Some(1000)],
            "graceful close must send exactly one Close frame with code 1000"
        );
    }
}
