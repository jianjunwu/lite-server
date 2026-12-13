//! Terminal error frames for send-side deadline/idle truncation.
//!
//! A send-side reclaim ends the stream from the writer while the client may
//! still be attached (it only stopped draining). Without a terminal error the
//! client observes a clean EOF indistinguishable from success, so mirror the
//! receive-side reclaim: emit the protocol's error event/frame under a fixed
//! short timeout (never the already-expired stream budget).

use super::ws_terminal;
use crate::application::ir::ClientProtocol;
use crate::error::AppError;
use crate::http::protocol_adapter::sse_error_event;
use crate::metrics::prometheus::StreamCloseReason;
use crate::streaming::{self, SendOutcome};
use axum::extract::ws::{Message, WebSocket};
use axum::response::sse::Event;
use futures::stream::SplitSink;
use futures::SinkExt;
use std::convert::Infallible;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

/// The kind of send-side bound that truncated the stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Truncation {
    Deadline,
    Idle,
}

impl Truncation {
    pub(super) fn sse_message(self) -> &'static str {
        match self {
            Self::Deadline => "stream closed: deadline exceeded",
            Self::Idle => "stream closed: idle timeout",
        }
    }

    /// The WS terminal error carries the same protocol error code as the
    /// receive-side reclaim: InferenceTimeout rides "timeout", IdleTimeout
    /// stays distinguishable as "idle_timeout".
    pub(super) fn ws_error(self) -> AppError {
        match self {
            Self::Deadline => AppError::InferenceTimeout(self.sse_message().to_string()),
            Self::Idle => AppError::IdleTimeout(self.sse_message().to_string()),
        }
    }

    pub(super) fn close_reason(self) -> StreamCloseReason {
        match self {
            Self::Deadline => StreamCloseReason::Deadline,
            Self::Idle => StreamCloseReason::Idle,
        }
    }
}

/// Send one SSE event under the stream bounds, then report why the forwarder
/// must stop (`None` = the event was delivered and the stream continues).
///
/// On a send-side reclaim the original event was never delivered; a single
/// best-effort terminal error event follows so truncation is visible to the
/// client. `Sent(Err)` means the client is gone, so no terminal frame is sent.
pub(super) async fn send_sse_bounded(
    deadline: Option<Instant>,
    idle: Option<Duration>,
    protocol: ClientProtocol,
    tx: &mpsc::Sender<Result<Event, Infallible>>,
    event: Event,
) -> Option<StreamCloseReason> {
    match streaming::send_bounded(deadline, idle, tx.send(Ok(event))).await {
        SendOutcome::Sent(Ok(())) => None,
        SendOutcome::Sent(Err(_)) => Some(StreamCloseReason::Cancel),
        SendOutcome::Deadline => {
            emit_sse_terminal(protocol, tx, Truncation::Deadline.sse_message()).await;
            Some(Truncation::Deadline.close_reason())
        }
        SendOutcome::Idle => {
            emit_sse_terminal(protocol, tx, Truncation::Idle.sse_message()).await;
            Some(Truncation::Idle.close_reason())
        }
    }
}

async fn emit_sse_terminal(
    protocol: ClientProtocol,
    tx: &mpsc::Sender<Result<Event, Infallible>>,
    message: &str,
) {
    let _ = tokio::time::timeout(
        streaming::TERMINAL_SEND_TIMEOUT,
        tx.send(Ok(sse_error_event(protocol, None, message))),
    )
    .await;
}

/// Send one WS message under the stream bounds, then report why the forwarder
/// must stop (`None` = the message was delivered and the stream continues).
///
/// A send-side reclaim emits the same coded error frame + close the
/// receive-side reclaim does. `Sent(Err)` means the client is gone, so no
/// terminal frame is sent.
pub(super) async fn send_ws_bounded(
    deadline: Option<Instant>,
    idle: Option<Duration>,
    sink: &mut SplitSink<WebSocket, Message>,
    message: Message,
) -> Option<StreamCloseReason> {
    match streaming::send_bounded(deadline, idle, sink.send(message)).await {
        SendOutcome::Sent(Ok(())) => None,
        SendOutcome::Sent(Err(_)) => Some(StreamCloseReason::Cancel),
        SendOutcome::Deadline => {
            ws_terminal::send_error(sink, &Truncation::Deadline.ws_error()).await;
            Some(Truncation::Deadline.close_reason())
        }
        SendOutcome::Idle => {
            ws_terminal::send_error(sink, &Truncation::Idle.ws_error()).await;
            Some(Truncation::Idle.close_reason())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::protocol_adapter::ws_coded_error_frame;
    use axum::response::IntoResponse;
    use tokio_stream::wrappers::ReceiverStream;

    async fn sse_body(rx: mpsc::Receiver<Result<Event, Infallible>>) -> String {
        let response = axum::response::sse::Sse::new(ReceiverStream::new(rx)).into_response();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("drain sse body");
        String::from_utf8_lossy(&bytes).into_owned()
    }

    fn ws_text(message: Message) -> String {
        match message {
            Message::Text(text) => text.to_string(),
            other => panic!("expected a text frame, got {other:?}"),
        }
    }

    /// A deadline that already expired at send time must surface a terminal
    /// error event instead of a clean EOF.
    #[tokio::test]
    async fn sse_deadline_send_emits_terminal_error_event() {
        let (tx, rx) = mpsc::channel::<Result<Event, Infallible>>(4);
        let outcome = send_sse_bounded(
            Some(Instant::now()),
            None,
            ClientProtocol::Native,
            &tx,
            Event::default().data("partial-chunk"),
        )
        .await;
        assert_eq!(outcome, Some(StreamCloseReason::Deadline));
        drop(tx);

        let body = sse_body(rx).await;
        assert!(
            body.contains("stream closed: deadline exceeded"),
            "send-side deadline truncation must emit a terminal error event: {body}"
        );
        assert!(
            !body.contains("partial-chunk"),
            "the event that missed its send must not appear: {body}"
        );
        assert!(
            !body.contains("[DONE]"),
            "truncation must not synthesize DONE: {body}"
        );
    }

    /// A full channel with a stopped reader must surface a terminal error
    /// event once the idle budget fires.
    #[tokio::test]
    async fn sse_idle_send_emits_terminal_error_event() {
        let (tx, rx) = mpsc::channel::<Result<Event, Infallible>>(1);
        tx.send(Ok(Event::default().data("queued-chunk")))
            .await
            .unwrap();

        // Delay the reader so the channel stays full when the idle bound
        // fires; the terminal send then waits for the freed slot.
        let consumer = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            sse_body(rx).await
        });

        let outcome = send_sse_bounded(
            None,
            Some(Duration::from_millis(10)),
            ClientProtocol::Native,
            &tx,
            Event::default().data("blocked-chunk"),
        )
        .await;
        assert_eq!(outcome, Some(StreamCloseReason::Idle));
        drop(tx);

        let body = consumer.await.expect("consumer");
        assert!(
            body.contains("stream closed: idle timeout"),
            "send-side idle truncation must emit a terminal error event: {body}"
        );
        assert!(
            !body.contains("blocked-chunk"),
            "the event that missed its send must not appear: {body}"
        );
        assert!(
            !body.contains("[DONE]"),
            "truncation must not synthesize DONE: {body}"
        );
    }

    #[test]
    fn ws_deadline_maps_to_deadline_error_frame() {
        let error = Truncation::Deadline.ws_error();
        assert!(matches!(error, AppError::InferenceTimeout(_)));
        assert_eq!(
            Truncation::Deadline.close_reason(),
            StreamCloseReason::Deadline
        );

        let text = ws_text(ws_coded_error_frame(error.error_code(), &error.to_string()));
        assert!(
            text.contains("stream closed: deadline exceeded"),
            "WS terminal frame must name the truncation: {text}"
        );
        assert!(
            !text.contains("done"),
            "truncation must not send a Done frame: {text}"
        );
    }

    /// A send-side deadline (already expired when the send starts) must put
    /// the coded error frame and a Close on the wire instead of silently
    /// dropping the socket, which the client would read as a clean EOF.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ws_deadline_send_emits_terminal_error_frame() {
        use axum::extract::ws::WebSocketUpgrade;
        use futures::StreamExt;

        let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel();
        let app = axum::Router::new().route(
            "/ws",
            axum::routing::get(move |ws: WebSocketUpgrade| {
                let done_tx = done_tx.clone();
                async move {
                    ws.on_upgrade(move |socket| async move {
                        let (mut sink, mut stream) = socket.split();
                        let outcome = send_ws_bounded(
                            Some(Instant::now()),
                            None,
                            &mut sink,
                            Message::Text("unread-chunk".into()),
                        )
                        .await;
                        let _ = done_tx.send(outcome);
                        while stream.next().await.is_some() {}
                    })
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ws listener");
        let addr = listener.local_addr().expect("listener addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let (mut client, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws"))
            .await
            .expect("client connect");
        let outcome = done_rx.recv().await.expect("server outcome");
        assert_eq!(outcome, Some(StreamCloseReason::Deadline));

        let mut text = String::new();
        let mut closed = false;
        while let Ok(Some(Ok(message))) =
            tokio::time::timeout(Duration::from_secs(2), client.next()).await
        {
            match message {
                tokio_tungstenite::tungstenite::Message::Text(frame) => text.push_str(&frame),
                tokio_tungstenite::tungstenite::Message::Close(_) => {
                    closed = true;
                    break;
                }
                _ => {}
            }
        }
        server.abort();

        assert!(
            text.contains("stream closed: deadline exceeded"),
            "send-side deadline truncation must emit a terminal error frame: {text}"
        );
        assert!(
            !text.contains("unread-chunk"),
            "the event that missed its send must not appear: {text}"
        );
        assert!(
            closed,
            "the terminal error frame must be followed by a Close"
        );
    }

    #[test]
    fn ws_idle_maps_to_idle_error_frame() {
        let error = Truncation::Idle.ws_error();
        assert!(matches!(error, AppError::IdleTimeout(_)));
        assert_eq!(error.error_code(), "idle_timeout");
        assert_eq!(Truncation::Idle.close_reason(), StreamCloseReason::Idle);

        let text = ws_text(ws_coded_error_frame(error.error_code(), &error.to_string()));
        assert!(
            text.contains("stream closed: idle timeout"),
            "WS terminal frame must name the truncation: {text}"
        );
    }
}
