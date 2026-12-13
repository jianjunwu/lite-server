use super::*;
use serde_json::json;
use std::convert::Infallible;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::{error, warn};

/// Bound on waiting for a route call's first reply frame (unary or stream
/// start). Mirrors the transport's unary response timeout.
pub(super) const ROUTE_FIRST_FRAME_TIMEOUT: Duration = Duration::from_secs(60);

/// The handler picks the reply shape: a plain/Response result answers with
/// one SingleResponse; a StreamingResponse result answers with a
/// start→chunks→done frame sequence. Await the first arrival, bounded by
/// the caller like a unary send so a dead worker can't hang the request.
pub(super) enum RouteReply {
    Unary(Option<pb::Response>),
    Stream(pb::StreamResponse),
}

/// Race the first arrival of the unary reply vs. the first stream frame.
///
/// `biased` polls the chunk channel FIRST: when the whole frame sequence
/// (start→…→done) lands before this task is scheduled, the actor has
/// already dropped the unary sender (freed on stream done), making both
/// arms ready — an unbiased select! would flip a coin and return
/// Unary(None) → spurious WorkerCrashed 500. With biased, buffered frames
/// always win; the unary arm only fires when no frame ever arrived (the
/// unary reply path, where delivering it frees the unused stream route and
/// closes the chunk channel with nothing sent).
pub(super) async fn first_route_reply(
    resp_rx: tokio::sync::oneshot::Receiver<pb::Response>,
    chunk_rx: &mut mpsc::Receiver<pb::StreamResponse>,
) -> RouteReply {
    let mut resp_rx = resp_rx;
    tokio::select! {
        biased;
        frame = chunk_rx.recv() => match frame {
            Some(f) => RouteReply::Stream(f),
            None => RouteReply::Unary((&mut resp_rx).await.ok()),
        },
        unary = &mut resp_rx => RouteReply::Unary(unary.ok()),
    }
}

/// Build the HTTP response for a streaming route reply. The `start` frame
/// carries the handler-chosen status/headers/media_type; subsequent `chunk`
/// frames form the body. For `text/event-stream` each chunk is framed as one
/// SSE event; other media types pass chunk bytes through verbatim. A
/// mid-stream `error` frame ends the body (as a final SSE event in SSE
/// mode), since the status line is already on the wire.
///
/// The admission guard rides the body: the slot is released when the stream
/// ends.
#[allow(clippy::too_many_arguments)] // The arguments are one request's response shape and lifetime guards.
pub(super) fn build_route_stream_http_response(
    start: pb::StreamStart,
    chunk_rx: mpsc::Receiver<pb::StreamResponse>,
    deadline: Option<Instant>,
    idle: Option<Duration>,
    first_chunk_deadline: Option<Instant>,
    callback_runner: std::sync::Arc<crate::callback::CallbackRunner>,
    req_ctx: crate::callback::InferenceContext,
    open_time: Instant,
    admission_guard: Option<crate::admission::AdmissionGuard>,
    // The worker client and route uid arm the cancel-on-drop guard: a route
    // stream must cancel the worker-side generator on every non-terminal exit,
    // like the SSE/WS/gRPC/bidi adapters.
    cancel_client: std::sync::Arc<crate::transport::zmq::WorkerZmqClient>,
    stream_id: String,
    inflight_guard: Option<crate::streaming::StreamInflightGuard>,
) -> Result<Response, AppError> {
    let is_sse = start.media_type.starts_with("text/event-stream");
    let content_type = if start.media_type.is_empty() {
        "text/event-stream"
    } else {
        start.media_type.as_str()
    };
    // Thread the callback context through the unfold state so the terminal
    // frame fires InferenceResponse exactly once with the FULL open→terminal
    // elapsed — aligned with SSE/WS. Firing on the Start frame (the old
    // behavior) reported only cold-start latency and fired before the body
    // had streamed.
    //
    // Cancel the worker-side generator on every non-terminal exit (client
    // disconnect, deadline/idle reclaim, unexpected frame) — the guard drops
    // armed unless a terminal frame or channel close disarms it.
    let guard = crate::streaming::StreamCancelGuard::armed(cancel_client, stream_id);

    // The guards and the TIME LIMITS live in this forward task — the task that
    // consumes the stream's chunks — never in the response body.
    //
    // That placement IS the fix for a resource pin. hyper only polls a response
    // body while it can write to the client, so timers living inside the body
    // future are unreachable once the client stops reading: a stalled reader
    // pinned the admission slot, the per-slot in-flight count and the
    // worker-side generator for as long as the connection was held, and neither
    // the idle budget nor the client's own deadline could fire. Every other
    // streaming adapter (SSE, WS, gRPC server-stream/bidi/decoupled) already
    // splits it exactly this way — a detached task reads from the worker and
    // bounds its SEND with `send_bounded(deadline, idle)`, while the body is a
    // plain channel stream. Backpressure from a stalled reader now lands on
    // `send_bounded` here, where the same bound applies, instead of freezing
    // the timers. (`StreamInflightGuard`'s doc states the invariant.)
    //
    // The channel is bounded so the task cannot buffer without limit; a full
    // channel parks the task in `send_bounded` until that bound fires.
    let (out_tx, out_rx) = mpsc::channel::<Result<bytes::Bytes, Infallible>>(64);
    tokio::spawn(async move {
        // Held for this task's lifetime and dropped on every exit shape — a
        // panic unwinds out of here and drops them too, and the armed
        // cancel guard drops with them, so the worker-side generator is
        // cancelled either way.
        let _admission_guard = admission_guard;
        let _inflight_guard = inflight_guard;
        let mut guard = guard;
        let mut rx = chunk_rx;
        let mut first_chunk_deadline = first_chunk_deadline;
        loop {
            // The overall deadline / chunk-idle bound this recv. A reclaim is
            // NOT a channel close: the worker may still be generating, so it
            // keeps the guard armed (cancel on drop).
            //
            // `closed()` races the receive so a client that goes away is noticed
            // IMMEDIATELY — the body dropping closes the channel — rather than
            // whenever the worker next speaks. Without it a silent worker would
            // park this task in `recv_chunk` and the cancel-on-disconnect
            // contract would only be honoured on a later frame or when the
            // recv bound fired, which is never when both bounds are disabled.
            let (frame, reclaimed) = tokio::select! {
                biased;
                _ = out_tx.closed() => {
                    break;
                }
                received = crate::streaming::recv_chunk(&mut rx, deadline, idle, first_chunk_deadline) => {
                    match received {
                        Ok(Some(f)) => (Some(f), false),
                        Ok(None) => (None, false), // worker closed the stream
                        Err(elapsed) => {
                            tracing::warn!(?elapsed, "route stream closed: deadline/idle elapsed");
                            (None, true)
                        }
                    }
                }
            };

            // The first frame arrived; the first-chunk bound no longer applies.
            if frame.is_some() {
                first_chunk_deadline = None;
            }

            // Bytes to deliver (if any) and whether the stream ends after them.
            let (out, terminal) = match frame.map(|f| f.payload) {
                Some(Some(pb::stream_response::Payload::Chunk(c))) => {
                    let data = if is_sse {
                        sse_frame(&c.data)
                    } else {
                        c.data.to_vec()
                    };
                    (Some(bytes::Bytes::from(data)), false)
                }
                Some(Some(pb::stream_response::Payload::Error(e))) => {
                    warn!("route stream error: {}", e.message);
                    // Terminal frame → fire the response callback (full elapsed).
                    guard.disarm();
                    crate::callback::fire_inference_response(&callback_runner, &req_ctx, open_time);
                    (stream_error_body(&e.message, is_sse), true)
                }
                // Done or channel closed: the worker already ended its side —
                // disarm, no cancel.
                Some(Some(pb::stream_response::Payload::Done(_))) | None if !reclaimed => {
                    guard.disarm();
                    crate::callback::fire_inference_response(&callback_runner, &req_ctx, open_time);
                    (None, true)
                }
                // Deadline/idle reclaim or an unexpected frame — terminal for us,
                // but the worker may still be generating: the armed guard
                // cancels on drop.
                _ => {
                    crate::callback::fire_inference_response(&callback_runner, &req_ctx, open_time);
                    (None, true)
                }
            };

            if let Some(out) = out {
                // Bound the SEND by the same min(deadline, idle) the receive
                // uses: a reader that stops draining must trip the same reclaim
                // as a worker that stops producing.
                let delivered = matches!(
                    crate::streaming::send_bounded(deadline, idle, out_tx.send(Ok(out))).await,
                    crate::streaming::SendOutcome::Sent(Ok(()))
                );
                if !delivered {
                    break;
                }
            }
            if terminal {
                break;
            }
        }
        // `out_tx` drops here, which ends the body stream.
    });

    // No timers and no guards in the body on purpose — see above. A stalled
    // reader can only block this receive, which is harmless: the forward task
    // owns the lifetime.
    let body = futures::stream::unfold(out_rx, |mut rx| async move {
        rx.recv().await.map(|chunk| (chunk, rx))
    });
    let mut builder = Response::builder().header("content-type", content_type);
    if let Some(sc) = validated_status(start.status_code) {
        builder = builder.status(sc);
    }
    let builder = inject_response_headers(builder, &start.headers);
    builder
        .body(axum::body::Body::from_stream(body))
        .map_err(|e| AppError::Internal(format!("build response: {}", e)))
}

/// Frame one payload as an SSE event: every line becomes its own `data:`
/// line (embedded newlines would otherwise corrupt the event stream).
fn sse_frame(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len() + 8);
    for line in data.split(|b| *b == b'\n') {
        out.extend_from_slice(b"data: ");
        out.extend_from_slice(line);
        out.push(b'\n');
    }
    out.push(b'\n');
    out
}

/// Render a mid-stream worker error as an optional body frame. Only SSE
/// streams carry the error in-band: the message is framed as a final event,
/// with authored structured errors keeping their message and unstructured
/// worker exception text sanitized by the shared policy (which also logs the
/// raw text). A raw/binary stream has no in-band error shape, so it ends with
/// no bytes rather than corrupting its payload.
fn stream_error_body(message: &str, is_sse: bool) -> Option<bytes::Bytes> {
    let rendered = super::super::stream_errors::stream_error_message(message);
    is_sse.then(|| bytes::Bytes::from(sse_frame(rendered.as_bytes())))
}

/// Validate a worker-supplied HTTP status code without wrapping: an `i32`
/// outside the status range (or outside 100..=599) is dropped rather than
/// truncated to a smaller, valid-looking code.
fn validated_status(code: i32) -> Option<axum::http::StatusCode> {
    u16::try_from(code)
        .ok()
        .filter(|code| (100..=599).contains(code))
        .and_then(|code| axum::http::StatusCode::from_u16(code).ok())
}

/// Map a worker `SingleResponse` (from a route call) onto an HTTP response.
/// Unlike inference, the body is passed through verbatim (the worker already
/// serialized it; route handlers may produce non-JSON bodies). `status.code`
/// is "Ok" on normal completion; "Error" carries an HTTP status in
/// `status.message` (worker exception path).
pub(super) fn build_route_http_response(single: pb::SingleResponse) -> Result<Response, AppError> {
    let code = single
        .status
        .as_ref()
        .map(|s| s.code.as_str())
        .unwrap_or("Ok");
    if code == "Ok" {
        let content_type = if single.media_type.is_empty() {
            "application/json; charset=utf-8"
        } else {
            &single.media_type
        };
        let mut builder = Response::builder().header("content-type", content_type);
        if let Some(sc) = validated_status(single.status_code) {
            builder = builder.status(sc);
        }
        let builder = inject_response_headers(builder, &single.headers);
        return builder
            .body(axum::body::Body::from(single.data.to_vec()))
            .map_err(|e| AppError::Internal(format!("build response: {}", e)));
    }

    // Worker exception: status.message holds the HTTP status, data = error JSON.
    // Classify like ordinary inference: a 4xx always passes through; a 5xx
    // passes through only for a legacy worker (no origin) or an author-declared
    // outcome (model/cancel). Anything else is a worker failure, so its raw
    // detail must not cross the client boundary.
    let msg = single
        .status
        .as_ref()
        .filter(|s| !s.message.is_empty())
        .map(|s| s.message.clone())
        .unwrap_or_else(|| "500".to_string());
    let origin = single.error_origin.as_deref();
    let http_status = msg.parse::<u16>().ok();
    let passes_through = match http_status {
        Some(status) if (400..500).contains(&status) => true,
        Some(_) => matches!(origin, None | Some("model") | Some("cancel")),
        None => matches!(origin, Some("model") | Some("cancel")),
    };
    if passes_through {
        let status = http_status
            .or_else(|| {
                u16::try_from(single.status_code)
                    .ok()
                    .filter(|code| (400..=599).contains(code))
            })
            .unwrap_or_else(|| if origin == Some("cancel") { 504 } else { 500 });
        let data: serde_json::Value = if single.data.is_empty() {
            json!({})
        } else {
            serde_json::from_slice(&single.data).unwrap_or(json!({}))
        };
        let o = data.get("error");
        let pick = |k: &str| {
            o.and_then(|e| e.get(k))
                .and_then(|v| v.as_str())
                .map(String::from)
        };
        return Err(AppError::ModelError(Box::new(
            crate::error::ModelErrorData {
                status_code: status,
                error_type: pick("type").unwrap_or_else(|| "model_error".to_string()),
                detail: pick("message").unwrap_or_else(|| "model error".to_string()),
                code: pick("code"),
                param: pick("param"),
                headers: if single.headers.is_empty() {
                    None
                } else {
                    Some(single.headers.clone())
                },
            },
        )));
    }
    error!(
        worker_error = %msg,
        worker_error_origin = ?origin,
        "route returned error"
    );
    Err(AppError::WorkerCrashed(msg))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;

    /// Build an error-shaped route reply the way the Python worker does:
    /// `status.message` carries the numeric HTTP status, `status_code` mirrors
    /// it, and `data` is the four-field error envelope.
    fn route_error(
        status_msg: &str,
        status_code: i32,
        origin: Option<&str>,
        detail: &str,
    ) -> pb::SingleResponse {
        let body = json!({
            "error": {
                "type": "model_error",
                "message": detail,
                "code": "nope",
                "param": "inputs[0]",
            }
        });
        pb::SingleResponse {
            data: serde_json::to_vec(&body).unwrap().into(),
            status: Some(pb::Status {
                code: "Error".to_string(),
                message: status_msg.to_string(),
            }),
            status_code,
            media_type: "application/json".to_string(),
            error_origin: origin.map(str::to_string),
            ..Default::default()
        }
    }

    fn expect_error(single: pb::SingleResponse) -> AppError {
        match build_route_http_response(single) {
            Err(error) => error,
            Ok(_) => panic!("expected a route error"),
        }
    }

    fn expect_model_error(single: pb::SingleResponse) -> crate::error::ModelErrorData {
        match expect_error(single) {
            AppError::ModelError(data) => *data,
            other => panic!("expected ModelError, got {other:?}"),
        }
    }

    #[test]
    fn internal_origin_route_500_is_sanitized() {
        let single = route_error("500", 500, Some("internal"), "RuntimeError: secret-token");
        let error = expect_error(single);
        assert!(matches!(error, AppError::WorkerCrashed(_)));
        let message = error.client_message();
        assert_eq!(message, "service temporarily unavailable");
        assert!(!message.contains("secret-token"));
    }

    #[test]
    fn internal_origin_route_422_passes_the_authored_detail_through() {
        let single = route_error("422", 422, Some("internal"), "unprocessable: bad field");
        let data = expect_model_error(single);
        assert_eq!(data.status_code, 422);
        assert_eq!(data.detail, "unprocessable: bad field");
        assert_eq!(data.error_type, "model_error");
    }

    #[test]
    fn model_origin_route_500_passes_through() {
        let single = route_error("500", 500, Some("model"), "authored 500");
        let data = expect_model_error(single);
        assert_eq!(data.status_code, 500);
        assert_eq!(data.detail, "authored 500");
    }

    #[test]
    fn legacy_route_500_without_an_origin_passes_through() {
        let single = route_error("500", 500, None, "legacy detail");
        let data = expect_model_error(single);
        assert_eq!(data.status_code, 500);
        assert_eq!(data.detail, "legacy detail");
    }

    #[test]
    fn out_of_range_status_code_does_not_wrap_to_a_valid_status() {
        let single = pb::SingleResponse {
            data: bytes::Bytes::from_static(b"{}"),
            status: Some(pb::Status {
                code: "Ok".to_string(),
                message: String::new(),
            }),
            status_code: 65940,
            media_type: "application/json".to_string(),
            ..Default::default()
        };
        let response = match build_route_http_response(single) {
            Ok(response) => response,
            Err(error) => panic!("expected an Ok response, got {error:?}"),
        };
        assert_eq!(response.status(), StatusCode::OK);
        assert_ne!(response.status(), StatusCode::NOT_FOUND);
    }

    #[test]
    fn unstructured_stream_error_is_sanitized_on_sse_and_absent_on_raw() {
        let sse = stream_error_body("RuntimeError: secret-token", true).expect("SSE error frame");
        let text = String::from_utf8_lossy(&sse);
        assert!(text.contains("service temporarily unavailable"));
        assert!(!text.contains("secret-token"));
        assert!(!text.contains("RuntimeError"));

        assert!(
            stream_error_body("RuntimeError: secret-token", false).is_none(),
            "raw/binary streams must not append error text to their payload"
        );
    }

    #[test]
    fn structured_stream_error_keeps_the_authored_message_on_sse() {
        let payload = r#"{"error":{"type":"invalid_request_error","message":"bad input"}}"#;
        assert_eq!(
            &stream_error_body(payload, true).expect("SSE error frame")[..],
            &sse_frame(b"bad input")[..]
        );
        assert!(
            stream_error_body(payload, false).is_none(),
            "raw/binary streams must not append error text to their payload"
        );
    }
}
