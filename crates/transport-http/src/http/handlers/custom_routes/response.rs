use super::*;
use serde_json::json;
use std::convert::Infallible;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::warn;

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
                    let out = is_sse.then(|| bytes::Bytes::from(sse_frame(e.message.as_bytes())));
                    (out, true)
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
    if start.status_code > 0 {
        if let Ok(sc) = axum::http::StatusCode::from_u16(start.status_code as u16) {
            builder = builder.status(sc);
        }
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
        if single.status_code > 0 {
            if let Ok(sc) = axum::http::StatusCode::from_u16(single.status_code as u16) {
                builder = builder.status(sc);
            }
        }
        let builder = inject_response_headers(builder, &single.headers);
        return builder
            .body(axum::body::Body::from(single.data.to_vec()))
            .map_err(|e| AppError::Internal(format!("build response: {}", e)));
    }

    // Worker exception: status.message holds the HTTP status, data = error JSON.
    let msg = single
        .status
        .as_ref()
        .filter(|s| !s.message.is_empty())
        .map(|s| s.message.clone())
        .unwrap_or_else(|| "500".to_string());
    if let Ok(http_status) = msg.parse::<u16>() {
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
        Err(AppError::ModelError(Box::new(
            crate::error::ModelErrorData {
                status_code: http_status,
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
        )))
    } else {
        Err(AppError::WorkerCrashed(msg))
    }
}
