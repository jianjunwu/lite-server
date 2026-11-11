//! Shared inference span for the HTTP streaming handlers.
//!
//! SSE, WebSocket, and bidi streams carry the same request fields; the only
//! difference is the protocol label. Fields the stream learns after opening
//! are declared empty and recorded by the handler.

pub(super) fn inference_span(
    protocol: &'static str,
    model: &str,
    version: &str,
    request_id: &str,
) -> tracing::Span {
    tracing::info_span!(
        "inference",
        protocol,
        model = %model,
        version = %version,
        request_id = %request_id,
        route = "/predict",
        pinned_version = tracing::field::Empty,
        trace_id = tracing::field::Empty,
        span_id = tracing::field::Empty,
        body_bytes = tracing::field::Empty,
        body_kind = tracing::field::Empty,
        stream_id = tracing::field::Empty,
        worker_id = tracing::field::Empty,
        attempt = tracing::field::Empty,
    )
}
