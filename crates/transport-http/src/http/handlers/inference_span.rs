//! Shared unary inference span.

pub(super) fn inference_span(
    protocol: &'static str,
    model: &str,
    version: Option<&str>,
    request_id: &str,
    route: &str,
) -> tracing::Span {
    tracing::info_span!(
        "inference",
        protocol,
        model = %model,
        version = version.unwrap_or("auto"),
        request_id = %request_id,
        route = %route,
        pinned_version = tracing::field::Empty,
        body_bytes = tracing::field::Empty,
        body_kind = tracing::field::Empty,
        worker_id = tracing::field::Empty,
        attempt = tracing::field::Empty,
    )
}
