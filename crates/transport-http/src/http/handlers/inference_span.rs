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
        // OTel GenAI semconv (development stability; names live in
        // engine::telemetry::genai_attrs). Usage is recorded by the handler
        // when the worker reports exact counts.
        "gen_ai.operation.name" = "infer",
        "gen_ai.request.model" = %model,
        "gen_ai.response.model" = version.unwrap_or("auto"),
        "gen_ai.usage.input_tokens" = tracing::field::Empty,
        "gen_ai.usage.output_tokens" = tracing::field::Empty,
        pinned_version = tracing::field::Empty,
        body_bytes = tracing::field::Empty,
        body_kind = tracing::field::Empty,
        worker_id = tracing::field::Empty,
        attempt = tracing::field::Empty,
    )
}
