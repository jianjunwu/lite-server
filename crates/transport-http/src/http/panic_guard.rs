//! Panic containment at the unary HTTP request boundary.
//!
//! axum/hyper do not catch panics for you (see transport-common
//! `shutdown.rs`): a panic in a unary handler, codec, or use case unwinds
//! out of the request task and takes the connection task down with it,
//! leaving the client with a reset connection instead of a response. This
//! layer wraps the request future in `catch_unwind` and renders the
//! canonical internal-error response instead: 500 with the `internal_error`
//! machine code and the sanitized "internal server error" message
//! (`AppError::Internal` never echoes its payload to the wire). The panic
//! itself is logged at ERROR with the request context so it stays
//! diagnosable.
//!
//! Scope: unary endpoints only. The streaming surfaces — SSE (`/events`,
//! `/generate_stream`, `/decoupled`), WebSocket (`/stream`,
//! `/decoupled-stream`), and h2 `/bidi` — contain panics inside their
//! response bodies, which are produced AFTER the handler future this layer
//! wraps has completed; the path classification below keeps the layer off
//! those routes so the two mechanisms never stack. The `/v1` handlers stay
//! covered: they either produce a unary body or hand off to the contained
//! SSE body, and only their (unary) open phase runs inside this future.

use crate::error::AppError;
use crate::http::api_error::ProtocolError;
use crate::protocol::ApiProtocol;
use axum::extract::Request;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Router;
use futures::FutureExt;
use std::panic::AssertUnwindSafe;

/// Path tails of the streaming routes the codecs declare (codec-native:
/// `events`/`stream`/`decoupled`/`decoupled-stream`/`bidi`; codec-kserve:
/// `generate_stream`). Bare and `/versions/{v}` variants end with the same
/// tail. A custom `@route` whose tail collides (e.g. `a/stream`) is
/// conservatively excluded too: its streaming body carries its own
/// containment, and an uncontained open-phase panic there is no worse than
/// the status quo ante.
const STREAMING_TAILS: [&str; 6] = [
    "/events",
    "/generate_stream",
    "/decoupled",
    "/decoupled-stream",
    "/stream",
    "/bidi",
];

fn is_streaming_path(path: &str) -> bool {
    STREAMING_TAILS.iter().any(|tail| path.ends_with(tail))
}

/// Apply the unary panic-containment layer to a router. Route composition
/// (`create_routes`) mounts it once so every unary route — the static admin
/// plane, the codec-mounted data plane, and the custom-route fallback — is
/// covered without per-handler boilerplate.
pub(crate) fn with_unary_panic_containment<S>(router: Router<S>) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    router.layer(axum::middleware::from_fn(unary_panic_containment))
}

async fn unary_panic_containment(request: Request, next: Next) -> Response {
    if is_streaming_path(request.uri().path()) {
        return next.run(request).await;
    }
    let method = request.method().clone();
    let path = request.uri().path().to_string();
    // Filled by the outer observability middleware in production; absent in
    // bare-router tests.
    let request_id = request
        .extensions()
        .get::<crate::request_context::RequestId>()
        .map(|id| id.as_str().to_string());
    match AssertUnwindSafe(next.run(request)).catch_unwind().await {
        Ok(response) => response,
        Err(payload) => {
            crate::metrics::prometheus::record_panic("http_unary");
            // The payload can carry internal state — log it, never echo it.
            let panic = payload
                .downcast_ref::<&str>()
                .map(|s| (*s).to_string())
                .or_else(|| payload.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "<non-string panic payload>".to_string());
            tracing::error!(
                method = %method,
                path = %path,
                request_id = request_id.as_deref().unwrap_or(""),
                panic = %panic,
                "contained a panic in a unary HTTP handler"
            );
            // Parity with route_fallback: KServe dataplane URLs get the
            // flat `{"error": ...}` body, everything else the Legacy
            // envelope.
            let protocol = if path.starts_with("/v2/") {
                ApiProtocol::Kserve
            } else {
                ApiProtocol::Legacy
            };
            ProtocolError {
                error: AppError::Internal(format!("unary handler panicked: {panic}")),
                protocol,
            }
            .into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request as HttpRequest, StatusCode};
    use axum::routing::get;
    use tower::ServiceExt;

    // Explicit return types: a bare `panic!()` async block trips the
    // never-type-fallback lint on the Handler bound.
    async fn kserve_panic() -> &'static str {
        panic!("kserve boom")
    }

    async fn legacy_panic() -> &'static str {
        panic!("legacy boom")
    }

    async fn streaming_panic() -> &'static str {
        panic!("streaming boom")
    }

    fn guarded_router() -> Router {
        let router = Router::new()
            .route("/v2/models/m/infer", axum::routing::post(kserve_panic))
            .route("/v1/chat/completions", axum::routing::post(legacy_panic))
            .route("/v2/models/m/events", axum::routing::post(streaming_panic))
            .route("/health", get(|| async { "ok" }));
        with_unary_panic_containment(router)
    }

    async fn body_string(response: Response) -> String {
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    /// A panicking unary handler must surface the canonical internal-error
    /// shape (KServe flat body on /v2 paths) and the server must keep
    /// serving afterwards.
    #[tokio::test]
    async fn panicking_unary_handler_returns_500_and_server_survives() {
        let panic_counter =
            || crate::metrics::prometheus::PANICS_TOTAL.with_label_values(&["http_unary"]);
        let before = panic_counter().get();
        let app = guarded_router();
        let response = app
            .clone()
            .oneshot(
                HttpRequest::builder()
                    .method("POST")
                    .uri("/v2/models/m/infer")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert!(
            panic_counter().get() >= before + 1.0,
            "a contained unary panic must be counted"
        );
        let body = body_string(response).await;
        assert_eq!(body, r#"{"error":"internal server error"}"#);
        assert!(
            !body.contains("boom"),
            "the panic payload must never reach the wire: {body}"
        );

        // The same router keeps serving subsequent requests.
        let response = app
            .oneshot(
                HttpRequest::builder()
                    .uri("/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    /// Non-/v2 paths render the Legacy envelope with the `internal_error`
    /// machine code.
    #[tokio::test]
    async fn panicking_unary_handler_renders_legacy_envelope_off_v2() {
        let response = guarded_router()
            .oneshot(
                HttpRequest::builder()
                    .method("POST")
                    .uri("/v1/chat/completions")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = body_string(response).await;
        assert_eq!(
            body,
            r#"{"error":{"code":"internal_error","message":"internal server error","param":null,"type":"server_error"}}"#
        );
    }

    /// Streaming routes are excluded from this layer — their bodies own
    /// containment. A panic in a streaming handler's open phase must
    /// therefore still unwind through the middleware (no double-wrap).
    #[tokio::test]
    async fn streaming_paths_pass_through_uncontained() {
        let result = AssertUnwindSafe(
            guarded_router().oneshot(
                HttpRequest::builder()
                    .method("POST")
                    .uri("/v2/models/m/events")
                    .body(Body::empty())
                    .unwrap(),
            ),
        )
        .catch_unwind()
        .await;
        assert!(
            result.is_err(),
            "a streaming-route panic must NOT be contained by the unary layer"
        );
    }

    #[test]
    fn streaming_path_classification() {
        for streaming in [
            "/v2/models/m/events",
            "/v2/models/m/versions/2/events",
            "/v2/models/m/generate_stream",
            "/v2/models/m/decoupled",
            "/v2/models/m/decoupled-stream",
            "/v2/models/m/stream",
            "/v2/models/m/versions/2/stream",
            "/v2/models/m/bidi",
        ] {
            assert!(is_streaming_path(streaming), "{streaming} must be excluded");
        }
        for unary in [
            "/v2/models/m/infer",
            "/v2/models/m/generate",
            "/v1/chat/completions",
            "/v1/models",
            "/health",
            "/v2/repository/index",
            // A model named `mystream` does not end with `/stream`.
            "/v2/models/mystream/infer",
        ] {
            assert!(!is_streaming_path(unary), "{unary} must stay contained");
        }
    }

    /// Integration anchor: production route composition actually mounts the
    /// wrapper (a bare-router test above cannot prove that).
    #[test]
    fn create_routes_mounts_the_containment_layer() {
        let source = include_str!("routes.rs");
        let production = &source[..source.find("#[cfg(test)]").unwrap_or(source.len())];
        assert!(
            production.contains("with_unary_panic_containment"),
            "create_routes must route every unary endpoint through the panic-containment layer"
        );
    }
}
