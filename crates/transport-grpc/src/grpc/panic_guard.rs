//! Panic containment at the unary gRPC request boundary (0.9.0 gate).
//!
//! tonic spawns each RPC onto the connection task and does not catch
//! panics: a panic in a unary handler, codec, or use case unwinds out of
//! the service future and kills the connection with it, so the client sees
//! a transport error instead of a status. [`UnaryPanicGuard`] wraps the
//! generated tonic service (mounted once per service in
//! `start_grpc_server`, inside the interceptor — tonic's
//! `InterceptedService` rewraps the response body in a private type, so the
//! guard must sit on the generated service whose body type is public) and
//! maps a caught panic to a trailers-only `INTERNAL` status with a generic
//! message — the panic payload and internal state are never echoed; the
//! panic is logged at ERROR with the RPC path.
//!
//! Scope: unary RPCs only. The streaming methods (`StreamInfer`,
//! `DecoupledInfer`, `BidiStream`, and the Admin `UploadModel` /
//! `DownloadModel` stream carriers) own their stream lifecycle — response
//! bodies contain panics in their forward/pump tasks — so
//! [`is_streaming_rpc`] passes those paths through untouched and the two
//! mechanisms never stack.

use futures::FutureExt;
use std::convert::Infallible;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::task::{Context, Poll};
use tonic::server::NamedService;
use tower::Service;

/// Full gRPC paths (`/<package>.<Service>/<Method>`, see
/// `src/proto/liteserver.proto`) of the RPCs that carry a stream on either
/// side. The test below anchors these literals to the generated
/// `NamedService::NAME` constants so a proto package rename fails loudly.
const STREAMING_RPC_PATHS: [&str; 5] = [
    "/liteserver.LiteServer/StreamInfer",
    "/liteserver.LiteServer/DecoupledInfer",
    "/liteserver.LiteServer/BidiStream",
    "/liteserver.Admin/UploadModel",
    "/liteserver.Admin/DownloadModel",
];

fn is_streaming_rpc(path: &str) -> bool {
    STREAMING_RPC_PATHS.contains(&path)
}

/// Tower wrapper that contains panics from the wrapped tonic service's
/// unary RPC futures and renders them as `INTERNAL` (13) with a generic
/// message.
#[derive(Clone)]
pub(crate) struct UnaryPanicGuard<S> {
    inner: S,
}

impl<S> UnaryPanicGuard<S> {
    pub(crate) fn new(inner: S) -> Self {
        Self { inner }
    }
}

impl<S> Service<http::Request<tonic::body::Body>> for UnaryPanicGuard<S>
where
    S: Service<
        http::Request<tonic::body::Body>,
        Response = http::Response<tonic::body::Body>,
        Error = Infallible,
    >,
    S::Future: Send + 'static,
{
    type Response = http::Response<tonic::body::Body>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
        let path = request.uri().path().to_string();
        let future = self.inner.call(request);
        if is_streaming_rpc(&path) {
            return Box::pin(future);
        }
        Box::pin(async move {
            match AssertUnwindSafe(future).catch_unwind().await {
                Ok(response) => response,
                Err(payload) => {
                    // The payload can carry internal state — log it, never
                    // echo it.
                    let panic = payload
                        .downcast_ref::<&str>()
                        .map(|s| (*s).to_string())
                        .or_else(|| payload.downcast_ref::<String>().cloned())
                        .unwrap_or_else(|| "<non-string panic payload>".to_string());
                    tracing::error!(
                        rpc = %path,
                        panic = %panic,
                        "contained a panic in a unary gRPC handler"
                    );
                    Ok(internal_error_response())
                }
            }
        })
    }
}

impl<S: NamedService> NamedService for UnaryPanicGuard<S> {
    const NAME: &'static str = S::NAME;
}

/// Trailers-only gRPC error response: `grpc-status`/`grpc-message` ride the
/// initial headers with an empty body (gRPC spec, "Trailers-Only" response),
/// which tonic clients honor. The message is the generic "internal error" —
/// never the panic payload.
fn internal_error_response() -> http::Response<tonic::body::Body> {
    let mut response = http::Response::new(tonic::body::Body::empty());
    *response.status_mut() = http::StatusCode::OK;
    let headers = response.headers_mut();
    headers.insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/grpc"),
    );
    headers.insert("grpc-status", http::HeaderValue::from_static("13"));
    headers.insert(
        "grpc-message",
        http::HeaderValue::from_static("internal%20error"),
    );
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::grpc::GrpcService;
    use crate::proto::liteserver as pb;
    use tonic::server::NamedService;

    /// A stub tonic-shaped service whose unary path panics when polled.
    #[derive(Clone)]
    struct PanickingService;

    impl Service<http::Request<tonic::body::Body>> for PanickingService {
        type Response = http::Response<tonic::body::Body>;
        type Error = Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _request: http::Request<tonic::body::Body>) -> Self::Future {
            Box::pin(async {
                panic!("core boom");
            })
        }
    }

    fn request(path: &str) -> http::Request<tonic::body::Body> {
        http::Request::builder()
            .uri(path)
            .body(tonic::body::Body::empty())
            .unwrap()
    }

    /// A panicking unary RPC must surface as a trailers-only INTERNAL
    /// status with the generic message — and the wrapper keeps serving
    /// afterwards (the service is reused for the next call).
    #[tokio::test]
    async fn panicking_unary_rpc_maps_to_internal_status() {
        let mut guarded = UnaryPanicGuard::new(PanickingService);
        let response = guarded
            .call(request("/liteserver.LiteServer/Infer"))
            .await
            .unwrap();
        assert_eq!(response.status(), http::StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get("grpc-status")
                .and_then(|v| v.to_str().ok()),
            Some("13"),
            "a contained panic must render grpc-status INTERNAL"
        );
        assert_eq!(
            response
                .headers()
                .get("grpc-message")
                .and_then(|v| v.to_str().ok()),
            Some("internal%20error"),
            "the status message must be generic — never the panic payload"
        );
        assert_eq!(
            response
                .headers()
                .get(http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("application/grpc")
        );

        // The wrapper (and the runtime) survive: the next call is contained
        // the same way instead of the connection dying.
        let response = guarded
            .call(request("/liteserver.Admin/ListModels"))
            .await
            .unwrap();
        assert_eq!(
            response
                .headers()
                .get("grpc-status")
                .and_then(|v| v.to_str().ok()),
            Some("13")
        );
    }

    /// Streaming RPC paths are excluded — their bodies own containment, so
    /// an open-phase panic must still unwind through the wrapper.
    #[tokio::test]
    async fn streaming_rpc_paths_pass_through_uncontained() {
        let mut guarded = UnaryPanicGuard::new(PanickingService);
        let result = AssertUnwindSafe(guarded.call(request("/liteserver.LiteServer/StreamInfer")))
            .catch_unwind()
            .await;
        assert!(
            result.is_err(),
            "a streaming RPC panic must NOT be contained by the unary layer"
        );
    }

    /// The streaming-path literals must track the generated service names —
    /// a proto package/service rename fails here, not silently in
    /// production.
    #[test]
    fn streaming_paths_anchor_to_generated_service_names() {
        let lite = <pb::lite_server_server::LiteServerServer<GrpcService> as NamedService>::NAME;
        let admin = <crate::grpc::admin::AdminServer<crate::grpc::admin::GrpcAdminService> as NamedService>::NAME;
        let expected = [
            format!("/{lite}/StreamInfer"),
            format!("/{lite}/DecoupledInfer"),
            format!("/{lite}/BidiStream"),
            format!("/{admin}/UploadModel"),
            format!("/{admin}/DownloadModel"),
        ];
        for (path, want) in STREAMING_RPC_PATHS.iter().zip(expected.iter()) {
            assert_eq!(path, want, "streaming RPC path drifted from the proto");
        }
    }

    /// Integration anchor: the production server assembly actually mounts
    /// the wrapper on both the inference and the admin service.
    #[test]
    fn start_grpc_server_mounts_the_guard() {
        let source = include_str!("mod.rs");
        let production = &source[..source.find("#[cfg(test)]").unwrap_or(source.len())];
        assert!(
            production.contains("UnaryPanicGuard::new(server)"),
            "the LiteServer service must be wrapped in UnaryPanicGuard"
        );
        assert!(
            production.contains("UnaryPanicGuard::new(admin_server)"),
            "the Admin service must be wrapped in UnaryPanicGuard"
        );
    }
}
