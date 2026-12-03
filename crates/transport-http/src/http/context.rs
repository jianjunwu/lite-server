//! axum adapters for the transport-neutral request context.
//!
//! The request-context types live in [`crate::request_context`]; this module only knows how
//! to fill them from an HTTP request and how to extract them in handlers.

use crate::client_ip::TrustedNetworks;
use crate::request_context::{ProtocolHint, RequestContext};
use axum::extract::{ConnectInfo, FromRequestParts, Request, State};
use axum::http::request::Parts;
use axum::middleware::Next;
use axum::response::Response;
use std::net::SocketAddr;
use std::sync::Arc;

fn peer_addr(parts: &Parts) -> Option<SocketAddr> {
    parts
        .extensions
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ci| ci.0)
}

/// Header/path-only prefilter shared by the middleware and the extractor
/// fallback, so a directly mounted handler sees the same hint as the
/// production stack.
pub(crate) fn protocol_hint_from_parts(parts: &Parts) -> ProtocolHint {
    ProtocolHint(crate::protocol::detect::t1_prefilter(
        parts.uri.path(),
        &parts.headers,
    ))
}

/// Transport-side extractor for [`ProtocolHint`]. Orphan rules forbid an
/// axum trait impl on the engine type, so handlers take this wrapper; `Deref`
/// keeps the field and method access unchanged.
#[derive(Clone, Copy, Debug, Default)]
pub struct HttpProtocolHint {
    pub(crate) inner: ProtocolHint,
}

impl std::ops::Deref for HttpProtocolHint {
    type Target = ProtocolHint;
    fn deref(&self) -> &ProtocolHint {
        &self.inner
    }
}

impl From<ProtocolHint> for HttpProtocolHint {
    fn from(inner: ProtocolHint) -> Self {
        Self { inner }
    }
}

impl HttpProtocolHint {
    pub fn new(protocol: client_protocol::ApiProtocol) -> Self {
        Self {
            inner: ProtocolHint::new(protocol),
        }
    }
}

/// Handler/extractor-side hint extractor: prefer the middleware-filled value;
/// without middleware, derive it from the parts by the same rule.
#[axum::async_trait]
impl<S: Send + Sync> FromRequestParts<S> for HttpProtocolHint {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        Ok(Self {
            inner: parts
                .extensions
                .get::<ProtocolHint>()
                .copied()
                .unwrap_or_else(|| protocol_hint_from_parts(parts)),
        })
    }
}

/// HTTP `context_middleware`: immediately inside observability and ahead of every
/// consumer, it fills `RequestContext` once into request extensions. Its state
/// carries the trusted-proxy CIDR list (`server.trusted_proxies`); unset → empty
/// → fail-safe: use the direct peer and ignore client XFF/X-Real-IP.
pub async fn context_middleware(
    State(trusted): State<Arc<TrustedNetworks>>,
    request: Request,
    next: Next,
) -> Response {
    let (mut parts, body) = request.into_parts();
    let cx = RequestContext::from_http_parts(&parts, peer_addr(&parts), &trusted);
    let hint = protocol_hint_from_parts(&parts);
    parts.extensions.insert(cx);
    parts.extensions.insert(hint);
    next.run(Request::from_parts(parts, body)).await
}

/// Transport-side extractor for [`RequestContext`] (see [`HttpProtocolHint`]
/// for why the wrapper exists). `Deref` keeps field and method access
/// unchanged for handlers.
#[derive(Clone, Debug)]
pub struct HttpContext {
    pub(crate) inner: RequestContext,
}

impl From<RequestContext> for HttpContext {
    fn from(inner: RequestContext) -> Self {
        Self { inner }
    }
}

impl std::ops::Deref for HttpContext {
    type Target = RequestContext;
    fn deref(&self) -> &RequestContext {
        &self.inner
    }
}

/// Handler-side extractor: prefers the context filled by the middleware; when
/// there is none (unit tests that mount the handler directly) it synthesizes one
/// by the same rules, so handlers never panic.
#[axum::async_trait]
impl<S: Send + Sync> FromRequestParts<S> for HttpContext {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        Ok(Self {
            inner: parts
                .extensions
                .get::<RequestContext>()
                .cloned()
                .unwrap_or_else(|| RequestContext::from_http_parts(parts, peer_addr(parts), &[])),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::request_context::{OtelParentContext, RequestId};
    use axum::body::Body;
    use axum::http::StatusCode;
    use opentelemetry::Context;
    use tower::ServiceExt;

    // ===== context_middleware: fill once =====

    #[tokio::test]
    async fn context_middleware_fills_request_context() {
        async fn handler(cx: HttpContext) -> String {
            format!("{}|{}|{}", cx.request_id, cx.inner.client_ip, cx.protocol)
        }
        let app = axum::Router::new()
            .route("/t", axum::routing::get(handler))
            .layer(axum::middleware::from_fn_with_state(
                std::sync::Arc::new(crate::client_ip::TrustedNetworks::new()),
                context_middleware,
            ));

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/t")
                    .header("x-forwarded-for", "10.0.0.9")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        let mut parts = text.split('|');
        let request_id = parts.next().unwrap();
        assert_eq!(
            request_id.len(),
            36,
            "no RequestId stash → UUID v4, got {request_id}"
        );
        assert_eq!(parts.next(), Some("10.0.0.9"));
        assert_eq!(parts.next(), Some("http"));
    }

    // ===== mTLS principal propagation =====

    #[tokio::test]
    async fn context_middleware_propagates_tls_principal() {
        async fn handler(cx: HttpContext) -> String {
            cx.inner.principal.unwrap_or_default()
        }
        let app = axum::Router::new()
            .route("/t", axum::routing::get(handler))
            .layer(axum::middleware::from_fn_with_state(
                std::sync::Arc::new(crate::client_ip::TrustedNetworks::new()),
                context_middleware,
            ));

        let mut request = Request::builder().uri("/t").body(Body::empty()).unwrap();
        request
            .extensions_mut()
            .insert(crate::tls::TlsClientPrincipal(Some(
                "spiffe://ns/svc".to_string(),
            )));
        let response = app.oneshot(request).await.unwrap();
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        assert_eq!(String::from_utf8(body.to_vec()).unwrap(), "spiffe://ns/svc");
    }

    #[tokio::test]
    async fn context_middleware_principal_none_without_tls_extension() {
        async fn handler(cx: HttpContext) -> String {
            format!("{}", cx.principal.is_none())
        }
        let app = axum::Router::new()
            .route("/t", axum::routing::get(handler))
            .layer(axum::middleware::from_fn_with_state(
                std::sync::Arc::new(crate::client_ip::TrustedNetworks::new()),
                context_middleware,
            ));

        let request = Request::builder().uri("/t").body(Body::empty()).unwrap();
        let response = app.oneshot(request).await.unwrap();
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        assert_eq!(String::from_utf8(body.to_vec()).unwrap(), "true");
    }

    #[tokio::test]
    async fn context_middleware_reads_observability_request_id_stash() {
        // Simulate observability stashing the RequestId ahead of us (it is the
        // outermost layer in the production stack).
        async fn stash_middleware(mut request: Request, next: Next) -> Response {
            request
                .extensions_mut()
                .insert(RequestId::try_new("stash-id-001").unwrap());
            next.run(request).await
        }
        async fn handler(cx: HttpContext) -> String {
            cx.inner.request_id.to_string()
        }
        // The stash sits outside (added last) and context_middleware inside
        // (added first) — same order as the production stack.
        let app = axum::Router::new()
            .route("/t", axum::routing::get(handler))
            .layer(axum::middleware::from_fn_with_state(
                std::sync::Arc::new(crate::client_ip::TrustedNetworks::new()),
                context_middleware,
            ))
            .layer(axum::middleware::from_fn(stash_middleware));

        let response = app
            .oneshot(Request::builder().uri("/t").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        assert_eq!(String::from_utf8(body.to_vec()).unwrap(), "stash-id-001");
    }

    #[tokio::test]
    async fn context_middleware_reads_otel_stash_into_trace_cx() {
        // Single extraction point: context_middleware reads observability's OTel
        // stash.
        async fn otel_stash_middleware(mut request: Request, next: Next) -> Response {
            let cx = Context::new().with_value(42u32);
            request.extensions_mut().insert(OtelParentContext(cx));
            next.run(request).await
        }
        async fn handler(cx: HttpContext) -> String {
            cx.trace_cx
                .get::<u32>()
                .map(|v| v.to_string())
                .unwrap_or_default()
        }
        let app = axum::Router::new()
            .route("/t", axum::routing::get(handler))
            .layer(axum::middleware::from_fn_with_state(
                std::sync::Arc::new(crate::client_ip::TrustedNetworks::new()),
                context_middleware,
            ))
            .layer(axum::middleware::from_fn(otel_stash_middleware));

        let response = app
            .oneshot(Request::builder().uri("/t").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        assert_eq!(String::from_utf8(body.to_vec()).unwrap(), "42");
    }

    #[tokio::test]
    async fn context_trace_cx_empty_without_otel_stash() {
        // No writer before tracing: trace_cx is an empty Context.
        async fn handler(cx: HttpContext) -> String {
            format!("{}", cx.trace_cx.get::<u32>().is_none())
        }
        let app = axum::Router::new()
            .route("/t", axum::routing::get(handler))
            .layer(axum::middleware::from_fn_with_state(
                std::sync::Arc::new(crate::client_ip::TrustedNetworks::new()),
                context_middleware,
            ));

        let response = app
            .oneshot(Request::builder().uri("/t").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        assert_eq!(String::from_utf8(body.to_vec()).unwrap(), "true");
    }

    // ===== extractor fallback: handlers still get a consistent context without middleware =====

    #[tokio::test]
    async fn extractor_synthesizes_context_without_middleware() {
        async fn handler(cx: HttpContext) -> String {
            assert!(cx.principal.is_none());
            format!("{}|{}", cx.request_id.len(), cx.inner.client_ip)
        }
        let app = axum::Router::new().route("/t", axum::routing::get(handler));

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/t")
                    .header("x-forwarded-for", "10.0.0.5")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        assert_eq!(String::from_utf8(body.to_vec()).unwrap(), "36|10.0.0.5");
    }
}
