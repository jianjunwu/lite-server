//! Protocol-layer seam (D11).
//!
//! The one cross-protocol concern is the HTTP error body: the semantic
//! protocol (`ApiProtocol`) selects the wire shape and rendering is dispatched
//! here. This layer depends only on std + axum + serde_json, with a one-way
//! dependency from the core into `protocol`; wiring JSON outside this module is
//! forbidden. Mid-stream SSE/WS error frames are transport-frame formats and
//! are exempt.
//!
//! The boundary carries [`CanonicalError`] values; individual codecs produce
//! their protocol-specific envelopes from it.

pub mod detect;
pub mod kserve;
pub mod kserve_codec;
pub mod native;
pub mod openai;
pub mod openai_codec;
#[cfg(test)]
mod tests;

use crate::application::ir::ProtocolCodec;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use std::collections::HashMap;

/// Semantic protocol: selects the HTTP error body shape.
///
/// Distinct from `RequestContext.protocol`, which is the transport protocol
/// (HTTP/gRPC/SSE).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApiProtocol {
    /// The original OpenAI-style error body (the byte-identical baseline).
    Legacy,
    /// KServe V2 dataplane flat error body `{"error": "<message>"}`.
    /// Produced by `detect::t1_prefilter` / `t2_kserve_envelope`.
    Kserve,
    /// `/v1` semantic protocol. The error body shares the Legacy shape
    /// (reusing the `openai` renderer).
    OpenaiCompact,
}

/// Protocol-neutral error values: the single source for wire output. Values
/// are produced by [`crate::error::AppError::into_canonical`].
#[derive(Debug)]
pub struct CanonicalError {
    pub status: StatusCode,
    /// OpenAI-style `type` (for example `not_found_error`); unused by KServe.
    pub error_type: String,
    /// Machine code (for example `model_not_found`). `None` when a
    /// `ModelError` supplies none; the wire then carries `"code": null`.
    pub code: Option<String>,
    /// Client-visible message (sanitized, except for an explicit model-author
    /// message on `ModelError`).
    pub message: String,
    pub param: Option<String>,
    /// Protocol-neutral extra fields (today only `PayloadTooLarge`'s
    /// `max_size`/`actual_size`); each renderer decides whether to include
    /// them.
    pub extra: Option<serde_json::Value>,
    /// Response headers forwarded verbatim (model headers / retry-after).
    pub headers: Option<HashMap<String, String>>,
    /// `ModelError`: logged at info (a deliberate model rejection, not a
    /// server failure); the message is not sanitized.
    pub from_model: bool,
    /// Internal log detail (may contain internal state; never on the wire).
    pub log_detail: String,
}

/// Build the app-owned client-protocol registry.
///
/// Registration order is detection precedence: a strong signal (KServe header
/// or envelope) wins; the native codec is the fallback for everything else.
pub(crate) fn codec_registry() -> crate::application::ir::CodecRegistry {
    let mut registry = crate::application::ir::CodecRegistry::new();
    registry.register(Box::new(kserve_codec::KserveCodec));
    registry.register(Box::new(openai_codec::OpenAiCodec));
    registry.register(Box::new(native::NativeCodec));
    registry
}

/// Protocol route-mount seam (D11): `create_routes` calls this before the
/// fallback. Built-in codecs declare no paths today; a protocol that adds
/// routes must also add the transport handler that renders its frames.
pub(crate) fn mount<S: Clone + Send + Sync + 'static>(
    router: axum::Router<S>,
    registry: &crate::application::ir::CodecRegistry,
) -> axum::Router<S> {
    // Built-in codecs declare no routes: their paths are static routes in
    // `create_routes` because each needs a transport handler with its own
    // extractors. A protocol that adds routes must also add the transport
    // handler that renders its neutral frames; the registry is the single
    // place where the codec becomes visible to the router.
    for codec in registry.iter() {
        for route in codec.routes() {
            tracing::debug!(
                protocol = codec.protocol().as_str(),
                path = %route.path,
                "codec route declared; transport adapter owns its handler"
            );
        }
    }
    router
}

/// Render an error response: log level, status, protocol body, headers.
pub fn render(err: CanonicalError, protocol: ApiProtocol) -> Response {
    // C7: client errors (4xx, including 429) log at info so a saturated rate
    // limiter does not flood error logs; only server failures (5xx) are
    // operational errors. A model error is a deliberate rejection and logs at
    // info.
    if err.from_model {
        tracing::info!(
            status = %err.status.as_u16(),
            error_type = %err.error_type,
            code = ?err.code,
            detail = %err.log_detail,
            "model error"
        );
    } else {
        // Non-ModelError values always carry a code; only the model path may
        // produce None, so the fallback is a type placeholder.
        let code = err.code.as_deref().unwrap_or("");
        if err.status.is_server_error() {
            tracing::error!(
                error_type = %err.error_type,
                code = %code,
                detail = %err.log_detail,
                "request error"
            );
        } else {
            tracing::info!(
                error_type = %err.error_type,
                code = %code,
                detail = %err.log_detail,
                "request error"
            );
        }
    }

    // Every protocol renders its error body through its codec; the codecs are
    // the single owner of the wire shape and the frozen status/code/body
    // snapshots in the tests.
    let encoded = match protocol {
        ApiProtocol::Legacy => native::NATIVE_CODEC.encode_error(err),
        ApiProtocol::Kserve => kserve_codec::KSERVE_CODEC.encode_error(err),
        ApiProtocol::OpenaiCompact => openai_codec::OPENAI_CODEC.encode_error(err),
    };
    render_protocol_error(encoded)
}

/// Turn a codec's neutral error response into an HTTP response.
fn render_protocol_error(error: crate::application::ir::ProtocolErrorResponse) -> Response {
    use crate::application::ir::ProtocolBody;

    let status = StatusCode::from_u16(error.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let (mut builder, body) = match error.body {
        ProtocolBody::Empty => (
            Response::builder().status(status),
            axum::body::Body::empty(),
        ),
        ProtocolBody::Bytes { bytes, media_type } => {
            let mut builder = Response::builder().status(status);
            if let Some(media_type) = media_type {
                builder = builder.header(axum::http::header::CONTENT_TYPE, media_type);
            }
            (builder, axum::body::Body::from(bytes))
        }
        ProtocolBody::Json(value) => (
            Response::builder()
                .status(status)
                .header(axum::http::header::CONTENT_TYPE, "application/json"),
            axum::body::Body::from(serde_json::to_vec(&value).unwrap_or_else(|_| b"{}".to_vec())),
        ),
    };
    for (name, value) in error.headers.iter() {
        if BLOCKED_RESPONSE_HEADERS.contains(&name.to_ascii_lowercase().as_str()) {
            continue;
        }
        builder = builder.header(name, value);
    }
    builder
        .body(body)
        .unwrap_or_else(|_| (StatusCode::INTERNAL_SERVER_ERROR, "internal error").into_response())
}

/// Headers managed by the HTTP library or transport layer; user code must not
/// override them (RFC 7230 §6.1 hop-by-hop).
pub(crate) const BLOCKED_RESPONSE_HEADERS: &[&str] = &[
    "content-type",
    "content-length",
    "transfer-encoding",
    "content-encoding",
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "upgrade",
];

/// Inject response headers into an existing `HeaderMap` in place — the
/// error-response path builds via `into_response()` (no Builder), so it needs
/// this mutating variant. Skips hop-by-hop / library-managed headers and
/// silently drops headers with invalid names/values.
pub(crate) fn inject_response_headers_into(
    map: &mut axum::http::HeaderMap,
    headers: &std::collections::HashMap<String, String>,
) {
    for (k, v) in headers {
        if BLOCKED_RESPONSE_HEADERS.contains(&k.to_ascii_lowercase().as_str()) {
            continue;
        }
        if let (Ok(name), Ok(val)) = (
            k.parse::<axum::http::HeaderName>(),
            axum::http::HeaderValue::from_str(v),
        ) {
            map.insert(name, val);
        }
    }
}

/// Builder variant for the response path (worker output headers) — re-exported
/// by http/handlers so existing call sites (inference.rs / custom_routes.rs)
/// are unchanged.
pub(crate) fn inject_response_headers(
    builder: axum::http::response::Builder,
    headers: &HashMap<String, String>,
) -> axum::http::response::Builder {
    let mut builder = builder;
    for (k, v) in headers {
        let lower = k.to_ascii_lowercase();
        if !BLOCKED_RESPONSE_HEADERS.contains(&lower.as_str()) {
            builder = builder.header(k.as_str(), v.as_str());
        }
    }
    builder
}
