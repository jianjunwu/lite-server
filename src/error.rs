use crate::protocol::{CanonicalError, ErrorStatus};
use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde_json::json;
use std::collections::HashMap;
use std::io;

#[derive(thiserror::Error, Debug)]
pub enum AppError {
    #[error("model not found: {0}")]
    ModelNotFound(String),

    #[error("model not ready: {0}")]
    ModelNotReady(String),

    #[error("model version not found: {0}/{1}")]
    VersionNotFound(String, String),

    #[error("model version already loaded: {0}/{1}")]
    VersionAlreadyLoaded(String, String),

    #[error("inference timeout: {0}")]
    InferenceTimeout(String),

    /// B9 (2026-08-28 audit, cluster B): an IDLE reclaim — no bytes moved
    /// within the idle budget (distinct from InferenceTimeout, the overall
    /// deadline). Same row as InferenceTimeout everywhere (HTTP 504 / gRPC
    /// DeadlineExceeded); the dedicated error_code lets WS close reasons and
    /// clients distinguish "silent too long" from "deadline hit".
    #[error("idle timeout: {0}")]
    IdleTimeout(String),

    #[error("queue full: {0}")]
    QueueFull(String),

    #[error("worker crashed: {0}")]
    WorkerCrashed(String),

    /// The upstream (worker) returned a malformed or unusable response —
    /// HTTP 502. E.g. a response declaring `application/json` that is not
    /// valid JSON (F-02: corrupt model output must surface as an upstream
    /// failure, never be silently fabricated into a well-formed body).
    #[error("bad gateway: {0}")]
    BadGateway(String),

    #[error("validation error: {0}")]
    Validation(String),

    /// Request conflicts with current server state (HTTP 409). E.g.
    /// deleting the active model version without ?force=true.
    #[error("conflict: {0}")]
    Conflict(String),

    #[error("config error: {0}")]
    Config(String),

    /// The resolved backend does not advertise the capability the request
    /// needs (HTTP 501, gRPC Unimplemented). The detail is server-generated
    /// and names only the model, version, and capability.
    #[error("capability not implemented: {0}")]
    NotImplemented(String),

    #[error("transport error: {0}")]
    Transport(String),

    #[error("python error: {0}")]
    Python(String),

    #[error("IO error: {0}")]
    Io(#[from] io::Error),

    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("frame too large")]
    FrameTooLarge,

    #[error("internal error: {0}")]
    Internal(String),

    /// No route matched the request path (router fallback).
    #[error("route not found")]
    RouteNotFound,

    /// Route exists but does not support the request method.
    #[error("method not allowed")]
    MethodNotAllowed,

    /// Request body could not be read or parsed as JSON (axum extractor
    /// rejection). The detail is client-facing: it describes the client's
    /// own request body and carries no internal information.
    #[error("invalid request body: {0}")]
    InvalidRequestBody(String),

    /// Query string could not be deserialized (axum extractor rejection).
    /// The detail is client-facing for the same reason as InvalidRequestBody.
    #[error("invalid query parameter: {0}")]
    InvalidQueryParam(String),

    /// Request body exceeded `server.max_request_body_bytes` (HTTP 413).
    #[error("payload too large: {max_size} bytes max")]
    PayloadTooLarge {
        max_size: usize,
        actual_size: Option<u64>,
    },

    /// A syntactically valid Range header names bytes outside the
    /// representation (HTTP 416, with `Content-Range: bytes */size`).
    #[error("range not satisfiable (size: {size} bytes)")]
    RangeNotSatisfiable { size: u64 },

    /// Content-Encoding (compression) is not supported on inference routes
    /// (HTTP 415). The detail is client-facing.
    #[error("unsupported media type: {0}")]
    UnsupportedMediaType(String),

    /// Rate limit exceeded — HTTP 429 with Retry-After header.
    #[error("rate limit exceeded")]
    RateLimitExceeded { retry_after_secs: u64 },

    /// A direct worker pin (`x-lite-worker-id`) named a slot mid rolling-recycle
    /// — HTTP 503 with Retry-After. Transient server state: the same request
    /// succeeds once the recycle completes, so unlike Validation the detail
    /// (model/version/slot only, server-generated) is safe to pass through.
    #[error("worker recycling: {0}")]
    WorkerRecycling(String),

    /// P10 (D40): streaming ensemble DAG concurrency cap reached — HTTP 429
    /// / gRPC ResourceExhausted, immediate rejection (no queueing).
    #[error("{0}")]
    StreamingCapacityExceeded(String),

    /// Missing or invalid API key — HTTP 401. The detail names the header
    /// that was checked; it is client-facing (mirrors the old Python-side
    /// RequireApiKey messages).
    #[error("{0}")]
    Unauthorized(String),

    /// Model-initiated error with explicit HTTP status and client-facing message.
    /// Unlike WorkerCrashed, the message is NOT sanitized — the model author
    /// intentionally exposes it. Boxed so `AppError` stays small (this payload
    /// carries several Strings + a header map — without boxing it dominates the
    /// enum size and every `Result<_, AppError>` blows past the large-Err
    /// threshold).
    #[error("{0}")]
    ModelError(Box<ModelErrorData>),
}

/// Owned payload for [`AppError::ModelError`].
#[derive(Debug)]
pub struct ModelErrorData {
    pub status_code: u16,
    pub error_type: String,
    pub detail: String,
    pub code: Option<String>,
    pub param: Option<String>,
    /// Extra response headers from the model's HTTPException (e.g.
    /// Retry-After on 429/503), forwarded to the client verbatim minus
    /// hop-by-hop / library-managed headers.
    pub headers: Option<HashMap<String, String>>,
}

impl std::fmt::Display for ModelErrorData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "model error ({}): {}", self.status_code, self.detail)
    }
}

/// One protocol-neutral error row. Keeping status, machine code, client-facing
/// error type/message, and retryability together means adding a variant touches
/// this table plus its constructor — not four parallel match blocks.
struct ErrorMapping<'a> {
    status: StatusCode,
    code: &'a str,
    error_type: &'a str,
    message: &'static str,
    retry_after: Option<u64>,
}

impl AppError {
    fn mapping(&self) -> ErrorMapping<'_> {
        match self {
            AppError::ModelError(d) => ErrorMapping {
                status: model_error_http_status(d.status_code),
                code: d.code.as_deref().unwrap_or(d.error_type.as_str()),
                error_type: d.error_type.as_str(),
                message: "model error",
                retry_after: None,
            },
            AppError::ModelNotFound(_) => ErrorMapping {
                status: StatusCode::NOT_FOUND,
                code: "model_not_found",
                error_type: "not_found_error",
                message: "model not found",
                retry_after: None,
            },
            AppError::ModelNotReady(_) => ErrorMapping {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: "model_not_ready",
                error_type: "model_not_ready",
                message: "model not ready",
                retry_after: Some(1),
            },
            AppError::VersionNotFound(_, _) => ErrorMapping {
                status: StatusCode::NOT_FOUND,
                code: "version_not_found",
                error_type: "not_found_error",
                message: "model version not found",
                retry_after: None,
            },
            AppError::VersionAlreadyLoaded(_, _) => ErrorMapping {
                status: StatusCode::CONFLICT,
                code: "version_already_loaded",
                error_type: "conflict_error",
                message: "model version already loaded",
                retry_after: None,
            },
            AppError::InferenceTimeout(_) => ErrorMapping {
                status: StatusCode::GATEWAY_TIMEOUT,
                code: "timeout",
                error_type: "server_error",
                message: "inference timeout",
                retry_after: None,
            },
            AppError::IdleTimeout(_) => ErrorMapping {
                status: StatusCode::GATEWAY_TIMEOUT,
                code: "idle_timeout",
                error_type: "server_error",
                message: "idle timeout",
                retry_after: None,
            },
            AppError::QueueFull(_) => ErrorMapping {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: "queue_full",
                error_type: "queue_full",
                message: "queue full",
                retry_after: Some(1),
            },
            AppError::WorkerCrashed(_) => ErrorMapping {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                code: "internal_error",
                error_type: "server_error",
                message: "service temporarily unavailable",
                retry_after: None,
            },
            AppError::BadGateway(_) => ErrorMapping {
                status: StatusCode::BAD_GATEWAY,
                code: "bad_gateway",
                error_type: "server_error",
                message: "bad gateway",
                retry_after: Some(1),
            },
            AppError::Validation(_) => ErrorMapping {
                status: StatusCode::BAD_REQUEST,
                code: "invalid_parameter_value",
                error_type: "invalid_request_error",
                message: "validation error",
                retry_after: None,
            },
            AppError::Conflict(_) => ErrorMapping {
                status: StatusCode::CONFLICT,
                code: "conflict",
                error_type: "conflict_error",
                message: "conflict with current state",
                retry_after: None,
            },
            AppError::Config(_) => ErrorMapping {
                status: StatusCode::BAD_REQUEST,
                code: "invalid_configuration",
                error_type: "invalid_request_error",
                message: "invalid configuration",
                retry_after: None,
            },
            AppError::NotImplemented(_) => ErrorMapping {
                status: StatusCode::NOT_IMPLEMENTED,
                code: "not_implemented",
                error_type: "not_implemented",
                message: "capability not implemented",
                retry_after: None,
            },
            AppError::Transport(_) => ErrorMapping {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                code: "internal_error",
                error_type: "server_error",
                message: "transport error",
                retry_after: None,
            },
            AppError::Python(_) => ErrorMapping {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                code: "internal_error",
                error_type: "server_error",
                message: "internal server error",
                retry_after: None,
            },
            AppError::Io(_) => ErrorMapping {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                code: "internal_error",
                error_type: "server_error",
                message: "internal server error",
                retry_after: None,
            },
            AppError::Serialization(_) => ErrorMapping {
                status: StatusCode::BAD_REQUEST,
                code: "parse_error",
                error_type: "invalid_request_error",
                message: "serialization error",
                retry_after: None,
            },
            AppError::FrameTooLarge => ErrorMapping {
                status: StatusCode::PAYLOAD_TOO_LARGE,
                code: "content_size_limit_exceeded",
                error_type: "invalid_request_error",
                message: "message too large",
                retry_after: None,
            },
            AppError::Internal(_) => ErrorMapping {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                code: "internal_error",
                error_type: "server_error",
                message: "internal server error",
                retry_after: None,
            },
            AppError::RouteNotFound => ErrorMapping {
                status: StatusCode::NOT_FOUND,
                code: "route_not_found",
                error_type: "not_found_error",
                message: "route not found",
                retry_after: None,
            },
            AppError::MethodNotAllowed => ErrorMapping {
                status: StatusCode::METHOD_NOT_ALLOWED,
                code: "method_not_allowed",
                error_type: "method_not_allowed",
                message: "method not allowed",
                retry_after: None,
            },
            AppError::InvalidRequestBody(_) => ErrorMapping {
                status: StatusCode::BAD_REQUEST,
                code: "invalid_request_body",
                error_type: "invalid_request_error",
                message: "invalid request body",
                retry_after: None,
            },
            AppError::InvalidQueryParam(_) => ErrorMapping {
                status: StatusCode::BAD_REQUEST,
                code: "invalid_query_param",
                error_type: "invalid_request_error",
                message: "invalid query parameter",
                retry_after: None,
            },
            AppError::PayloadTooLarge { .. } => ErrorMapping {
                status: StatusCode::PAYLOAD_TOO_LARGE,
                code: "payload_too_large",
                error_type: "invalid_request_error",
                message: "payload too large",
                retry_after: None,
            },
            AppError::RangeNotSatisfiable { .. } => ErrorMapping {
                status: StatusCode::RANGE_NOT_SATISFIABLE,
                code: "range_not_satisfiable",
                error_type: "invalid_request_error",
                message: "range not satisfiable",
                retry_after: None,
            },
            AppError::UnsupportedMediaType(_) => ErrorMapping {
                status: StatusCode::UNSUPPORTED_MEDIA_TYPE,
                code: "unsupported_media_type",
                error_type: "invalid_request_error",
                message: "unsupported media type",
                retry_after: None,
            },
            AppError::RateLimitExceeded { retry_after_secs } => ErrorMapping {
                status: StatusCode::TOO_MANY_REQUESTS,
                code: "rate_limit_exceeded",
                error_type: "rate_limit_exceeded",
                message: "rate limit exceeded",
                retry_after: Some(*retry_after_secs),
            },
            AppError::WorkerRecycling(_) => ErrorMapping {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: "worker_recycling",
                error_type: "worker_recycling",
                message: "worker recycling",
                retry_after: Some(1),
            },
            AppError::StreamingCapacityExceeded(_) => ErrorMapping {
                status: StatusCode::TOO_MANY_REQUESTS,
                code: "streaming_capacity_exceeded",
                error_type: "streaming_capacity_exceeded",
                message: "streaming capacity exceeded",
                retry_after: Some(1),
            },
            AppError::Unauthorized(_) => ErrorMapping {
                status: StatusCode::UNAUTHORIZED,
                code: "unauthorized",
                error_type: "authentication_error",
                message: "unauthorized",
                retry_after: None,
            },
        }
    }

    /// Return a sanitized, public-facing error message.
    /// Never includes file paths, stack traces, or other internal details.
    pub fn pub_error_message(&self) -> &'static str {
        self.mapping().message
    }

    /// Return the message shown to the client. For most variants this is the
    /// sanitized static message; a few pass a client-facing detail through
    /// because it describes the client's own request or server-generated
    /// control-plane guidance. Also the gRPC Status message source
    /// (grpc/error.rs) — same client contract.
    pub(crate) fn client_message(&self) -> String {
        match self {
            AppError::InvalidRequestBody(detail) => detail.clone(),
            AppError::InvalidQueryParam(detail) => detail.clone(),
            // Server-generated control-plane guidance (the active version and
            // the force override) — safe to pass through.
            AppError::Conflict(detail) => detail.clone(),
            AppError::PayloadTooLarge {
                max_size,
                actual_size,
            } => {
                if let Some(actual) = actual_size {
                    format!(
                        "request body too large: {} bytes exceeds the {} bytes limit",
                        actual, max_size
                    )
                } else {
                    format!("request body exceeds the {} bytes limit", max_size)
                }
            }
            AppError::UnsupportedMediaType(detail) => detail.clone(),
            // Server-generated from the representation size — safe to surface.
            AppError::RangeNotSatisfiable { size } => {
                format!(
                    "requested range is not satisfiable (representation size: {} bytes)",
                    size
                )
            }
            AppError::Unauthorized(detail) => detail.clone(),
            // Server-generated, names only model/version/capability.
            AppError::NotImplemented(detail) => detail.clone(),
            // Server-generated, names only model/version/slot — safe like Conflict.
            AppError::WorkerRecycling(detail) => detail.clone(),
            _ => self.pub_error_message().to_string(),
        }
    }

    /// Return the machine-readable error code for programmatic handling.
    /// Follows the OpenAI convention: a snake_case string unique per condition.
    pub fn error_code(&self) -> &str {
        self.mapping().code
    }

    /// Return the parameter name that caused the error, if applicable.
    pub fn param(&self) -> Option<&str> {
        match self {
            AppError::ModelError(d) => d.param.as_deref(),
            _ => None,
        }
    }

    /// HTTP status for this error. `IntoResponse` and the streaming early
    /// rejection family both read this single source.
    pub fn http_status(&self) -> StatusCode {
        self.mapping().status
    }

    /// Retry hint shared by the HTTP Retry-After header and gRPC metadata.
    pub(crate) fn retry_after_secs(&self) -> Option<u64> {
        self.mapping().retry_after
    }
}

/// F-35: clamp a worker-supplied status_code to the true HTTP response range
/// (100..=599). `StatusCode::from_u16` accepts 600..=999, so a junk code
/// (e.g. 999) would otherwise go onto the wire as a nonstandard status line;
/// out-of-range values collapse to 500.
fn model_error_http_status(code: u16) -> StatusCode {
    match code {
        100..=599 => StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

impl AppError {
    /// Convert to the protocol-neutral error value (D11). Field values are
    /// moved verbatim from the existing `IntoResponse` mapping (no behavior
    /// change, byte snapshots gate it); only the JSON assembly moves, not the
    /// mapping logic. All wire assembly lives in the `protocol::render`
    /// dispatch.
    pub(crate) fn into_canonical(self) -> CanonicalError {
        // ModelError: the model author explicitly exposes status/message/header
        // (not sanitized), logged at info because the model rejected the
        // request rather than the server failing.
        if let AppError::ModelError(d) = &self {
            return CanonicalError {
                status: ErrorStatus::from_u16(model_error_http_status(d.status_code).as_u16()),
                error_type: d.error_type.clone(),
                // The Option is preserved: when the model supplies no code the
                // wire carries `"code": null` (existing bytes, gated by the
                // snapshot).
                code: d.code.clone(),
                message: d.detail.clone(),
                param: d.param.clone(),
                extra: None,
                headers: d.headers.clone(),
                from_model: true,
                log_detail: d.detail.clone(),
            };
        }
        // PayloadTooLarge: 413 plus extra{max_size, actual_size}. Each protocol
        // renderer decides whether to include it (Legacy includes it; KServe
        // drops it per spec).
        if let AppError::PayloadTooLarge {
            max_size,
            actual_size,
        } = &self
        {
            return CanonicalError {
                status: ErrorStatus::PAYLOAD_TOO_LARGE,
                error_type: "invalid_request_error".to_string(),
                code: Some(self.error_code().to_string()),
                message: self.client_message(),
                param: None,
                extra: Some(json!({ "max_size": max_size, "actual_size": actual_size })),
                headers: None,
                from_model: false,
                log_detail: self.to_string(),
            };
        }
        // RangeNotSatisfiable: 416 + Content-Range: bytes */size (RFC 9110
        // §14.2 — the client needs the complete length to resume correctly).
        if let AppError::RangeNotSatisfiable { size } = &self {
            return CanonicalError {
                status: ErrorStatus::RANGE_NOT_SATISFIABLE,
                error_type: "invalid_request_error".to_string(),
                code: Some(self.error_code().to_string()),
                message: self.client_message(),
                param: None,
                extra: None,
                headers: Some(HashMap::from([(
                    "content-range".to_string(),
                    format!("bytes */{}", size),
                )])),
                from_model: false,
                log_detail: self.to_string(),
            };
        }
        let mapping = self.mapping();
        let status = ErrorStatus::from_u16(mapping.status.as_u16());
        // Transient capacity/availability rejections carry Retry-After; rate
        // limiting carries its configured window (the table supplies both).
        let headers = mapping
            .retry_after
            .map(|secs| HashMap::from([("retry-after".to_string(), secs.to_string())]));
        CanonicalError {
            status,
            error_type: mapping.error_type.to_string(),
            code: Some(mapping.code.to_string()),
            message: self.client_message(),
            param: self.param().map(String::from),
            extra: None,
            headers,
            from_model: false,
            log_detail: self.to_string(),
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        // Legacy shim: every existing call site (tests, gRPC admin, fallback,
        // unit-built routers) stays byte-identical. Protocol-aware paths use
        // ProtocolError, which carries the protocol because axum's IntoResponse
        // has no request context.
        crate::protocol::render(self.into_canonical(), crate::protocol::ApiProtocol::Legacy)
    }
}

/// Protocol-aware error boundary: the error carries its semantic protocol and
/// `src/protocol/` dispatches rendering (protocol/ does not depend back on core).
#[derive(Debug)]
pub struct ProtocolError {
    pub error: AppError,
    pub protocol: crate::protocol::ApiProtocol,
}

impl From<AppError> for ProtocolError {
    fn from(error: AppError) -> Self {
        ProtocolError {
            error,
            protocol: crate::protocol::ApiProtocol::Legacy,
        }
    }
}

impl IntoResponse for ProtocolError {
    fn into_response(self) -> Response {
        crate::protocol::render(self.error.into_canonical(), self.protocol)
    }
}

impl From<codec_kserve::error::CodecError> for AppError {
    fn from(err: codec_kserve::error::CodecError) -> Self {
        match err {
            codec_kserve::error::CodecError::Invalid(message) => {
                AppError::InvalidRequestBody(message)
            }
            codec_kserve::error::CodecError::Serialization(error) => AppError::Serialization(error),
        }
    }
}

impl From<anyhow::Error> for AppError {
    fn from(err: anyhow::Error) -> Self {
        AppError::Internal(err.to_string())
    }
}

/// A configuration failure reached while building a transport. Config errors
/// are client/operator errors (HTTP 400), not internal failures, so they must
/// not fall through the generic `anyhow` → `Internal` bridge.
impl From<crate::config::ConfigError> for AppError {
    fn from(err: crate::config::ConfigError) -> Self {
        AppError::Config(err.to_string())
    }
}

impl From<Box<dyn std::error::Error + Send + Sync>> for AppError {
    fn from(err: Box<dyn std::error::Error + Send + Sync>) -> Self {
        AppError::Internal(err.to_string())
    }
}

/// Map axum `Bytes` body-extraction rejection to [`AppError`].
/// Length-limit (body too large) → `PayloadTooLarge`; everything else → `InvalidRequestBody`.
/// `actual_size` is the client-advertised Content-Length when present (D4/D5:
/// lets clients self-correct); chunked/unknown-length bodies carry None.
pub(crate) fn map_body_rejection(
    rejection: axum::extract::rejection::BytesRejection,
    max_size: usize,
    actual_size: Option<u64>,
) -> AppError {
    use axum::response::IntoResponse;
    let status = rejection.into_response().status();
    if status == axum::http::StatusCode::PAYLOAD_TOO_LARGE {
        AppError::PayloadTooLarge {
            max_size,
            actual_size,
        }
    } else {
        AppError::InvalidRequestBody("failed to read request body".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn model_error(status_code: u16) -> AppError {
        AppError::ModelError(Box::new(ModelErrorData {
            status_code,
            error_type: "model_error".to_string(),
            detail: "boom".to_string(),
            code: None,
            param: None,
            headers: None,
        }))
    }

    /// F-35: a worker-supplied status_code outside the true HTTP response
    /// range (100..=599) must collapse to 500 — `StatusCode::from_u16`
    /// accepts 600..=999, so a junk 999 previously went straight onto the
    /// wire as a nonstandard status line.
    #[test]
    fn model_error_status_code_out_of_range_falls_back_to_500() {
        assert_eq!(
            model_error(999).http_status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
        assert_eq!(
            model_error(0).http_status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
        assert_eq!(
            model_error(99).http_status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
        // In-range values pass through untouched.
        assert_eq!(model_error(404).http_status(), StatusCode::NOT_FOUND);
        assert_eq!(model_error(200).http_status(), StatusCode::OK);
        assert_eq!(model_error(599).http_status().as_u16(), 599);
    }

    #[test]
    fn test_pub_error_message_does_not_leak_paths() {
        let err = AppError::ModelNotFound("bert at /home/user/models/bert".to_string());
        assert_eq!(err.pub_error_message(), "model not found");
        assert!(!err.pub_error_message().contains("/home/user"));

        let err = AppError::Io(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "file not found",
        ));
        assert_eq!(err.pub_error_message(), "internal server error");
        assert!(!err.pub_error_message().contains("file not found"));

        let err = AppError::Internal("something broke at line 42".to_string());
        assert_eq!(err.pub_error_message(), "internal server error");
    }

    #[test]
    fn test_pub_error_message_variants() {
        assert_eq!(
            AppError::ModelNotReady("x".to_string()).pub_error_message(),
            "model not ready"
        );
        assert_eq!(
            AppError::VersionNotFound("a".to_string(), "b".to_string()).pub_error_message(),
            "model version not found"
        );
        assert_eq!(
            AppError::InferenceTimeout("x".to_string()).pub_error_message(),
            "inference timeout"
        );
        assert_eq!(
            AppError::QueueFull("x".to_string()).pub_error_message(),
            "queue full"
        );
        assert_eq!(
            AppError::WorkerCrashed("x".to_string()).pub_error_message(),
            "service temporarily unavailable"
        );
        assert_eq!(
            AppError::Validation("x".to_string()).pub_error_message(),
            "validation error"
        );
        assert_eq!(
            AppError::Config("x".to_string()).pub_error_message(),
            "invalid configuration"
        );
        assert_eq!(
            AppError::Transport("x".to_string()).pub_error_message(),
            "transport error"
        );
        assert_eq!(
            AppError::Python("x".to_string()).pub_error_message(),
            "internal server error"
        );
        assert_eq!(
            AppError::Serialization(
                serde_json::from_str::<serde_json::Value>("invalid").unwrap_err()
            )
            .pub_error_message(),
            "serialization error"
        );
    }

    #[tokio::test]
    async fn test_queue_full_has_retry_after_header() {
        use axum::response::IntoResponse;
        let err = AppError::QueueFull("queue full".to_string());
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let retry_after = response.headers().get("retry-after");
        assert!(
            retry_after.is_some(),
            "QueueFull should have Retry-After header"
        );
        assert_eq!(retry_after.unwrap().to_str().unwrap(), "1");
    }

    #[tokio::test]
    async fn test_model_not_ready_has_retry_after_header() {
        use axum::response::IntoResponse;
        let err = AppError::ModelNotReady("m/1 is loading".to_string());
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok()),
            Some("1"),
            "a loading version is transient — the client must be told to retry"
        );
    }

    #[tokio::test]
    async fn test_non_queue_full_no_retry_after_header() {
        use axum::response::IntoResponse;
        let err = AppError::ModelNotFound("test".to_string());
        let response = err.into_response();
        assert!(
            response.headers().get("retry-after").is_none(),
            "non-QueueFull errors should not have Retry-After header"
        );
    }

    #[tokio::test]
    async fn should_return_503_with_retry_after_when_worker_recycling() {
        use axum::response::IntoResponse;
        let err = AppError::WorkerRecycling(
            "x-lite-worker-id 0 is rolling-recycling for m/1".to_string(),
        );
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok()),
            Some("1"),
            "a recycling rejection is transient — the client must be told to retry"
        );
        let body_bytes = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
        assert_eq!(body["error"]["code"], "worker_recycling");
        // Server-generated detail names only model/version/worker — safe to surface.
        assert!(body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("rolling-recycling"));
    }

    // ===== ModelError tests =====

    #[tokio::test]
    async fn test_model_error_passthrough_message() {
        use axum::response::IntoResponse;
        let err = AppError::ModelError(Box::new(ModelErrorData {
            status_code: 400,
            error_type: "INVALID_INPUT".to_string(),
            detail: "input must be non-negative".to_string(),
            code: None,
            param: None,
            headers: None,
        }));
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        // Read body — the message should NOT be sanitized
        let body_bytes = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
        assert_eq!(body["error"]["type"], "INVALID_INPUT");
        assert_eq!(body["error"]["message"], "input must be non-negative");
    }

    #[tokio::test]
    async fn test_model_error_various_status_codes() {
        use axum::response::IntoResponse;
        // 503
        let err = AppError::ModelError(Box::new(ModelErrorData {
            status_code: 503,
            error_type: "MODEL_NOT_READY".to_string(),
            detail: "model loading".to_string(),
            code: None,
            param: None,
            headers: None,
        }));
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);

        // 404
        let err = AppError::ModelError(Box::new(ModelErrorData {
            status_code: 404,
            error_type: "NOT_FOUND".to_string(),
            detail: "item not in vocab".to_string(),
            code: None,
            param: None,
            headers: None,
        }));
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_worker_crashed_still_sanitized() {
        use axum::response::IntoResponse;
        let err = AppError::WorkerCrashed("internal traceback details".to_string());
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);

        let body_bytes = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
        assert_eq!(body["error"]["type"], "server_error");
        // Must NOT leak internal details
        assert!(body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("unavailable"));
        assert!(!body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("traceback"));
        // Verify code + param are present
        assert_eq!(body["error"]["code"], "internal_error");
        assert_eq!(body["error"]["param"], serde_json::Value::Null);
    }

    // ===== New tests for code/param =====

    #[tokio::test]
    async fn test_error_response_has_code_field() {
        use axum::response::IntoResponse;
        let err = AppError::ModelNotFound("bert".to_string());
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let body_bytes = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
        assert_eq!(body["error"]["code"], "model_not_found");
        assert_eq!(body["error"]["param"], serde_json::Value::Null);
    }

    #[test]
    fn test_error_code_values_all_variants() {
        assert_eq!(
            AppError::ModelNotFound("x".into()).error_code(),
            "model_not_found"
        );
        assert_eq!(
            AppError::ModelNotReady("x".into()).error_code(),
            "model_not_ready"
        );
        assert_eq!(
            AppError::VersionNotFound("a".into(), "b".into()).error_code(),
            "version_not_found"
        );
        assert_eq!(
            AppError::VersionAlreadyLoaded("a".into(), "b".into()).error_code(),
            "version_already_loaded"
        );
        assert_eq!(
            AppError::InferenceTimeout("x".into()).error_code(),
            "timeout"
        );
        assert_eq!(AppError::QueueFull("x".into()).error_code(), "queue_full");
        assert_eq!(
            AppError::WorkerCrashed("x".into()).error_code(),
            "internal_error"
        );
        assert_eq!(
            AppError::Validation("x".into()).error_code(),
            "invalid_parameter_value"
        );
        assert_eq!(
            AppError::Config("x".into()).error_code(),
            "invalid_configuration"
        );
        assert_eq!(
            AppError::Internal("x".into()).error_code(),
            "internal_error"
        );
        assert_eq!(
            AppError::Transport("x".into()).error_code(),
            "internal_error"
        );
        assert_eq!(AppError::Python("x".into()).error_code(), "internal_error");
        assert_eq!(
            AppError::Serialization(
                serde_json::from_str::<serde_json::Value>("invalid").unwrap_err()
            )
            .error_code(),
            "parse_error"
        );
        assert_eq!(
            AppError::FrameTooLarge.error_code(),
            "content_size_limit_exceeded"
        );
    }

    #[test]
    fn test_param_defaults_to_none() {
        assert_eq!(AppError::ModelNotFound("x".into()).param(), None);
        assert_eq!(AppError::Validation("x".into()).param(), None);
    }

    #[tokio::test]
    async fn test_model_error_with_code_and_param() {
        use axum::response::IntoResponse;
        let err = AppError::ModelError(Box::new(ModelErrorData {
            status_code: 400,
            error_type: "invalid_request_error".into(),
            detail: "bad input".into(),
            code: Some("invalid_input".into()),
            param: Some("temperature".into()),
            headers: None,
        }));
        let response = err.into_response();
        let body_bytes = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
        assert_eq!(body["error"]["code"], "invalid_input");
        assert_eq!(body["error"]["param"], "temperature");
    }

    #[tokio::test]
    async fn test_model_error_with_code_no_param() {
        use axum::response::IntoResponse;
        let err = AppError::ModelError(Box::new(ModelErrorData {
            status_code: 400,
            error_type: "invalid_request_error".into(),
            detail: "bad input".into(),
            code: Some("invalid_input".into()),
            param: None,
            headers: None,
        }));
        let response = err.into_response();
        let body_bytes = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
        assert_eq!(body["error"]["code"], "invalid_input");
        assert_eq!(body["error"]["param"], serde_json::Value::Null);
    }

    #[tokio::test]
    async fn test_model_error_forwards_headers() {
        use axum::response::IntoResponse;
        let mut hdrs = std::collections::HashMap::new();
        hdrs.insert("retry-after".to_string(), "5".to_string());
        hdrs.insert("x-trace".to_string(), "abc".to_string());
        let err = AppError::ModelError(Box::new(ModelErrorData {
            status_code: 503,
            error_type: "model_error".to_string(),
            detail: "overloaded".to_string(),
            code: None,
            param: None,
            headers: Some(hdrs),
        }));
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers().get("retry-after").unwrap(), "5");
        assert_eq!(response.headers().get("x-trace").unwrap(), "abc");
    }

    // ===== Framework-level errors (route/method/body) =====

    #[tokio::test]
    async fn test_route_not_found_response() {
        use axum::response::IntoResponse;
        let response = AppError::RouteNotFound.into_response();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let body_bytes = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
        assert_eq!(body["error"]["type"], "not_found_error");
        assert_eq!(body["error"]["code"], "route_not_found");
        assert_eq!(body["error"]["param"], serde_json::Value::Null);
    }

    #[tokio::test]
    async fn test_method_not_allowed_response() {
        use axum::response::IntoResponse;
        let response = AppError::MethodNotAllowed.into_response();
        assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
        let body_bytes = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
        assert_eq!(body["error"]["type"], "method_not_allowed");
        assert_eq!(body["error"]["code"], "method_not_allowed");
        assert_eq!(body["error"]["param"], serde_json::Value::Null);
    }

    #[tokio::test]
    async fn test_version_already_loaded_response() {
        use axum::response::IntoResponse;
        let err = AppError::VersionAlreadyLoaded("m1".into(), "1".into());
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body_bytes = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
        assert_eq!(body["error"]["type"], "conflict_error");
        assert_eq!(body["error"]["code"], "version_already_loaded");
        assert_eq!(body["error"]["param"], serde_json::Value::Null);
    }

    #[tokio::test]
    async fn test_invalid_request_body_passthrough_detail() {
        use axum::response::IntoResponse;
        // Client should see the parse detail — it describes their own request
        // body and carries no internal information.
        let err = AppError::InvalidRequestBody(
            "Failed to parse the request body as JSON: expected value at line 1 column 1".into(),
        );
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body_bytes = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
        assert_eq!(body["error"]["type"], "invalid_request_error");
        assert_eq!(body["error"]["code"], "invalid_request_body");
        assert!(body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("expected value"));
        assert_eq!(body["error"]["param"], serde_json::Value::Null);
    }

    #[tokio::test]
    async fn test_invalid_query_param_passthrough_detail() {
        use axum::response::IntoResponse;
        let err =
            AppError::InvalidQueryParam("Failed to deserialize query string: invalid type".into());
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body_bytes = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
        assert_eq!(body["error"]["type"], "invalid_request_error");
        assert_eq!(body["error"]["code"], "invalid_query_param");
        assert!(body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("invalid type"));
        assert_eq!(body["error"]["param"], serde_json::Value::Null);
    }

    #[test]
    fn test_framework_error_codes() {
        assert_eq!(AppError::RouteNotFound.error_code(), "route_not_found");
        assert_eq!(
            AppError::MethodNotAllowed.error_code(),
            "method_not_allowed"
        );
        assert_eq!(
            AppError::InvalidRequestBody("x".into()).error_code(),
            "invalid_request_body"
        );
        assert_eq!(
            AppError::InvalidQueryParam("x".into()).error_code(),
            "invalid_query_param"
        );
    }

    // ===== C7: client errors (incl. 429) log at info, server errors at error =====

    use crate::test_tracing::event_counts;

    #[tokio::test]
    async fn test_client_errors_log_at_info_not_error() {
        use axum::response::IntoResponse;
        // 429 (rate limit) must not spam at ERROR under load — log at INFO.
        let c = event_counts(|| {
            let _ = AppError::RateLimitExceeded {
                retry_after_secs: 1,
            }
            .into_response();
        });
        assert_eq!(c.error, 0, "429 must not log at error");
        assert_eq!(c.info, 1, "429 should log at info");

        // 4xx validation likewise.
        let c = event_counts(|| {
            let _ = AppError::InvalidRequestBody("bad".into()).into_response();
        });
        assert_eq!(c.error, 0);
        assert_eq!(c.info, 1);
    }

    #[tokio::test]
    async fn test_server_errors_still_log_at_error() {
        use axum::response::IntoResponse;
        let c = event_counts(|| {
            let _ = AppError::WorkerCrashed("boom".into()).into_response();
        });
        assert_eq!(c.error, 1, "5xx must still log at error");
        assert_eq!(c.info, 0);
    }
}
