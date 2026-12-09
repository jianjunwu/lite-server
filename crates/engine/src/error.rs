use client_protocol::{CanonicalError, ErrorStatus, RetryClass};
use http::StatusCode;
use ids::{ModelId, VersionId};
use serde_json::json;
use std::collections::HashMap;
use std::io;

/// The application error type shared by the HTTP and gRPC adapters.
///
/// `#[non_exhaustive]`: downstream `match`es need a wildcard arm so new
/// variants can be added without a breaking change.
///
/// Documented exception: most variants carry an opaque, sanitized detail
/// `String` (e.g. `ModelNotFound`, `ModelNotReady`, `WorkerRecycling`)
/// rather than typed fields. Their payloads are arbitrary human-readable
/// context ("m/1", "m has no active version", "upload session not found"),
/// not identifiers, so they cannot be narrowed to `ModelId`/`VersionId`
/// without changing the wire text. Only variants whose payload is exactly a
/// validated model/version pair (`VersionNotFound`,
/// `VersionAlreadyLoaded`) carry typed IDs.
#[derive(thiserror::Error, Debug)]
#[non_exhaustive]
pub enum AppError {
    #[error("model not found: {0}")]
    ModelNotFound(String),

    #[error("model not ready: {0}")]
    ModelNotReady(String),

    #[error("model version not found: {model}/{version}")]
    VersionNotFound { model: ModelId, version: VersionId },

    #[error("model version already loaded: {model}/{version}")]
    VersionAlreadyLoaded { model: ModelId, version: VersionId },

    #[error("inference timeout: {0}")]
    InferenceTimeout(String),

    /// An IDLE reclaim — no bytes moved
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
    /// valid JSON (corrupt model output must surface as an upstream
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

    /// The capability exists but is unavailable in this process (HTTP 503,
    /// gRPC Unavailable) — e.g. the runtime logging control when an
    /// externally installed tracing subscriber owns the process. The detail
    /// is server-generated guidance, safe to surface.
    #[error("unavailable: {0}")]
    Unavailable(String),

    #[error("transport error: {0}")]
    Transport(String),

    #[error("backend error: {0}")]
    Backend(String),

    #[error("IO error: {0}")]
    Io(#[from] io::Error),

    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("frame too large")]
    FrameTooLarge,

    #[error("internal error: {0}")]
    Internal(String),

    /// Process startup failure. Unlike `Internal`, its Display is the original
    /// CLI text with no added prefix; the wire mapping stays the internal-error
    /// row. `run_server` uses this to keep startup output byte-identical.
    #[error("{0}")]
    Startup(String),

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

    /// Streaming ensemble DAG concurrency cap reached — HTTP 429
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
///
/// `retry` is the single retryability source: the HTTP `Retry-After` header
/// (into_canonical) and the gRPC `retry-after` metadata (retry_after_secs)
/// both render from it — never from parallel per-variant conditionals.
struct ErrorMapping<'a> {
    status: StatusCode,
    code: &'a str,
    error_type: &'a str,
    message: &'static str,
    retry: RetryClass,
}

impl AppError {
    /// Build [`AppError::VersionNotFound`] from raw name/version strings.
    ///
    /// Both strings passed ingress validation before any registry lookup, so
    /// typed construction cannot fail here; a failure is an internal
    /// invariant break and collapses to `Internal` rather than panicking on
    /// a request path.
    pub fn version_not_found(model: &str, version: &str) -> Self {
        match (ModelId::try_new(model), VersionId::try_new(version)) {
            (Ok(model), Ok(version)) => AppError::VersionNotFound { model, version },
            _ => AppError::Internal(format!("version not found: {model}/{version}")),
        }
    }

    /// Build [`AppError::VersionAlreadyLoaded`] from raw name/version
    /// strings. Same validation invariant as [`AppError::version_not_found`].
    pub fn version_already_loaded(model: &str, version: &str) -> Self {
        match (ModelId::try_new(model), VersionId::try_new(version)) {
            (Ok(model), Ok(version)) => AppError::VersionAlreadyLoaded { model, version },
            _ => AppError::Internal(format!("version already loaded: {model}/{version}")),
        }
    }

    fn mapping(&self) -> ErrorMapping<'_> {
        match self {
            AppError::ModelError(d) => {
                let status = model_error_http_status(d.status_code);
                ErrorMapping {
                    status,
                    code: d.code.as_deref().unwrap_or(d.error_type.as_str()),
                    error_type: d.error_type.as_str(),
                    message: "model error",
                    retry: model_error_retry_class(status),
                }
            }
            AppError::ModelNotFound(_) => ErrorMapping {
                status: StatusCode::NOT_FOUND,
                code: "model_not_found",
                error_type: "not_found_error",
                message: "model not found",
                retry: RetryClass::NotRetryable,
            },
            AppError::ModelNotReady(_) => ErrorMapping {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: "model_not_ready",
                error_type: "model_not_ready",
                message: "model not ready",
                retry: RetryClass::RetryAfter(1),
            },
            AppError::VersionNotFound { .. } => ErrorMapping {
                status: StatusCode::NOT_FOUND,
                code: "version_not_found",
                error_type: "not_found_error",
                message: "model version not found",
                retry: RetryClass::NotRetryable,
            },
            AppError::VersionAlreadyLoaded { .. } => ErrorMapping {
                status: StatusCode::CONFLICT,
                code: "version_already_loaded",
                error_type: "conflict_error",
                message: "model version already loaded",
                retry: RetryClass::NotRetryable,
            },
            AppError::InferenceTimeout(_) => ErrorMapping {
                status: StatusCode::GATEWAY_TIMEOUT,
                code: "timeout",
                error_type: "server_error",
                message: "inference timeout",
                retry: RetryClass::Retryable,
            },
            AppError::IdleTimeout(_) => ErrorMapping {
                status: StatusCode::GATEWAY_TIMEOUT,
                code: "idle_timeout",
                error_type: "server_error",
                message: "idle timeout",
                retry: RetryClass::Retryable,
            },
            AppError::QueueFull(_) => ErrorMapping {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: "queue_full",
                error_type: "queue_full",
                message: "queue full",
                retry: RetryClass::RetryAfter(1),
            },
            AppError::WorkerCrashed(_) => ErrorMapping {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                code: "internal_error",
                error_type: "server_error",
                message: "service temporarily unavailable",
                retry: RetryClass::Retryable,
            },
            AppError::BadGateway(_) => ErrorMapping {
                status: StatusCode::BAD_GATEWAY,
                code: "bad_gateway",
                error_type: "server_error",
                message: "bad gateway",
                retry: RetryClass::RetryAfter(1),
            },
            AppError::Validation(_) => ErrorMapping {
                status: StatusCode::BAD_REQUEST,
                code: "invalid_parameter_value",
                error_type: "invalid_request_error",
                message: "validation error",
                retry: RetryClass::NotRetryable,
            },
            AppError::Conflict(_) => ErrorMapping {
                status: StatusCode::CONFLICT,
                code: "conflict",
                error_type: "conflict_error",
                message: "conflict with current state",
                retry: RetryClass::NotRetryable,
            },
            AppError::Config(_) => ErrorMapping {
                status: StatusCode::BAD_REQUEST,
                code: "invalid_configuration",
                error_type: "invalid_request_error",
                message: "invalid configuration",
                retry: RetryClass::NotRetryable,
            },
            AppError::NotImplemented(_) => ErrorMapping {
                status: StatusCode::NOT_IMPLEMENTED,
                code: "not_implemented",
                error_type: "not_implemented",
                message: "capability not implemented",
                retry: RetryClass::NotRetryable,
            },
            AppError::Unavailable(_) => ErrorMapping {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: "unavailable",
                error_type: "server_error",
                message: "service unavailable",
                // A missing in-process capability (e.g. an externally owned
                // subscriber) does not heal by retrying.
                retry: RetryClass::NotRetryable,
            },
            AppError::Transport(_) => ErrorMapping {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                code: "internal_error",
                error_type: "server_error",
                message: "transport error",
                retry: RetryClass::NotRetryable,
            },
            AppError::Backend(_) => ErrorMapping {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                code: "internal_error",
                error_type: "server_error",
                message: "internal server error",
                retry: RetryClass::NotRetryable,
            },
            AppError::Io(_) => ErrorMapping {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                code: "internal_error",
                error_type: "server_error",
                message: "internal server error",
                retry: RetryClass::NotRetryable,
            },
            AppError::Serialization(_) => ErrorMapping {
                status: StatusCode::BAD_REQUEST,
                code: "parse_error",
                error_type: "invalid_request_error",
                message: "serialization error",
                retry: RetryClass::NotRetryable,
            },
            AppError::FrameTooLarge => ErrorMapping {
                status: StatusCode::PAYLOAD_TOO_LARGE,
                code: "content_size_limit_exceeded",
                error_type: "invalid_request_error",
                message: "message too large",
                retry: RetryClass::NotRetryable,
            },
            AppError::Internal(_) | AppError::Startup(_) => ErrorMapping {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                code: "internal_error",
                error_type: "server_error",
                message: "internal server error",
                retry: RetryClass::NotRetryable,
            },
            AppError::RouteNotFound => ErrorMapping {
                status: StatusCode::NOT_FOUND,
                code: "route_not_found",
                error_type: "not_found_error",
                message: "route not found",
                retry: RetryClass::NotRetryable,
            },
            AppError::MethodNotAllowed => ErrorMapping {
                status: StatusCode::METHOD_NOT_ALLOWED,
                code: "method_not_allowed",
                error_type: "method_not_allowed",
                message: "method not allowed",
                retry: RetryClass::NotRetryable,
            },
            AppError::InvalidRequestBody(_) => ErrorMapping {
                status: StatusCode::BAD_REQUEST,
                code: "invalid_request_body",
                error_type: "invalid_request_error",
                message: "invalid request body",
                retry: RetryClass::NotRetryable,
            },
            AppError::InvalidQueryParam(_) => ErrorMapping {
                status: StatusCode::BAD_REQUEST,
                code: "invalid_query_param",
                error_type: "invalid_request_error",
                message: "invalid query parameter",
                retry: RetryClass::NotRetryable,
            },
            AppError::PayloadTooLarge { .. } => ErrorMapping {
                status: StatusCode::PAYLOAD_TOO_LARGE,
                code: "payload_too_large",
                error_type: "invalid_request_error",
                message: "payload too large",
                retry: RetryClass::NotRetryable,
            },
            AppError::RangeNotSatisfiable { .. } => ErrorMapping {
                status: StatusCode::RANGE_NOT_SATISFIABLE,
                code: "range_not_satisfiable",
                error_type: "invalid_request_error",
                message: "range not satisfiable",
                retry: RetryClass::NotRetryable,
            },
            AppError::UnsupportedMediaType(_) => ErrorMapping {
                status: StatusCode::UNSUPPORTED_MEDIA_TYPE,
                code: "unsupported_media_type",
                error_type: "invalid_request_error",
                message: "unsupported media type",
                retry: RetryClass::NotRetryable,
            },
            AppError::RateLimitExceeded { retry_after_secs } => ErrorMapping {
                status: StatusCode::TOO_MANY_REQUESTS,
                code: "rate_limit_exceeded",
                error_type: "rate_limit_exceeded",
                message: "rate limit exceeded",
                retry: RetryClass::RetryAfter(*retry_after_secs),
            },
            AppError::WorkerRecycling(_) => ErrorMapping {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: "worker_recycling",
                error_type: "worker_recycling",
                message: "worker recycling",
                retry: RetryClass::RetryAfter(1),
            },
            AppError::StreamingCapacityExceeded(_) => ErrorMapping {
                status: StatusCode::TOO_MANY_REQUESTS,
                code: "streaming_capacity_exceeded",
                error_type: "streaming_capacity_exceeded",
                message: "streaming capacity exceeded",
                retry: RetryClass::RetryAfter(1),
            },
            AppError::Unauthorized(_) => ErrorMapping {
                status: StatusCode::UNAUTHORIZED,
                code: "unauthorized",
                error_type: "authentication_error",
                message: "unauthorized",
                retry: RetryClass::NotRetryable,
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
    pub fn client_message(&self) -> String {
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
            // Server-generated availability guidance (no internal state).
            AppError::Unavailable(detail) => detail.clone(),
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

    /// Retryability classification from the mapping table — the single
    /// source both transports render from (see [`RetryClass`]).
    pub fn retry_class(&self) -> RetryClass {
        self.mapping().retry
    }

    /// Retry hint shared by the HTTP Retry-After header and gRPC metadata.
    /// Present exactly when the table classifies the error
    /// [`RetryClass::RetryAfter`].
    pub fn retry_after_secs(&self) -> Option<u64> {
        self.mapping().retry.retry_after_secs()
    }
}

/// Clamp a worker-supplied status_code to the true HTTP response range
/// (100..=599). `StatusCode::from_u16` accepts 600..=999, so a junk code
/// (e.g. 999) would otherwise go onto the wire as a nonstandard status line;
/// out-of-range values collapse to 500.
/// Retryability for a model-author error, derived from the clamped status:
/// the transient/overload statuses (429/502/503/504 — the same family
/// `http_status_to_grpc_code` maps to Unavailable/ResourceExhausted) classify
/// retryable; everything else is the model's deliberate rejection and fails
/// identically on retry. A model-supplied backoff hint already rides
/// `ModelErrorData::headers` verbatim, so no hint is duplicated here. A
/// model-raised 500 stays NotRetryable — unlike WorkerCrashed (a specific
/// infrastructure condition with a server-side respawn budget), an opaque
/// model 500 gives no evidence a retry can succeed.
fn model_error_retry_class(status: StatusCode) -> RetryClass {
    match status.as_u16() {
        429 | 502 | 503 | 504 => RetryClass::Retryable,
        _ => RetryClass::NotRetryable,
    }
}

fn model_error_http_status(code: u16) -> StatusCode {
    match code {
        100..=599 => StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

impl AppError {
    /// Convert to the protocol-neutral error value. Field values are
    /// moved verbatim from the existing `IntoResponse` mapping (no behavior
    /// change, byte snapshots gate it); only the JSON assembly moves, not the
    /// mapping logic. All wire assembly lives in the `protocol::render`
    /// dispatch.
    pub fn into_canonical(self) -> CanonicalError {
        // ModelError: the model author explicitly exposes status/message/header
        // (not sanitized), logged at info because the model rejected the
        // request rather than the server failing.
        if let AppError::ModelError(d) = &self {
            // The Option is preserved: when the model supplies no code the
            // wire carries `"code": null` (existing bytes, gated by the
            // snapshot).
            let mut error = CanonicalError::new(
                ErrorStatus::from_u16(model_error_http_status(d.status_code).as_u16()),
                d.error_type.clone(),
                d.detail.clone(),
            )
            .with_from_model()
            .with_log_detail(d.detail.clone());
            if let Some(code) = &d.code {
                error = error.with_code(code.clone());
            }
            if let Some(param) = &d.param {
                error = error.with_param(param.clone());
            }
            if let Some(headers) = &d.headers {
                error = error.with_headers(headers.clone());
            }
            return error;
        }
        // PayloadTooLarge: 413 plus extra{max_size, actual_size}. Each protocol
        // renderer decides whether to include it (Legacy includes it; KServe
        // drops it per spec).
        if let AppError::PayloadTooLarge {
            max_size,
            actual_size,
        } = &self
        {
            return CanonicalError::new(
                ErrorStatus::PAYLOAD_TOO_LARGE,
                "invalid_request_error",
                self.client_message(),
            )
            .with_code(self.error_code())
            .with_extra(json!({ "max_size": max_size, "actual_size": actual_size }))
            .with_log_detail(self.to_string());
        }
        // RangeNotSatisfiable: 416 + Content-Range: bytes */size (RFC 9110
        // — the client needs the complete length to resume correctly).
        if let AppError::RangeNotSatisfiable { size } = &self {
            return CanonicalError::new(
                ErrorStatus::RANGE_NOT_SATISFIABLE,
                "invalid_request_error",
                self.client_message(),
            )
            .with_code(self.error_code())
            .with_headers(HashMap::from([(
                "content-range".to_string(),
                format!("bytes */{}", size),
            )]))
            .with_log_detail(self.to_string());
        }
        let mapping = self.mapping();
        let status = ErrorStatus::from_u16(mapping.status.as_u16());
        // Retry-After renders exactly when the table classifies the error
        // RetryAfter: transient capacity/availability rejections carry a 1s
        // hint; rate limiting carries its configured window.
        let headers = mapping
            .retry
            .retry_after_secs()
            .map(|secs| HashMap::from([("retry-after".to_string(), secs.to_string())]));
        let mut error = CanonicalError::new(status, mapping.error_type, self.client_message())
            .with_code(mapping.code)
            .with_log_detail(self.to_string());
        if let Some(param) = self.param() {
            error = error.with_param(param);
        }
        if let Some(headers) = headers {
            error = error.with_headers(headers);
        }
        error
    }
}

impl From<client_protocol::CodecError> for AppError {
    fn from(err: client_protocol::CodecError) -> Self {
        match err {
            client_protocol::CodecError::Invalid(message) => AppError::InvalidRequestBody(message),
            client_protocol::CodecError::Serialization(error) => AppError::Serialization(error),
            // CodecError is #[non_exhaustive]; a future variant fails closed
            // as Internal until this mapping learns it.
            other => AppError::Internal(other.to_string()),
        }
    }
}

/// A configuration failure reached while building a transport. Config errors
/// are client/operator errors (HTTP 400), not internal failures, so they map
/// to the dedicated `Config` variant instead of `Internal`.
impl From<crate::config::ConfigError> for AppError {
    fn from(err: crate::config::ConfigError) -> Self {
        AppError::Config(err.to_string())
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

    /// A worker-supplied status_code outside the true HTTP response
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
    fn startup_display_is_unprefixed_but_maps_to_internal_error() {
        let err = AppError::Startup("Server error: bind failed".to_string());
        assert_eq!(err.to_string(), "Server error: bind failed");
        assert_eq!(err.http_status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(err.error_code(), "internal_error");
        assert_eq!(err.pub_error_message(), "internal server error");
        assert_eq!(err.retry_class(), RetryClass::NotRetryable);
    }

    /// `Unavailable` is the in-process-capability 503 (e.g. the runtime
    /// logging control under an externally owned subscriber): server-generated
    /// detail passes through, and the condition does not heal by retrying.
    #[test]
    fn unavailable_maps_to_503_with_passthrough_detail() {
        let err = AppError::Unavailable("runtime logging control is unavailable".to_string());
        assert_eq!(err.http_status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(err.error_code(), "unavailable");
        assert_eq!(err.retry_class(), RetryClass::NotRetryable);
        assert_eq!(
            err.client_message(),
            "runtime logging control is unavailable"
        );
        assert_eq!(err.pub_error_message(), "service unavailable");
    }

    #[test]
    fn test_pub_error_message_variants() {
        assert_eq!(
            AppError::ModelNotReady("x".to_string()).pub_error_message(),
            "model not ready"
        );
        assert_eq!(
            AppError::version_not_found("a", "b").pub_error_message(),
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
            AppError::Backend("x".to_string()).pub_error_message(),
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

    // --- retryability classification (the ErrorMapping table's `retry` column) ---

    /// One instance of every AppError variant. Paired with the exhaustive
    /// `expected_retry_class` match below: adding a variant fails to compile
    /// here, forcing a deliberate classification in the table and this test.
    fn all_variants() -> Vec<AppError> {
        vec![
            model_error(400),
            AppError::ModelNotFound("m".into()),
            AppError::ModelNotReady("m".into()),
            AppError::version_not_found("m", "1"),
            AppError::version_already_loaded("m", "1"),
            AppError::InferenceTimeout("m".into()),
            AppError::IdleTimeout("m".into()),
            AppError::QueueFull("m".into()),
            AppError::WorkerCrashed("m".into()),
            AppError::BadGateway("m".into()),
            AppError::Validation("m".into()),
            AppError::Conflict("m".into()),
            AppError::Config("m".into()),
            AppError::NotImplemented("m".into()),
            AppError::Transport("m".into()),
            AppError::Backend("m".into()),
            AppError::Io(std::io::Error::other("io")),
            AppError::Serialization(serde_json::from_str::<serde_json::Value>("x").unwrap_err()),
            AppError::FrameTooLarge,
            AppError::Internal("m".into()),
            AppError::Startup("m".into()),
            AppError::RouteNotFound,
            AppError::MethodNotAllowed,
            AppError::InvalidRequestBody("m".into()),
            AppError::InvalidQueryParam("m".into()),
            AppError::PayloadTooLarge {
                max_size: 1,
                actual_size: Some(2),
            },
            AppError::RangeNotSatisfiable { size: 1 },
            AppError::UnsupportedMediaType("m".into()),
            AppError::RateLimitExceeded {
                retry_after_secs: 7,
            },
            AppError::WorkerRecycling("m".into()),
            AppError::StreamingCapacityExceeded("m".into()),
            AppError::Unauthorized("m".into()),
            AppError::Unavailable("m".into()),
        ]
    }

    /// The deliberate classification per variant (no wildcard arm — see
    /// `all_variants`). The ModelError instance is a 400; per-status derivation
    /// is pinned separately in `model_error_retryability_derives_from_status`.
    fn expected_retry_class(e: &AppError) -> RetryClass {
        match e {
            AppError::ModelError(_) => RetryClass::NotRetryable,
            AppError::ModelNotFound(_) => RetryClass::NotRetryable,
            AppError::ModelNotReady(_) => RetryClass::RetryAfter(1),
            AppError::VersionNotFound { .. } => RetryClass::NotRetryable,
            AppError::VersionAlreadyLoaded { .. } => RetryClass::NotRetryable,
            // Deadlines are transient: a later retry can land on a healthy worker.
            AppError::InferenceTimeout(_) => RetryClass::Retryable,
            AppError::IdleTimeout(_) => RetryClass::Retryable,
            AppError::QueueFull(_) => RetryClass::RetryAfter(1),
            // The respawn budget makes a later retry meaningful.
            AppError::WorkerCrashed(_) => RetryClass::Retryable,
            AppError::BadGateway(_) => RetryClass::RetryAfter(1),
            AppError::Validation(_) => RetryClass::NotRetryable,
            AppError::Conflict(_) => RetryClass::NotRetryable,
            AppError::Config(_) => RetryClass::NotRetryable,
            AppError::NotImplemented(_) => RetryClass::NotRetryable,
            // A missing in-process capability does not heal by retrying.
            AppError::Unavailable(_) => RetryClass::NotRetryable,
            AppError::Transport(_) => RetryClass::NotRetryable,
            AppError::Backend(_) => RetryClass::NotRetryable,
            AppError::Io(_) => RetryClass::NotRetryable,
            AppError::Serialization(_) => RetryClass::NotRetryable,
            AppError::FrameTooLarge => RetryClass::NotRetryable,
            AppError::Internal(_) | AppError::Startup(_) => RetryClass::NotRetryable,
            AppError::RouteNotFound => RetryClass::NotRetryable,
            AppError::MethodNotAllowed => RetryClass::NotRetryable,
            AppError::InvalidRequestBody(_) => RetryClass::NotRetryable,
            AppError::InvalidQueryParam(_) => RetryClass::NotRetryable,
            AppError::PayloadTooLarge { .. } => RetryClass::NotRetryable,
            AppError::RangeNotSatisfiable { .. } => RetryClass::NotRetryable,
            AppError::UnsupportedMediaType(_) => RetryClass::NotRetryable,
            AppError::RateLimitExceeded { retry_after_secs } => {
                RetryClass::RetryAfter(*retry_after_secs)
            }
            AppError::WorkerRecycling(_) => RetryClass::RetryAfter(1),
            AppError::StreamingCapacityExceeded(_) => RetryClass::RetryAfter(1),
            AppError::Unauthorized(_) => RetryClass::NotRetryable,
        }
    }

    #[test]
    fn every_variant_has_a_deliberate_retry_class() {
        for e in all_variants() {
            assert_eq!(e.retry_class(), expected_retry_class(&e), "{e:?}");
        }
    }

    #[test]
    fn model_error_retryability_derives_from_status() {
        for (status, expected) in [
            (400, RetryClass::NotRetryable),
            (404, RetryClass::NotRetryable),
            (500, RetryClass::NotRetryable),
            (429, RetryClass::Retryable),
            (502, RetryClass::Retryable),
            (503, RetryClass::Retryable),
            (504, RetryClass::Retryable),
        ] {
            assert_eq!(
                model_error(status).retry_class(),
                expected,
                "status {status}"
            );
        }
    }

    /// Wire level (HTTP face): the canonical error carries a `retry-after`
    /// header exactly when the table classifies the variant RetryAfter —
    /// Retryable-without-hint and NotRetryable never grow one.
    #[test]
    fn retry_after_header_renders_exactly_where_the_table_says() {
        for e in all_variants() {
            let expected = e.retry_class().retry_after_secs().map(|s| s.to_string());
            let canonical = e.into_canonical();
            let header = canonical
                .headers()
                .and_then(|h| h.get("retry-after"))
                .cloned();
            assert_eq!(header, expected, "{canonical:?}");
        }
    }

    /// retry_after_secs (the gRPC metadata source) is the hint of the same
    /// classification — the two accessors can never disagree.
    #[test]
    fn retry_after_secs_is_the_class_hint() {
        for e in all_variants() {
            assert_eq!(
                e.retry_after_secs(),
                e.retry_class().retry_after_secs(),
                "{e:?}"
            );
        }
    }

    // --- structured Version* variants ---

    /// The typed fields carry the validated IDs and the Display text stays
    /// byte-identical to the pre-typing tuple form (`model/version`).
    #[test]
    fn version_variants_carry_typed_ids_and_legacy_display() {
        let err = AppError::version_not_found("m1", "1.0");
        assert_eq!(err.to_string(), "model version not found: m1/1.0");
        match &err {
            AppError::VersionNotFound { model, version } => {
                assert_eq!(model.as_str(), "m1");
                assert_eq!(version.as_str(), "1.0");
            }
            other => panic!("expected VersionNotFound, got {other:?}"),
        }

        let err = AppError::version_already_loaded("m1", "1.0");
        assert_eq!(err.to_string(), "model version already loaded: m1/1.0");
        match &err {
            AppError::VersionAlreadyLoaded { model, version } => {
                assert_eq!(model.as_str(), "m1");
                assert_eq!(version.as_str(), "1.0");
            }
            other => panic!("expected VersionAlreadyLoaded, got {other:?}"),
        }
    }

    /// The typed variants are leaf errors: no underlying cause.
    #[test]
    fn version_variants_have_no_source() {
        use std::error::Error;
        assert!(AppError::version_not_found("m", "1").source().is_none());
        assert!(AppError::version_already_loaded("m", "1")
            .source()
            .is_none());
    }

    /// Io and Serialization keep their underlying cause reachable through
    /// `std::error::Error::source`.
    #[test]
    fn io_and_serialization_expose_their_source() {
        use std::error::Error;
        let io = AppError::Io(std::io::Error::other("disk gone"));
        assert_eq!(io.source().unwrap().to_string(), "disk gone");
        let ser =
            AppError::Serialization(serde_json::from_str::<serde_json::Value>("x").unwrap_err());
        assert!(ser.source().is_some());
    }
}
