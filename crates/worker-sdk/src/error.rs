//! Typed backend error.
//!
//! The runtime maps this type to a worker-protocol error frame. The SDK never
//! depends on an HTTP framework, so the mapping is expressed as plain fields.

use crate::wire::Headers;

// The shared retry vocabulary lives in the dependency-free `ids` leaf and is
// re-exported here so worker authors name one type across both axes.
pub use ids::RetryClass;

/// Stable error class carried into the structured wire body.
///
/// `#[non_exhaustive]`: new classes may be added, so downstream `match`es
/// need a wildcard arm. The wire rendering of unknown future classes is
/// decided here, not by callers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorKind {
    BadRequest,
    Unauthorized,
    Forbidden,
    NotFound,
    Internal,
    Unavailable,
    NotImplemented,
    DeadlineExceeded,
    ModelError,
}

impl ErrorKind {
    /// The wire `error.type` string for this class.
    ///
    /// The Python worker and the core's error table are the source of truth
    /// (`tests/parity/error-mapping.json`). `DeadlineExceeded` deliberately
    /// renders as `server_error`: a pre-dispatch 504 carries the code
    /// `deadline_exceeded` instead, matching Python's dispatch path.
    pub const fn error_type(self) -> &'static str {
        match self {
            Self::BadRequest => "invalid_request_error",
            Self::Unauthorized => "authentication_error",
            Self::Forbidden => "permission_denied_error",
            Self::NotFound => "not_found_error",
            Self::Internal => "server_error",
            Self::Unavailable => "service_unavailable",
            Self::NotImplemented => "not_implemented",
            Self::DeadlineExceeded => "server_error",
            Self::ModelError => "model_error",
        }
    }
}

/// Error returned by every `Backend` method.
///
/// Deliberate exception to the thiserror convention used by the other public
/// error types: `BackendError` is a `Clone`/`PartialEq`/`Eq` value type with
/// private fields and no underlying source error, so a manual `Display` impl
/// keeps it a plain comparable data carrier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackendError {
    kind: ErrorKind,
    status_code: Option<u16>,
    /// Boxed so the value-carried error stays under clippy's
    /// `result_large_err` threshold; `code()` and `with_code` are unchanged.
    code: Option<Box<str>>,
    detail: String,
    param: Option<String>,
    headers: Headers,
    retryable: bool,
    /// Author-supplied `error_type` override (Python `HTTPException.error_type`
    /// parity). The table covers built-in constructors only.
    error_type: Option<String>,
}

impl BackendError {
    /// The request is malformed; maps to `400` / `INVALID_ARGUMENT`.
    pub fn bad_request(detail: impl Into<String>) -> Self {
        Self::new(ErrorKind::BadRequest, Some(400), None, detail)
    }

    /// Authentication is missing or invalid; maps to `401` /
    /// `UNAUTHENTICATED`.
    pub fn unauthorized(detail: impl Into<String>) -> Self {
        Self::new(ErrorKind::Unauthorized, Some(401), None, detail)
    }

    /// The caller is authenticated but not permitted; maps to `403` /
    /// `PERMISSION_DENIED`.
    pub fn forbidden(detail: impl Into<String>) -> Self {
        Self::new(ErrorKind::Forbidden, Some(403), None, detail)
    }

    /// The requested model/route does not exist; maps to `404` / `NOT_FOUND`.
    pub fn not_found(detail: impl Into<String>) -> Self {
        Self::new(ErrorKind::NotFound, Some(404), None, detail)
    }

    /// Unexpected failure; maps to `500` / `INTERNAL`.
    ///
    /// The origin is `internal`, so the core sanitizes the detail and treats
    /// the failure as a model-code bug. Use [`Self::server_error`] instead
    /// when the detail is meant for the caller.
    pub fn internal(detail: impl Into<String>) -> Self {
        Self::new(ErrorKind::Internal, Some(500), None, detail)
    }

    /// Author-declared `500` with wire type `server_error`; the origin is
    /// `model`, so the detail reaches the caller (Python `InternalServerError`
    /// parity).
    pub fn server_error(detail: impl Into<String>) -> Self {
        Self::model_error(500, detail).with_error_type("server_error")
    }

    /// Transient failure; maps to `503` / `UNAVAILABLE` and is retryable.
    pub fn unavailable(detail: impl Into<String>) -> Self {
        let mut error = Self::new(ErrorKind::Unavailable, Some(503), None, detail);
        error.retryable = true;
        error
    }

    /// The backend does not implement the advertised surface; maps to `501` /
    /// `FAILED_PRECONDITION` on the stream face.
    pub fn not_implemented(capability: &str) -> Self {
        Self::new(
            ErrorKind::NotImplemented,
            Some(501),
            None,
            format!("{capability} is not implemented by this backend"),
        )
    }

    /// The request deadline elapsed before the backend could run; maps to
    /// `504` with wire type `server_error` and code `deadline_exceeded`.
    /// Not retryable: the caller's budget is gone.
    pub fn deadline_exceeded(detail: impl Into<String>) -> Self {
        Self::new(
            ErrorKind::DeadlineExceeded,
            Some(504),
            Some("deadline_exceeded".into()),
            detail,
        )
    }

    /// The caller cancelled the in-flight request; maps to `504` with wire
    /// type `server_error` and code `cancelled`. Not retryable: the caller
    /// already abandoned the request.
    pub fn cancelled() -> Self {
        Self::new(
            ErrorKind::DeadlineExceeded,
            Some(504),
            Some("cancelled".into()),
            "request cancelled",
        )
    }

    /// Model-defined error with an explicit status. The wire type defaults to
    /// `model_error`; code, param, and headers come from the builders.
    pub fn model_error(status_code: u16, detail: impl Into<String>) -> Self {
        Self::new(ErrorKind::ModelError, Some(status_code), None, detail)
    }

    fn new(
        kind: ErrorKind,
        status_code: Option<u16>,
        code: Option<Box<str>>,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            kind,
            status_code,
            code,
            detail: detail.into(),
            param: None,
            headers: Headers::default(),
            retryable: false,
            error_type: None,
        }
    }

    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    pub fn status_code(&self) -> Option<u16> {
        self.status_code
    }

    pub fn code(&self) -> Option<&str> {
        self.code.as_deref()
    }

    /// The human-readable error detail (Python `HTTPException.detail`
    /// parity). The wire JSON key remains `"message"`.
    pub fn detail(&self) -> &str {
        &self.detail
    }

    /// The wire `error.type` string: an author override when set, otherwise
    /// the class default.
    pub fn error_type(&self) -> &str {
        self.error_type
            .as_deref()
            .unwrap_or_else(|| self.kind.error_type())
    }

    /// The request parameter that caused the error, rendered as `"param"` in
    /// the structured error body (or `null` when absent) — Python
    /// `HTTPException.param` parity.
    pub fn param(&self) -> Option<&str> {
        self.param.as_deref()
    }

    pub fn headers(&self) -> &Headers {
        &self.headers
    }

    /// Retryability classification in the shared [`RetryClass`] vocabulary.
    ///
    /// A retryable error carrying a parseable `Retry-After` header yields
    /// [`RetryClass::RetryAfter`] with the hint in seconds; any other
    /// retryable error yields [`RetryClass::Retryable`]; a non-retryable
    /// error yields [`RetryClass::NotRetryable`]. The stored flag,
    /// constructors, and wire rendering are unchanged.
    pub fn retry_class(&self) -> RetryClass {
        if !self.retryable {
            return RetryClass::NotRetryable;
        }
        match self
            .headers
            .get("retry-after")
            .and_then(|value| value.trim().parse::<u64>().ok())
        {
            Some(secs) => RetryClass::RetryAfter(secs),
            None => RetryClass::Retryable,
        }
    }

    /// Whether retrying the identical request can succeed — a compatibility
    /// shim over [`BackendError::retry_class`].
    pub fn retryable(&self) -> bool {
        self.retry_class().is_retryable()
    }

    /// Where the failure originated, for the core's retry and outlier-ejection
    /// policy.
    ///
    /// A deadline or cancellation maps to `"cancel"` (the caller's budget is
    /// gone; it is not a model fault), an internal failure maps to
    /// `"internal"` (unexpected backend state, not the request's fault), and
    /// every author-declared class maps to `"model"`. The runtime stamps this
    /// value onto the wire frame.
    pub const fn error_origin(&self) -> &'static str {
        match self.kind {
            ErrorKind::DeadlineExceeded => "cancel",
            ErrorKind::Internal => "internal",
            _ => "model",
        }
    }

    /// Attach response headers to the error (for example `Retry-After`).
    #[must_use]
    pub fn with_headers(mut self, headers: Headers) -> Self {
        self.headers = headers;
        self
    }

    /// Name the offending request parameter, rendered as `"param"` in the
    /// structured error body.
    #[must_use]
    pub fn with_param(mut self, param: impl Into<String>) -> Self {
        self.param = Some(param.into());
        self
    }

    /// Attach a stable machine-readable code, rendered as `"code"` in the
    /// structured error body (for example `invalid_triton_binary_head`).
    #[must_use]
    pub fn with_code(mut self, code: impl Into<String>) -> Self {
        self.code = Some(code.into().into_boxed_str());
        self
    }

    /// Override the wire `error.type` string (Python
    /// `HTTPException.error_type` parity).
    #[must_use]
    pub fn with_error_type(mut self, error_type: impl Into<String>) -> Self {
        self.error_type = Some(error_type.into());
        self
    }
}

impl std::fmt::Display for BackendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}: {}",
            self.code().unwrap_or(self.error_type()),
            self.detail
        )
    }
}

impl std::error::Error for BackendError {}

#[cfg(test)]
mod tests {
    use super::*;

    /// Build the error the table row names. `model_error` takes a caller
    /// status, so the parity test picks 418 and asserts it survives.
    fn construct(rust_constructor: &str, detail: &str) -> BackendError {
        match rust_constructor {
            "bad_request" => BackendError::bad_request(detail),
            "unauthorized" => BackendError::unauthorized(detail),
            "forbidden" => BackendError::forbidden(detail),
            "not_found" => BackendError::not_found(detail),
            "internal" => BackendError::internal(detail),
            "server_error" => BackendError::server_error(detail),
            "unavailable" => BackendError::unavailable(detail),
            "not_implemented" => BackendError::not_implemented(detail),
            "deadline_exceeded" => BackendError::deadline_exceeded(detail),
            "cancelled" => BackendError::cancelled(),
            "model_error" => BackendError::model_error(418, detail),
            other => panic!("unexpected rust_constructor {other:?}"),
        }
    }

    fn expected_constructors() -> std::collections::BTreeSet<&'static str> {
        [
            "bad_request",
            "unauthorized",
            "forbidden",
            "not_found",
            "internal",
            "server_error",
            "unavailable",
            "not_implemented",
            "deadline_exceeded",
            "cancelled",
            "model_error",
        ]
        .into_iter()
        .collect()
    }

    #[test]
    fn error_table_matches_every_constructor() {
        let table: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/parity/error-mapping.json"))
                .expect("error-mapping.json must be valid JSON");
        assert_eq!(table["version"], 1, "table version");
        let rows = table["errors"]
            .as_array()
            .expect("error-mapping.json must carry an errors array");

        let mut seen = std::collections::BTreeSet::new();
        for row in rows {
            let id = row["id"].as_str().expect("row id");
            let rust_constructor = row["rust_constructor"].as_str().expect("row constructor");
            seen.insert(rust_constructor);

            let error = construct(rust_constructor, "detail");
            let expected_status = if rust_constructor == "model_error" {
                418
            } else {
                row["status"].as_u64().expect("row status") as u16
            };
            assert_eq!(
                error.status_code(),
                Some(expected_status),
                "status for {id}"
            );
            assert_eq!(
                error.error_type(),
                row["error_type"].as_str().expect("row error_type"),
                "error_type for {id}"
            );
            assert_eq!(error.code(), row["code"].as_str(), "code for {id}");
        }

        assert_eq!(
            seen,
            expected_constructors(),
            "the table's constructor set must stay closed"
        );
    }

    #[test]
    fn param_defaults_to_none_and_with_param_sets_it() {
        assert_eq!(BackendError::bad_request("bad shape").param(), None);
        assert_eq!(BackendError::unauthorized("who").param(), None);
        assert_eq!(BackendError::forbidden("nope").param(), None);
        assert_eq!(BackendError::not_found("no such model").param(), None);
        assert_eq!(BackendError::unavailable("worker restarting").param(), None);
        assert_eq!(BackendError::internal("boom").param(), None);
        assert_eq!(
            BackendError::deadline_exceeded("deadline elapsed").param(),
            None
        );
        assert_eq!(BackendError::not_implemented("bidi").param(), None);
        assert_eq!(
            BackendError::model_error(422, "input too long").param(),
            None
        );

        let err = BackendError::bad_request("bad shape").with_param("inputs[0].shape");
        assert_eq!(err.param(), Some("inputs[0].shape"));

        // The builder composes with the other builders in any order.
        let mut headers = Headers::new();
        headers.insert("Retry-After", "5");
        let err = BackendError::unavailable("overloaded")
            .with_param("model")
            .with_headers(headers);
        assert_eq!(err.param(), Some("model"));
        assert_eq!(err.retry_class(), RetryClass::RetryAfter(5));
    }

    #[test]
    fn with_code_sets_a_stable_machine_readable_code() {
        let err = BackendError::bad_request("bad head").with_code("invalid_triton_binary_head");
        assert_eq!(err.code(), Some("invalid_triton_binary_head"));
        assert_eq!(err.status_code(), Some(400));
        assert_eq!(err.kind(), ErrorKind::BadRequest);

        // The builder composes with the other builders in any order.
        let err = BackendError::bad_request("bad head")
            .with_param("inputs[0]")
            .with_code("invalid_triton_binary_head");
        assert_eq!(err.code(), Some("invalid_triton_binary_head"));
        assert_eq!(err.param(), Some("inputs[0]"));
    }

    #[test]
    fn with_error_type_overrides_the_wire_type() {
        let err = BackendError::model_error(409, "conflict").with_error_type("conflict_error");
        assert_eq!(err.error_type(), "conflict_error");
        assert_eq!(err.kind(), ErrorKind::ModelError);
        assert_eq!(err.to_string(), "conflict_error: conflict");

        // A class default applies when no override is set.
        assert_eq!(
            BackendError::not_found("missing").error_type(),
            "not_found_error"
        );
    }

    #[test]
    fn not_implemented_maps_to_501() {
        let err = BackendError::not_implemented("bidi");
        assert_eq!(err.status_code(), Some(501));
        assert_eq!(err.kind(), ErrorKind::NotImplemented);
        assert_eq!(err.error_type(), "not_implemented");
        assert!(!err.retryable());
        assert_eq!(err.detail(), "bidi is not implemented by this backend");
    }

    #[test]
    fn unavailable_is_retryable_and_has_its_own_wire_type() {
        let err = BackendError::unavailable("worker restarting");
        assert!(err.retryable());
        assert_eq!(err.error_type(), "service_unavailable");
    }

    #[test]
    fn deadline_exceeded_keeps_the_pre_dispatch_shape() {
        let err = BackendError::deadline_exceeded("deadline elapsed");
        assert_eq!(err.status_code(), Some(504));
        assert_eq!(err.kind(), ErrorKind::DeadlineExceeded);
        assert_eq!(err.error_type(), "server_error");
        assert_eq!(err.code(), Some("deadline_exceeded"));
        assert!(!err.retryable(), "a spent deadline must not be retried");
    }

    #[test]
    fn model_error_carries_status_and_builders() {
        let mut headers = Headers::new();
        headers.insert("x-reason", "test");
        let err = BackendError::model_error(422, "input too long")
            .with_code("too_long")
            .with_param("input")
            .with_headers(headers);
        assert_eq!(err.status_code(), Some(422));
        assert_eq!(err.code(), Some("too_long"));
        assert_eq!(err.param(), Some("input"));
        assert_eq!(err.error_type(), "model_error");
        assert_eq!(err.kind(), ErrorKind::ModelError);
        assert_eq!(err.headers().get("x-reason"), Some("test"));
    }

    #[test]
    fn error_origin_maps_kind_to_core_policy() {
        assert_eq!(
            BackendError::deadline_exceeded("deadline elapsed").error_origin(),
            "cancel"
        );
        assert_eq!(BackendError::cancelled().error_origin(), "cancel");
        assert_eq!(BackendError::internal("boom").error_origin(), "internal");
        for err in [
            BackendError::bad_request("bad shape"),
            BackendError::unauthorized("who"),
            BackendError::forbidden("nope"),
            BackendError::not_found("no such model"),
            BackendError::unavailable("worker restarting"),
            BackendError::not_implemented("bidi"),
            BackendError::server_error("author 500"),
            BackendError::model_error(418, "teapot"),
        ] {
            assert_eq!(err.error_origin(), "model", "{err}");
        }
    }

    #[test]
    fn retry_class_follows_the_stored_flag() {
        assert_eq!(
            BackendError::unavailable("worker restarting").retry_class(),
            RetryClass::Retryable
        );
        for err in [
            BackendError::bad_request("bad shape"),
            BackendError::unauthorized("who"),
            BackendError::forbidden("nope"),
            BackendError::not_found("no such model"),
            BackendError::internal("boom"),
            BackendError::deadline_exceeded("deadline elapsed"),
            BackendError::not_implemented("bidi"),
            BackendError::model_error(503, "try later"),
        ] {
            assert_eq!(err.retry_class(), RetryClass::NotRetryable, "{err}");
            assert!(!err.retryable(), "the shim agrees: {err}");
        }
    }

    #[test]
    fn retry_class_reads_a_parseable_retry_after_header() {
        let mut headers = Headers::new();
        headers.insert("Retry-After", "5");
        let err = BackendError::unavailable("overloaded").with_headers(headers);
        assert_eq!(err.retry_class(), RetryClass::RetryAfter(5));
        assert!(err.retryable(), "the shim agrees with retry_class");

        // An unparseable hint keeps the plain retryable class.
        let mut headers = Headers::new();
        headers.insert("retry-after", "soon");
        let err = BackendError::unavailable("overloaded").with_headers(headers);
        assert_eq!(err.retry_class(), RetryClass::Retryable);

        // A hint on a non-retryable error does not make it retryable.
        let mut headers = Headers::new();
        headers.insert("retry-after", "5");
        let err = BackendError::internal("boom").with_headers(headers);
        assert_eq!(err.retry_class(), RetryClass::NotRetryable);
    }
}
