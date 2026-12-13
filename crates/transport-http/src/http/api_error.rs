//! HTTP rendering for the engine's [`AppError`].
//!
//! `AppError` lives in the engine and must not depend on axum, so the
//! `IntoResponse` implementations and the axum-specific body-rejection mapping
//! live here. [`ApiError`] preserves the historical native (Legacy) envelope;
//! [`ProtocolError`] carries the semantic protocol for protocol-aware paths.

use crate::error::AppError;
use crate::protocol::{render, ApiProtocol};
use axum::response::{IntoResponse, Response};

/// Legacy-compatible wrapper around [`AppError`]: renders in the native
/// (OpenAI-shaped) error envelope, matching the pre-split
/// `impl IntoResponse for AppError`.
#[derive(Debug)]
pub struct ApiError(pub AppError);

impl From<AppError> for ApiError {
    fn from(error: AppError) -> Self {
        Self(error)
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::ops::Deref for ApiError {
    type Target = AppError;

    fn deref(&self) -> &AppError {
        &self.0
    }
}

/// Map an [`AppError`] to the closed rejection-reason label set
/// (`auth`/`rate_limit`/`not_ready`/`queue_full`/`max_inflight`/
/// `concurrency_limit`/`timeout`/`validation`/`other`). Mapping happens before
/// `into_canonical` because the canonical error no longer carries the variant.
pub(crate) fn rejection_reason(error: &AppError) -> &'static str {
    match error {
        AppError::Unauthorized(_) => "auth",
        AppError::RateLimitExceeded { .. } => "rate_limit",
        // A loading/crashed/upstream-unavailable model is transiently unable
        // to serve; clients should retry rather than treat it as a bug.
        AppError::ModelNotReady(_) | AppError::WorkerRecycling(_) | AppError::Unavailable(_) => {
            "not_ready"
        }
        AppError::QueueFull(_) => "queue_full",
        AppError::InferenceTimeout(_) | AppError::IdleTimeout(_) => "timeout",
        AppError::StreamingCapacityExceeded(_) => "concurrency_limit",
        // Malformed request shape (body/query/framing/range/media type) shares
        // the validation bucket.
        AppError::Validation(_)
        | AppError::InvalidRequestBody(_)
        | AppError::InvalidQueryParam(_)
        | AppError::PayloadTooLarge { .. }
        | AppError::FrameTooLarge
        | AppError::RangeNotSatisfiable { .. }
        | AppError::UnsupportedMediaType(_) => "validation",
        _ => "other",
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        crate::metrics::prometheus::record_request_rejection("http", rejection_reason(&self.0));
        render(self.0.into_canonical(), ApiProtocol::Legacy)
    }
}

/// Protocol-aware error boundary: the error carries its semantic protocol and
/// `crates/transport-http/src/protocol/` dispatches rendering.
#[derive(Debug)]
pub struct ProtocolError {
    pub error: AppError,
    pub protocol: ApiProtocol,
}

impl From<AppError> for ProtocolError {
    fn from(error: AppError) -> Self {
        ProtocolError {
            error,
            protocol: ApiProtocol::Legacy,
        }
    }
}

impl IntoResponse for ProtocolError {
    fn into_response(self) -> Response {
        crate::metrics::prometheus::record_request_rejection("http", rejection_reason(&self.error));
        render(self.error.into_canonical(), self.protocol)
    }
}

/// Map a `Bytes` body-extraction rejection to [`AppError`].
/// Length-limit (body too large) → `PayloadTooLarge`; everything else →
/// `InvalidRequestBody`. `actual_size` is the client-advertised Content-Length
/// when present (lets clients self-correct); chunked/unknown-length
/// bodies carry None.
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
    use crate::error::ModelErrorData;
    use axum::http::StatusCode;

    #[tokio::test]
    async fn test_queue_full_has_retry_after_header() {
        use axum::response::IntoResponse;
        let err = AppError::QueueFull("queue full".to_string());
        let response = ApiError::from(err).into_response();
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
        let response = ApiError::from(err).into_response();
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
        let response = ApiError::from(err).into_response();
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
        let response = ApiError::from(err).into_response();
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
        let response = ApiError::from(err).into_response();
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
        let response = ApiError::from(err).into_response();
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
        let response = ApiError::from(err).into_response();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_worker_crashed_still_sanitized() {
        use axum::response::IntoResponse;
        let err = AppError::WorkerCrashed("internal traceback details".to_string());
        let response = ApiError::from(err).into_response();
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
        let response = ApiError::from(err).into_response();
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
            AppError::version_not_found("a", "b").error_code(),
            "version_not_found"
        );
        assert_eq!(
            AppError::version_already_loaded("a", "b").error_code(),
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
        assert_eq!(AppError::Backend("x".into()).error_code(), "internal_error");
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
        let response = ApiError::from(err).into_response();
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
        let response = ApiError::from(err).into_response();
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
        let response = ApiError::from(err).into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers().get("retry-after").unwrap(), "5");
        assert_eq!(response.headers().get("x-trace").unwrap(), "abc");
    }

    // ===== Framework-level errors (route/method/body) =====

    #[tokio::test]
    async fn test_route_not_found_response() {
        use axum::response::IntoResponse;
        let response = ApiError::from(AppError::RouteNotFound).into_response();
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
        let response = ApiError::from(AppError::MethodNotAllowed).into_response();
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
        let err = AppError::version_already_loaded("m1", "1");
        let response = ApiError::from(err).into_response();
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
        let response = ApiError::from(err).into_response();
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
        let response = ApiError::from(err).into_response();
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

    // ===== Client errors (incl. 429) log at info, server errors at error =====

    use testkit::test_tracing::event_counts;

    #[tokio::test]
    async fn test_client_errors_log_at_info_not_error() {
        use axum::response::IntoResponse;
        // 429 (rate limit) must not spam at ERROR under load — log at INFO.
        let c = event_counts(|| {
            let _ = ApiError::from(AppError::RateLimitExceeded {
                retry_after_secs: 1,
            })
            .into_response();
        });
        assert_eq!(c.error, 0, "429 must not log at error");
        assert_eq!(c.info, 1, "429 should log at info");

        // 4xx validation likewise.
        let c = event_counts(|| {
            let _ = ApiError::from(AppError::InvalidRequestBody("bad".into())).into_response();
        });
        assert_eq!(c.error, 0);
        assert_eq!(c.info, 1);
    }

    #[test]
    fn rejection_reason_maps_the_closed_label_set() {
        use super::rejection_reason;
        let cases = [
            (AppError::Unauthorized("x".into()), "auth"),
            (
                AppError::RateLimitExceeded {
                    retry_after_secs: 1,
                },
                "rate_limit",
            ),
            (AppError::ModelNotReady("x".into()), "not_ready"),
            (AppError::QueueFull("x".into()), "queue_full"),
            (AppError::InferenceTimeout("x".into()), "timeout"),
            (AppError::IdleTimeout("x".into()), "timeout"),
            (
                AppError::StreamingCapacityExceeded("x".into()),
                "concurrency_limit",
            ),
            (AppError::InvalidRequestBody("x".into()), "validation"),
            (AppError::WorkerCrashed("x".into()), "other"),
        ];
        for (error, want) in cases {
            assert_eq!(
                rejection_reason(&error),
                want,
                "unexpected reason for {error:?}"
            );
        }
    }

    /// Rendered errors count against the centralized rejection counter using
    /// the mapped reason (the canonical error no longer carries the variant).
    #[tokio::test]
    async fn into_response_records_rejection_counter() {
        use axum::response::IntoResponse;
        let counter = || {
            crate::metrics::prometheus::REQUESTS_REJECTED_TOTAL
                .with_label_values(&["http", "validation"])
        };
        let before = counter().get();
        let _ = ApiError::from(AppError::InvalidRequestBody("bad".into())).into_response();
        assert!(
            counter().get() >= before + 1.0,
            "a rendered validation error must be counted as a rejection"
        );
    }

    #[tokio::test]
    async fn test_server_errors_still_log_at_error() {
        use axum::response::IntoResponse;
        let c = event_counts(|| {
            let _ = ApiError::from(AppError::WorkerCrashed("boom".into())).into_response();
        });
        assert_eq!(c.error, 1, "5xx must still log at error");
        assert_eq!(c.info, 0);
    }
}
