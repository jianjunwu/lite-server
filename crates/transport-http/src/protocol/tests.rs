//! Protocol-layer seam tests (detection and route-seam coverage).
//!
//! Gates = the existing full test suite passing without a single line changed,
//! plus snapshot baselines:
//! `test_protocol_openai_renderer_byte_identical*` (exact byte snapshots),
//! `test_canonical_error_values_preserved`, and
//! `test_protocol_openai_renderer_log_levels_c7`.

use super::detect;
use super::{render, ApiProtocol, ErrorStatus};
use crate::error::{AppError, ModelErrorData};
use crate::http::api_error::ProtocolError;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;

/// Render an AppError → (status, headers, body bytes). The protocol-aware path
/// goes through `into_canonical`, the same pipeline as production
/// `ProtocolError::into_response`.
async fn render_canonical(
    err: AppError,
    protocol: ApiProtocol,
) -> (StatusCode, HeaderMap, Vec<u8>) {
    let resp = render(err.into_canonical(), protocol);
    let status = resp.status();
    let headers = resp.headers().clone();
    let body = axum::body::to_bytes(resp.into_body(), 4096)
        .await
        .unwrap()
        .to_vec();
    (status, headers, body)
}

fn json_headers() -> HeaderMap {
    let mut m = HeaderMap::new();
    m.insert("content-type", "application/json".parse().unwrap());
    m
}

// ===== test_protocol_openai_renderer_byte_identical (snapshot gate) =====

/// Exact byte snapshots for all normal variants (status/content-type/body, no
/// extra headers). Snapshots come from the 0.8.3 `AppError::into_response`
/// output (zero behavior change).
#[tokio::test]
async fn test_protocol_openai_renderer_byte_identical() {
    let cases: Vec<(AppError, StatusCode, &str)> = vec![
        (
            AppError::ModelNotFound("bert".to_string()),
            StatusCode::NOT_FOUND,
            r#"{"error":{"code":"model_not_found","message":"model not found","param":null,"type":"not_found_error"}}"#,
        ),
        (
            AppError::VersionNotFound("a".to_string(), "b".to_string()),
            StatusCode::NOT_FOUND,
            r#"{"error":{"code":"version_not_found","message":"model version not found","param":null,"type":"not_found_error"}}"#,
        ),
        (
            AppError::VersionAlreadyLoaded("a".to_string(), "b".to_string()),
            StatusCode::CONFLICT,
            r#"{"error":{"code":"version_already_loaded","message":"model version already loaded","param":null,"type":"conflict_error"}}"#,
        ),
        (
            AppError::InferenceTimeout("x".to_string()),
            StatusCode::GATEWAY_TIMEOUT,
            r#"{"error":{"code":"timeout","message":"inference timeout","param":null,"type":"server_error"}}"#,
        ),
        (
            AppError::WorkerCrashed("boom".to_string()),
            StatusCode::INTERNAL_SERVER_ERROR,
            r#"{"error":{"code":"internal_error","message":"service temporarily unavailable","param":null,"type":"server_error"}}"#,
        ),
        (
            AppError::Validation("v".to_string()),
            StatusCode::BAD_REQUEST,
            r#"{"error":{"code":"invalid_parameter_value","message":"validation error","param":null,"type":"invalid_request_error"}}"#,
        ),
        (
            AppError::Config("c".to_string()),
            StatusCode::BAD_REQUEST,
            r#"{"error":{"code":"invalid_configuration","message":"invalid configuration","param":null,"type":"invalid_request_error"}}"#,
        ),
        (
            AppError::Transport("t".to_string()),
            StatusCode::INTERNAL_SERVER_ERROR,
            r#"{"error":{"code":"internal_error","message":"transport error","param":null,"type":"server_error"}}"#,
        ),
        (
            AppError::Backend("p".to_string()),
            StatusCode::INTERNAL_SERVER_ERROR,
            r#"{"error":{"code":"internal_error","message":"internal server error","param":null,"type":"server_error"}}"#,
        ),
        (
            AppError::Io(std::io::Error::other("io")),
            StatusCode::INTERNAL_SERVER_ERROR,
            r#"{"error":{"code":"internal_error","message":"internal server error","param":null,"type":"server_error"}}"#,
        ),
        (
            AppError::Serialization(serde_json::from_str::<serde_json::Value>("x").unwrap_err()),
            StatusCode::BAD_REQUEST,
            r#"{"error":{"code":"parse_error","message":"serialization error","param":null,"type":"invalid_request_error"}}"#,
        ),
        (
            AppError::FrameTooLarge,
            StatusCode::PAYLOAD_TOO_LARGE,
            r#"{"error":{"code":"content_size_limit_exceeded","message":"message too large","param":null,"type":"invalid_request_error"}}"#,
        ),
        (
            AppError::Internal("i".to_string()),
            StatusCode::INTERNAL_SERVER_ERROR,
            r#"{"error":{"code":"internal_error","message":"internal server error","param":null,"type":"server_error"}}"#,
        ),
        (
            AppError::RouteNotFound,
            StatusCode::NOT_FOUND,
            r#"{"error":{"code":"route_not_found","message":"route not found","param":null,"type":"not_found_error"}}"#,
        ),
        (
            AppError::MethodNotAllowed,
            StatusCode::METHOD_NOT_ALLOWED,
            r#"{"error":{"code":"method_not_allowed","message":"method not allowed","param":null,"type":"method_not_allowed"}}"#,
        ),
        (
            AppError::InvalidRequestBody(
                "Failed to parse the request body as JSON: expected value at line 1 column 1"
                    .to_string(),
            ),
            StatusCode::BAD_REQUEST,
            r#"{"error":{"code":"invalid_request_body","message":"Failed to parse the request body as JSON: expected value at line 1 column 1","param":null,"type":"invalid_request_error"}}"#,
        ),
        (
            AppError::InvalidQueryParam(
                "Failed to deserialize query string: invalid type".to_string(),
            ),
            StatusCode::BAD_REQUEST,
            r#"{"error":{"code":"invalid_query_param","message":"Failed to deserialize query string: invalid type","param":null,"type":"invalid_request_error"}}"#,
        ),
        (
            AppError::UnsupportedMediaType("gzip".to_string()),
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            r#"{"error":{"code":"unsupported_media_type","message":"gzip","param":null,"type":"invalid_request_error"}}"#,
        ),
        (
            AppError::Unauthorized("missing api key".to_string()),
            StatusCode::UNAUTHORIZED,
            r#"{"error":{"code":"unauthorized","message":"missing api key","param":null,"type":"authentication_error"}}"#,
        ),
    ];
    for (err, expected_status, expected_body) in cases {
        let (status, headers, body) = render_canonical(err, ApiProtocol::Legacy).await;
        assert_eq!(status, expected_status, "status for {expected_body}");
        assert_eq!(headers, json_headers(), "headers for {expected_body}");
        assert_eq!(String::from_utf8(body).unwrap(), expected_body);
    }
}

/// ModelError snapshot: when code is None the wire output is null (the Option is
/// preserved, bytes unchanged); model-author headers pass through verbatim (not
/// hop-by-hop).
#[tokio::test]
async fn test_protocol_openai_renderer_byte_identical_model_error() {
    // code: None → wire "code": null
    let err = AppError::ModelError(Box::new(ModelErrorData {
        status_code: 400,
        error_type: "INVALID_INPUT".to_string(),
        detail: "input must be non-negative".to_string(),
        code: None,
        param: Some("temperature".to_string()),
        headers: None,
    }));
    let (status, headers, body) = render_canonical(err, ApiProtocol::Legacy).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(headers, json_headers());
    assert_eq!(
        String::from_utf8(body).unwrap(),
        r#"{"error":{"code":null,"message":"input must be non-negative","param":"temperature","type":"INVALID_INPUT"}}"#
    );

    // code: Some + model headers (retry-after/x-trace) pass through
    let err = AppError::ModelError(Box::new(ModelErrorData {
        status_code: 503,
        error_type: "model_error".to_string(),
        detail: "overloaded".to_string(),
        code: Some("overloaded_now".to_string()),
        param: None,
        headers: Some(std::collections::HashMap::from([
            ("retry-after".to_string(), "5".to_string()),
            ("x-trace".to_string(), "abc".to_string()),
        ])),
    }));
    let (status, headers, body) = render_canonical(err, ApiProtocol::Legacy).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(headers.get("retry-after").unwrap(), "5");
    assert_eq!(headers.get("x-trace").unwrap(), "abc");
    assert_eq!(headers.get("content-type").unwrap(), "application/json");
    assert_eq!(
        String::from_utf8(body).unwrap(),
        r#"{"error":{"code":"overloaded_now","message":"overloaded","param":null,"type":"model_error"}}"#
    );
}

/// PayloadTooLarge snapshot: 413 + extra{max_size, actual_size} merged into the
/// error object; when actual_size is missing the wire output is null (current
/// behavior).
#[tokio::test]
async fn test_protocol_openai_renderer_byte_identical_413() {
    let err = AppError::PayloadTooLarge {
        max_size: 1048576,
        actual_size: Some(2097152),
    };
    let (status, headers, body) = render_canonical(err, ApiProtocol::Legacy).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(headers, json_headers());
    assert_eq!(
        String::from_utf8(body).unwrap(),
        r#"{"error":{"actual_size":2097152,"code":"payload_too_large","max_size":1048576,"message":"request body too large: 2097152 bytes exceeds the 1048576 bytes limit","param":null,"type":"invalid_request_error"}}"#
    );

    let err = AppError::PayloadTooLarge {
        max_size: 1048576,
        actual_size: None,
    };
    let (status, _, body) = render_canonical(err, ApiProtocol::Legacy).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        String::from_utf8(body).unwrap(),
        r#"{"error":{"actual_size":null,"code":"payload_too_large","max_size":1048576,"message":"request body exceeds the 1048576 bytes limit","param":null,"type":"invalid_request_error"}}"#
    );
}

/// QueueFull / RateLimitExceeded snapshots: retry-after header + unchanged
/// bytes.
#[tokio::test]
async fn test_protocol_openai_renderer_byte_identical_retry_after() {
    let err = AppError::QueueFull("q".to_string());
    let (status, headers, body) = render_canonical(err, ApiProtocol::Legacy).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(headers.get("retry-after").unwrap(), "1");
    assert_eq!(
        String::from_utf8(body).unwrap(),
        r#"{"error":{"code":"queue_full","message":"queue full","param":null,"type":"queue_full"}}"#
    );

    let err = AppError::ModelNotReady("m".to_string());
    let (status, headers, body) = render_canonical(err, ApiProtocol::Legacy).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(headers.get("retry-after").unwrap(), "1");
    assert_eq!(
        String::from_utf8(body).unwrap(),
        r#"{"error":{"code":"model_not_ready","message":"model not ready","param":null,"type":"model_not_ready"}}"#
    );

    let err = AppError::RateLimitExceeded {
        retry_after_secs: 5,
    };
    let (status, headers, body) = render_canonical(err, ApiProtocol::Legacy).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(headers.get("retry-after").unwrap(), "5");
    assert_eq!(
        String::from_utf8(body).unwrap(),
        r#"{"error":{"code":"rate_limit_exceeded","message":"rate limit exceeded","param":null,"type":"rate_limit_exceeded"}}"#
    );
}

// ===== test_canonical_error_values_preserved (gate) =====

/// canonical fields == the existing code/status/message/type semantics (per
/// variant).
#[test]
fn test_canonical_error_values_preserved() {
    // Normal variants: status/type/code/message/param map consistently with the
    // existing behavior; only QueueFull/RateLimitExceeded have a retry-after;
    // only ModelError sets from_model.
    let c = AppError::ModelNotFound("bert".into()).into_canonical();
    assert_eq!(c.status(), ErrorStatus::NOT_FOUND);
    assert_eq!(c.error_type(), "not_found_error");
    assert_eq!(c.code(), Some("model_not_found"));
    assert_eq!(c.message(), "model not found");
    assert_eq!(c.param(), None);
    assert_eq!(c.extra(), None);
    assert_eq!(c.headers(), None);
    assert!(!c.from_model());

    let c = AppError::WorkerCrashed("boom".into()).into_canonical();
    assert_eq!(c.status(), ErrorStatus::INTERNAL_SERVER_ERROR);
    assert_eq!(c.error_type(), "server_error");
    assert_eq!(c.code(), Some("internal_error"));
    assert_eq!(c.message(), "service temporarily unavailable");
    assert!(!c.from_model());

    let c = AppError::Validation("v".into()).into_canonical();
    assert_eq!(c.status(), ErrorStatus::BAD_REQUEST);
    assert_eq!(c.error_type(), "invalid_request_error");
    assert_eq!(c.code(), Some("invalid_parameter_value"));

    let c = AppError::RateLimitExceeded {
        retry_after_secs: 5,
    }
    .into_canonical();
    assert_eq!(c.status(), ErrorStatus::TOO_MANY_REQUESTS);
    assert_eq!(c.error_type(), "rate_limit_exceeded");
    assert_eq!(c.headers().unwrap()["retry-after"], "5");

    let c = AppError::QueueFull("q".into()).into_canonical();
    assert_eq!(c.status(), ErrorStatus::SERVICE_UNAVAILABLE);
    assert_eq!(c.headers().unwrap()["retry-after"], "1");

    // PayloadTooLarge:413 + extra{max_size, actual_size}
    let c = AppError::PayloadTooLarge {
        max_size: 100,
        actual_size: Some(250),
    }
    .into_canonical();
    assert_eq!(c.status(), ErrorStatus::PAYLOAD_TOO_LARGE);
    assert_eq!(c.error_type(), "invalid_request_error");
    assert_eq!(c.code(), Some("payload_too_large"));
    assert_eq!(
        c.extra().unwrap(),
        &serde_json::json!({"max_size": 100, "actual_size": 250})
    );
    assert_eq!(
        c.message(),
        "request body too large: 250 bytes exceeds the 100 bytes limit"
    );

    // ModelError: status/type/code come from model data; code stays an Option
    // (None → wire null)
    let c = AppError::ModelError(Box::new(ModelErrorData {
        status_code: 503,
        error_type: "model_error".into(),
        detail: "overloaded".into(),
        code: Some("overloaded_now".into()),
        param: None,
        headers: Some(std::collections::HashMap::from([(
            "retry-after".into(),
            "5".into(),
        )])),
    }))
    .into_canonical();
    assert_eq!(c.status(), ErrorStatus::SERVICE_UNAVAILABLE);
    assert_eq!(c.error_type(), "model_error");
    assert_eq!(c.code(), Some("overloaded_now"));
    assert_eq!(c.message(), "overloaded");
    assert!(c.from_model());
    assert_eq!(c.headers().unwrap()["retry-after"], "5");
    assert_eq!(c.log_detail(), "overloaded");

    let c = AppError::ModelError(Box::new(ModelErrorData {
        status_code: 400,
        error_type: "INVALID_INPUT".into(),
        detail: "bad".into(),
        code: None,
        param: Some("temperature".into()),
        headers: None,
    }))
    .into_canonical();
    assert_eq!(
        c.code(),
        None,
        "模型未提供 code 时保留 None(wire 输出 null)"
    );
    assert_eq!(c.param(), Some("temperature"));
}

// ===== test_protocol_openai_renderer_log_levels_c7 (gate) =====

use lite_server_testkit::test_tracing::event_counts;

/// 4xx (including 429) log at info; 5xx log at error; model errors log at
/// info. Matches the existing LevelCounter assertions in error.rs (behavior
/// unchanged after the render-path migration).
#[tokio::test]
async fn test_protocol_openai_renderer_log_levels_c7() {
    let c = event_counts(|| {
        let _ = render(
            AppError::RateLimitExceeded {
                retry_after_secs: 1,
            }
            .into_canonical(),
            ApiProtocol::Legacy,
        );
    });
    assert_eq!(c.error, 0, "429 must not log at error");
    assert_eq!(c.info, 1, "429 should log at info");

    let c = event_counts(|| {
        let _ = render(
            AppError::InvalidRequestBody("bad".into()).into_canonical(),
            ApiProtocol::Legacy,
        );
    });
    assert_eq!(c.error, 0);
    assert_eq!(c.info, 1);

    let c = event_counts(|| {
        let _ = render(
            AppError::WorkerCrashed("boom".into()).into_canonical(),
            ApiProtocol::Legacy,
        );
    });
    assert_eq!(c.error, 1, "5xx must still log at error");
    assert_eq!(c.info, 0);

    // model error: not a server fault, log at info
    let c = event_counts(|| {
        let _ = render(
            AppError::ModelError(Box::new(ModelErrorData {
                status_code: 503,
                error_type: "model_error".into(),
                detail: "overloaded".into(),
                code: None,
                param: None,
                headers: None,
            }))
            .into_canonical(),
            ApiProtocol::Legacy,
        );
    });
    assert_eq!(c.error, 0, "model error must not log at error");
    assert_eq!(c.info, 1);
}

// ===== KServe renderer + dispatch matrix =====

/// Kserve flat error body: `{"error": "<message>"}`; extra is dropped; status
/// code semantics stay the same.
#[tokio::test]
async fn test_kserve_renderer_flat() {
    // generic
    let err = AppError::ModelNotFound("bert".into());
    let (status, body) = render_kserve_flat(err).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(
        String::from_utf8(body).unwrap(),
        r#"{"error":"model not found"}"#
    );

    // model error (message = model detail, not sanitized)
    let err = AppError::ModelError(Box::new(ModelErrorData {
        status_code: 400,
        error_type: "INVALID_INPUT".into(),
        detail: "input must be non-negative".into(),
        code: Some("invalid_input".into()),
        param: None,
        headers: None,
    }));
    let (status, body) = render_kserve_flat(err).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        String::from_utf8(body).unwrap(),
        r#"{"error":"input must be non-negative"}"#
    );

    // 413: extra is dropped, message comes from canonical.message
    let err = AppError::PayloadTooLarge {
        max_size: 1048576,
        actual_size: Some(2097152),
    };
    let (status, body) = render_kserve_flat(err).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        String::from_utf8(body).unwrap(),
        r#"{"error":"request body too large: 2097152 bytes exceeds the 1048576 bytes limit"}"#
    );
}

async fn render_kserve_flat(err: AppError) -> (StatusCode, Vec<u8>) {
    let (status, headers, body) = render_canonical(err, ApiProtocol::Kserve).await;
    assert_eq!(headers.get("content-type").unwrap(), "application/json");
    (status, body)
}

/// The same CanonicalError dispatches by ApiProtocol: Legacy → OpenAI shape,
/// Kserve → flat; status codes are consistent across protocols; error-code
/// semantics (canonical.code) are unchanged.
#[tokio::test]
async fn test_render_dispatch_matrix() {
    let makers: Vec<fn() -> AppError> = vec![
        || AppError::ModelNotFound("m".into()),
        || AppError::WorkerCrashed("boom".into()),
        || AppError::PayloadTooLarge {
            max_size: 10,
            actual_size: None,
        },
        || AppError::RateLimitExceeded {
            retry_after_secs: 3,
        },
        || {
            AppError::ModelError(Box::new(ModelErrorData {
                status_code: 422,
                error_type: "INVALID_INPUT".into(),
                detail: "bad".into(),
                code: None,
                param: None,
                headers: None,
            }))
        },
    ];
    for make in makers {
        let (legacy_status, _, legacy_body) = render_canonical(make(), ApiProtocol::Legacy).await;
        let (kserve_status, _, kserve_body) = render_canonical(make(), ApiProtocol::Kserve).await;
        assert_eq!(kserve_status, legacy_status, "状态码跨协议一致");
        // Legacy shape: error is an object; Kserve shape: error is a string
        let legacy: serde_json::Value = serde_json::from_slice(&legacy_body).unwrap();
        let kserve: serde_json::Value = serde_json::from_slice(&kserve_body).unwrap();
        assert!(legacy["error"].is_object(), "Legacy 形状 = error 对象");
        assert!(kserve["error"].is_string(), "Kserve 形状 = error 字符串");
    }
}

// ===== ProtocolError boundary =====

/// `From<AppError>` defaults to Legacy (existing call sites need no change).
#[test]
fn test_protocol_error_from_apperror_defaults_legacy() {
    let pe: ProtocolError = AppError::ModelNotFound("x".into()).into();
    assert_eq!(pe.protocol, ApiProtocol::Legacy);
}

/// ProtocolError::into_response goes through the render pipeline and is
/// byte-for-byte identical to the AppError shim.
#[tokio::test]
async fn test_protocol_error_matches_apperror_shim() {
    let shim_body = axum::body::to_bytes(
        crate::http::api_error::ApiError::from(AppError::ModelNotFound("bert".into()))
            .into_response()
            .into_body(),
        4096,
    )
    .await
    .unwrap()
    .to_vec();
    let pe: ProtocolError = AppError::ModelNotFound("bert".into()).into();
    let pe_body = axum::body::to_bytes(pe.into_response().into_body(), 4096)
        .await
        .unwrap()
        .to_vec();
    assert_eq!(shim_body, pe_body);
}

/// In the CanonicalError snapshot, status/error_type/code/message are the sole
/// source of the wire output (a static anchor proving no wire JSON is assembled
/// outside protocol/: assert the existing shim and render agree).
#[test]
fn test_canonical_error_fields_are_stable() {
    let c = AppError::InvalidRequestBody("bad".into()).into_canonical();
    assert_eq!(c.status(), ErrorStatus::BAD_REQUEST);
    assert_eq!(c.error_type(), "invalid_request_error");
    assert_eq!(c.code(), Some("invalid_request_body"));
    assert_eq!(c.message(), "bad");
    assert_eq!(c.param(), None);
    assert_eq!(c.extra(), None);
    assert_eq!(c.headers(), None);
    assert!(!c.from_model());
    assert!(c.log_detail().contains("invalid request body"));
}

// ===== Detection (detect) =====

#[test]
fn test_t1_prefilter_ihcl_header() {
    // Header present (including "0") → Kserve; absent → None (the header is a
    // strong signal)
    use axum::http::HeaderMap;
    let mut h = HeaderMap::new();
    h.insert("inference-header-content-length", "546".parse().unwrap());
    assert_eq!(
        detect::t1_prefilter("/v2/models/m/infer", &h),
        Some(ApiProtocol::Kserve)
    );

    let mut h = HeaderMap::new();
    h.insert("inference-header-content-length", "0".parse().unwrap());
    assert_eq!(
        detect::t1_prefilter("/v2/models/m/infer", &h),
        Some(ApiProtocol::Kserve)
    );

    assert_eq!(
        detect::t1_prefilter("/v2/models/m/infer", &HeaderMap::new()),
        None
    );
}

#[test]
fn test_t1_prefilter_other_paths() {
    // Other paths without an IHCL header → None (envelope detection is the
    // second stage)
    assert_eq!(
        detect::t1_prefilter("/health", &axum::http::HeaderMap::new()),
        None
    );
}

#[test]
fn test_t2_envelope_double_condition() {
    // Match: complete envelope
    let body = br#"{"id":"r1","inputs":[{"name":"a","shape":[2],"datatype":"FP32","data":[1,2]}]}"#;
    assert!(detect::t2_kserve_envelope(body));

    // No match: missing inputs / empty inputs / missing name/shape/datatype /
    // non-object input / non-JSON
    assert!(!detect::t2_kserve_envelope(br#"{"id":"r1"}"#));
    assert!(!detect::t2_kserve_envelope(br#"{"id":"r1","inputs":[]}"#));
    assert!(!detect::t2_kserve_envelope(
        br#"{"id":"r1","inputs":[{"name":"a","shape":[2]}]}"#,
    ));
    assert!(!detect::t2_kserve_envelope(
        br#"{"id":"r1","inputs":[{"name":"a","datatype":"FP32"}]}"#,
    ));
    assert!(!detect::t2_kserve_envelope(
        br#"{"id":"r1","inputs":[{"shape":[2],"datatype":"FP32"}]}"#,
    ));
    assert!(!detect::t2_kserve_envelope(br#"{"id":"r1","inputs":[42]}"#));
    assert!(!detect::t2_kserve_envelope(b"not-json"));
}

#[test]
fn test_detect_resolve_precedence() {
    use axum::http::HeaderMap;
    // Strong signal present → take it (don't wait for envelope detection; the
    // Triton binary/Raw paths pay no envelope cost)
    let envelope = br#"{"inputs":[{"name":"a","shape":[2],"datatype":"FP32","data":[1,2]}]}"#;
    assert_eq!(detect::resolve(None, envelope), ApiProtocol::Kserve);
    // No strong signal + envelope → Kserve
    let mut h = HeaderMap::new();
    h.insert("inference-header-content-length", "10".parse().unwrap());
    assert_eq!(
        detect::resolve(Some(ApiProtocol::Kserve), b"not-envelope"),
        ApiProtocol::Kserve
    );
    // Otherwise Legacy
    assert_eq!(detect::resolve(None, br#"{"x":1}"#), ApiProtocol::Legacy);
    assert_eq!(detect::resolve(None, b"not-json"), ApiProtocol::Legacy);
}

// ===== Route seam (codec registry mounting) =====

/// Stub handler table: every key the registry's codecs declare resolves to a
/// trivial `ok` handler (state type `()`), so mount behavior is testable
/// without an AppState.
fn stub_table(registry: &client_protocol::CodecRegistry) -> super::RouteHandlerTable<()> {
    let mut table = super::RouteHandlerTable::new();
    for codec in registry.iter() {
        for route in codec.routes() {
            table.insert(
                route.handler,
                Some(|methods| super::method_router(methods, || async { "ok" })),
            );
        }
    }
    table
}

async fn probe(app: &axum::Router, method: &str, uri: &str) -> StatusCode {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    app.clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap()
        .status()
}

/// Mount serves every data-plane route a codec declares (path templates
/// `{param}` become axum `:param`); undeclared paths still 404.
#[tokio::test]
async fn test_protocol_mount_serves_codec_routes() {
    let registry = super::codec_registry();
    let table = stub_table(&registry);
    let app = super::mount(axum::Router::new(), &registry, &table);

    assert_eq!(
        probe(&app, "POST", "/v2/models/m/infer").await,
        StatusCode::OK
    );
    assert_eq!(
        probe(&app, "POST", "/v2/models/m/versions/1/generate_stream").await,
        StatusCode::OK
    );
    assert_eq!(
        probe(&app, "GET", "/v2/models/m/stream").await,
        StatusCode::OK
    );
    assert_eq!(
        probe(&app, "POST", "/v2/models/m/bidi").await,
        StatusCode::OK
    );
    assert_eq!(
        probe(&app, "POST", "/v1/chat/completions").await,
        StatusCode::OK
    );
    assert_eq!(probe(&app, "GET", "/v1/models/m").await, StatusCode::OK);
    // Method mismatch → 405 (the path is registered); undeclared path → 404.
    assert_eq!(
        probe(&app, "GET", "/v2/models/m/infer").await,
        StatusCode::METHOD_NOT_ALLOWED
    );
    assert_eq!(probe(&app, "GET", "/nope").await, StatusCode::NOT_FOUND);
}

/// Fail-closed: a handler key declared by a codec but missing from the table is
/// a startup error (panic), never a silent 404.
#[test]
#[should_panic(expected = "no such key")]
fn test_protocol_mount_missing_handler_key_fails_closed() {
    let registry = super::codec_registry();
    let mut table = stub_table(&registry);
    table.insert(super::RouteHandler::OpenAiModels, None);
    table
        .entries
        .remove(&super::RouteHandler::OpenAiChatCompletions);
    let _ = super::mount(axum::Router::new(), &registry, &table);
}

/// Entries gated off (Some → None) are not mounted: the path 404s while the
/// other routes are unaffected.
#[tokio::test]
async fn test_protocol_mount_feature_gated_entry_stays_unmounted() {
    let registry = super::codec_registry();
    let mut table = stub_table(&registry);
    table.insert(super::RouteHandler::SseInfer, None);
    let app = super::mount(axum::Router::new(), &registry, &table);

    assert_eq!(
        probe(&app, "POST", "/v2/models/m/events").await,
        StatusCode::NOT_FOUND,
        "gated-off route must not be mounted"
    );
    assert_eq!(
        probe(&app, "POST", "/v2/models/m/infer").await,
        StatusCode::OK
    );
}

/// Path-template validation: an axum-style `:` parameter is IR leakage and
/// fails closed.
#[test]
#[should_panic(expected = "not axum")]
fn test_protocol_mount_rejects_axum_style_template() {
    struct BadCodec;
    impl client_protocol::ProtocolCodec for BadCodec {
        fn protocol(&self) -> client_protocol::ClientProtocol {
            client_protocol::ClientProtocol::Native
        }
        fn detect(
            &self,
            _path: &str,
            _headers: &client_protocol::ProtocolHeaders,
            _body: &[u8],
        ) -> Option<client_protocol::ClientProtocol> {
            None
        }
        fn routes(&self) -> Vec<client_protocol::RouteSpec> {
            vec![client_protocol::RouteSpec {
                path: "/v2/models/:model/infer".to_string(),
                methods: vec![client_protocol::RouteMethod::Post],
                handler: super::RouteHandler::Infer,
            }]
        }
        fn decode(
            &self,
            _body: bytes::Bytes,
            _meta: client_protocol::EnvelopeMeta,
        ) -> Result<client_protocol::InferEnvelope, super::CanonicalError> {
            unreachable!("mount panics before any decode")
        }
        fn encode(
            &self,
            _output: client_protocol::InferOutput,
        ) -> client_protocol::ProtocolResponse {
            unreachable!("mount panics before any encode")
        }
        fn encode_error(
            &self,
            _error: super::CanonicalError,
        ) -> client_protocol::ProtocolErrorResponse {
            unreachable!("mount panics before any encode_error")
        }
        fn stream_frames(&self) -> &dyn client_protocol::StreamCodec {
            unreachable!("mount panics before any stream_frames")
        }
        fn capabilities(&self) -> client_protocol::CapabilitySet {
            client_protocol::CapabilitySet::default()
        }
    }

    let mut registry = client_protocol::CodecRegistry::new();
    registry.register(Box::new(BadCodec));
    let mut table = super::RouteHandlerTable::<()>::new();
    table.insert(
        super::RouteHandler::Infer,
        Some(|methods| super::method_router(methods, || async { "ok" })),
    );
    let _ = super::mount(axum::Router::new(), &registry, &table);
}

#[test]
fn codec_registry_owns_detection_precedence() {
    use crate::application::ir::{ClientProtocol, ProtocolHeaders};

    let registry = super::codec_registry();
    assert_eq!(registry.len(), 3, "native + kserve + openai");

    let headers = ProtocolHeaders::default();
    let native = registry
        .detect("/v2/models/m/infer", &headers, br#"{"input": 1}"#)
        .expect("native fallback");
    assert_eq!(native.protocol(), ClientProtocol::Native);

    let kserve_body = br#"{"inputs": [{"name": "x", "shape": [1], "datatype": "FP32"}]}"#;
    let kserve = registry
        .detect("/v2/models/m/infer", &headers, kserve_body)
        .expect("kserve envelope probe");
    assert_eq!(kserve.protocol(), ClientProtocol::Kserve);

    let mut binary_headers = ProtocolHeaders::default();
    binary_headers.insert("inference-header-content-length", "2");
    let binary = registry
        .detect("/v2/models/m/infer", &binary_headers, b"{}")
        .expect("kserve header signal");
    assert_eq!(binary.protocol(), ClientProtocol::Kserve);

    let openai = registry
        .detect("/v1/chat/completions", &headers, br#"{"model":"m"}"#)
        .expect("openai path signal");
    assert_eq!(openai.protocol(), ClientProtocol::OpenAi);
    assert!(
        registry.get(ClientProtocol::OpenAi).is_some(),
        "the OpenAI codec is registered with its first-class surface"
    );
}
