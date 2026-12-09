//! ApiBody extractor tests, moved out of mod.rs to keep it under the size
//! ratchet. Compiled as `mod api_body_tests` (same pattern as
//! `triton_binary_tests.rs`).
use super::*;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::Value;
use std::sync::Arc;
use tower::ServiceExt;

struct TestState {
    max_body: usize,
}

impl HasBodyLimit for TestState {
    fn max_body_bytes(&self) -> usize {
        self.max_body
    }
}

impl HasBodyLimit for Arc<TestState> {
    fn max_body_bytes(&self) -> usize {
        self.max_body
    }
}

async fn read_error_body(response: axum::response::Response) -> Value {
    let body_bytes = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    serde_json::from_slice(&body_bytes).unwrap()
}

// ------------------------------------------------------------------
// is_json_content_type unit tests
// ------------------------------------------------------------------

#[test]
fn test_is_json_application_json() {
    let v = axum::http::HeaderValue::from_static("application/json");
    assert!(is_json_content_type(&v));
}

#[test]
fn test_is_json_with_charset() {
    let v = axum::http::HeaderValue::from_static("application/json; charset=utf-8");
    assert!(is_json_content_type(&v));
}

#[test]
fn test_is_json_suffix() {
    let v = axum::http::HeaderValue::from_static("application/problem+json");
    assert!(is_json_content_type(&v));
    let v = axum::http::HeaderValue::from_static("application/vnd.api+json");
    assert!(is_json_content_type(&v));
}

#[test]
fn test_is_json_case_insensitive() {
    let v = axum::http::HeaderValue::from_static("Application/JSON");
    assert!(is_json_content_type(&v));
    let v = axum::http::HeaderValue::from_static("APPLICATION/JSON");
    assert!(is_json_content_type(&v));
}

#[test]
fn test_is_json_text_json_rejected() {
    let v = axum::http::HeaderValue::from_static("text/json");
    assert!(!is_json_content_type(&v));
}

#[test]
fn test_is_json_application_jsonx_rejected() {
    let v = axum::http::HeaderValue::from_static("application/jsonx");
    assert!(!is_json_content_type(&v));
}

#[test]
fn test_is_json_garbage_rejected() {
    let v = axum::http::HeaderValue::from_static("not-even-a-mime");
    assert!(!is_json_content_type(&v));
}

#[test]
fn test_is_json_non_ascii_rejected() {
    // Non-UTF8 bytes in header value → can't parse → raw
    let bytes: [u8; 4] = [0xFF, 0xFE, 0xFD, 0xFC];
    let v = axum::http::HeaderValue::from_bytes(&bytes).unwrap();
    assert!(!is_json_content_type(&v));
}

// ------------------------------------------------------------------
// ApiBody extractor integration tests (via router)
// ------------------------------------------------------------------

fn test_app(max_body: usize) -> axum::Router {
    let state = Arc::new(TestState { max_body });
    axum::Router::new()
        .route(
            "/echo-kind",
            axum::routing::post(|ApiBody(body): ApiBody| async move { body.kind().to_string() }),
        )
        .route(
            "/echo-bytes",
            axum::routing::post(|ApiBody(body): ApiBody| async move {
                axum::body::Body::from(body.bytes())
            }),
        )
        .layer(axum::extract::DefaultBodyLimit::max(max_body))
        .with_state(state)
}

#[tokio::test]
async fn test_api_body_json_content_type() {
    let app = test_app(64 * 1024 * 1024);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"input": 1}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(body, "json");
}

#[tokio::test]
async fn test_api_body_missing_content_type_defaults_to_json() {
    let app = test_app(64 * 1024 * 1024);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .body(Body::from(r#"{"input": 1}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(body, "json");
}

#[tokio::test]
async fn test_api_body_octet_stream_is_raw() {
    let app = test_app(64 * 1024 * 1024);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/octet-stream")
                .body(Body::from(b"\x00\x01\x02\x03".as_slice()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(body, "raw");
}

#[tokio::test]
async fn test_api_body_invalid_json_returns_400() {
    let app = test_app(64 * 1024 * 1024);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/json")
                .body(Body::from("{not json"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = read_error_body(response).await;
    assert_eq!(body["error"]["code"], "invalid_request_body");
    assert!(body["error"]["message"]
        .as_str()
        .unwrap()
        .contains("invalid JSON"));
}

#[tokio::test]
async fn test_api_body_truncated_json_returns_400() {
    let app = test_app(64 * 1024 * 1024);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"a": 1"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = read_error_body(response).await;
    assert_eq!(body["error"]["code"], "invalid_request_body");
}

#[tokio::test]
async fn test_api_body_content_encoding_returns_415() {
    let app = test_app(64 * 1024 * 1024);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/json")
                .header("content-encoding", "gzip")
                .body(Body::from(r#"{"input": 1}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let body = read_error_body(response).await;
    assert_eq!(body["error"]["code"], "unsupported_media_type");
    assert!(body["error"]["message"]
        .as_str()
        .unwrap()
        .contains("Content-Encoding"));
}

#[tokio::test]
async fn test_api_body_bytes_preserved_byte_identical() {
    // JSON body bytes must survive byte-identical (no Value normalization).
    let input = r#"{"z":1,"a":2,"b": 3}"#;
    let app = test_app(64 * 1024 * 1024);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/echo-bytes")
                .method("POST")
                .header("content-type", "application/json")
                .body(Body::from(input))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(body.as_ref(), input.as_bytes());
}

#[tokio::test]
async fn test_api_body_413_body_too_large() {
    let app = test_app(8); // 8-byte limit
    let response = app
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/json")
                .body(Body::from("this body is way longer than 8 bytes"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let body = read_error_body(response).await;
    assert_eq!(body["error"]["code"], "payload_too_large");
    assert_eq!(body["error"]["max_size"], 8);
}

// ------------------------------------------------------------------
// test_body_limit_boundary: == limit OK, limit+1 → 413
// ------------------------------------------------------------------

#[tokio::test]
async fn test_body_limit_boundary_exact_ok() {
    let limit = 16;
    let app = test_app(limit);
    let body = vec![b'x'; limit];
    let response = app
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/octet-stream")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "body exactly at limit ({limit} bytes) must be accepted"
    );
}

#[tokio::test]
async fn test_body_limit_boundary_over_rejected() {
    let limit = 16;
    let app = test_app(limit);
    let body = vec![b'x'; limit + 1];
    let response = app
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/octet-stream")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        StatusCode::PAYLOAD_TOO_LARGE,
        "body at limit+1 ({}) bytes must be rejected 413",
        limit + 1
    );
}

// ------------------------------------------------------------------
// test_api_body_scalar_json: scalar JSON values pass validation
// ------------------------------------------------------------------

#[tokio::test]
async fn test_api_body_scalar_json_number() {
    let app = test_app(64 * 1024 * 1024);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/json")
                .body(Body::from("42"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(
        body, "json",
        "scalar number 42 must be valid JSON → Json variant"
    );
}

#[tokio::test]
async fn test_api_body_scalar_json_string() {
    let app = test_app(64 * 1024 * 1024);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/json")
                .body(Body::from(r#""hello""#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(
        body, "json",
        "scalar string must be valid JSON → Json variant"
    );
}

#[tokio::test]
async fn test_api_body_scalar_json_null() {
    let app = test_app(64 * 1024 * 1024);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/json")
                .body(Body::from("null"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(
        body, "json",
        "scalar null must be valid JSON → Json variant"
    );
}

// ------------------------------------------------------------------
// test_api_body_custom_tensor_type: non-JSON custom types → Raw
// ------------------------------------------------------------------

#[tokio::test]
async fn test_api_body_custom_tensor_type_is_raw() {
    let app = test_app(64 * 1024 * 1024);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/x-tensor")
                .body(Body::from(b"\x00\x01\x02\x03".as_slice()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(
        body, "raw",
        "application/x-tensor must dispatch to Raw variant"
    );
}

// ------------------------------------------------------------------
// test_api_body_json_byte_identical_non_canonical:
// non-canonical JSON (extra whitespace, Unicode escapes, key order)
// must survive byte-identical — no Value normalisation, no re-serialize.
// ------------------------------------------------------------------

#[tokio::test]
async fn test_api_body_json_byte_identical_whitespace() {
    let app = test_app(64 * 1024 * 1024);
    let input = "  {  \"z\" : 1 , \"a\" : 2 }  "; // extra whitespace everywhere
    let response = app
        .oneshot(
            Request::builder()
                .uri("/echo-bytes")
                .method("POST")
                .header("content-type", "application/json")
                .body(Body::from(input))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(
        body.as_ref(),
        input.as_bytes(),
        "non-canonical JSON with extra whitespace must be byte-identical"
    );
}

#[tokio::test]
async fn test_api_body_json_byte_identical_unicode() {
    let app = test_app(64 * 1024 * 1024);
    let input = r#"{"key":"Hello","emoji":"😀"}"#;
    let response = app
        .oneshot(
            Request::builder()
                .uri("/echo-bytes")
                .method("POST")
                .header("content-type", "application/json")
                .body(Body::from(input))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(
        body.as_ref(),
        input.as_bytes(),
        "JSON with Unicode escapes and emoji must be byte-identical"
    );
}

// ------------------------------------------------------------------
// test_payload_ptr_identity: Bytes clone shares same buffer
// ------------------------------------------------------------------

// ------------------------------------------------------------------
// Tests for the behavior described below
// ------------------------------------------------------------------

/// When the client sent a Content-Length, the 413 error body must carry
/// `actual_size` so clients can self-correct. The original implementation
/// hardcoded `actual_size: None` in map_body_rejection.
#[tokio::test]
async fn test_audit_413_reports_actual_size_when_content_length_known() {
    let app = test_app(8);
    let payload = "this body is way longer than 8 bytes"; // 36 bytes
    let response = app
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/octet-stream")
                .header("content-length", payload.len().to_string())
                .body(Body::from(payload))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let body = read_error_body(response).await;
    assert_eq!(body["error"]["max_size"], 8);
    assert_eq!(
        body["error"]["actual_size"],
        serde_json::json!(payload.len()),
        "actual_size must be reported when Content-Length is known"
    );
}

/// Parity: pin Rust's authoritative verdicts for the full probed
/// Content-Type matrix. The Python `_is_json_content_type` must answer
/// identically — locked by
/// `TestAuditContentTypeParityMalformedParams` / the parity suite.
#[test]
fn test_audit_mime_malformed_params_rust_verdict() {
    // Malformed parameter lists / whitespace in tokens → raw dispatch.
    for v in [
        "application/json;;",
        "application/json; charset",
        "application/json ;charset=utf-8",
        "application/json;foo=\"bar",
        " application/json",
        "application/json ",
        "application/json; charset = utf-8",
        "application/json; charset= utf-8",
        "application/json; charset=utf-8 ",
        "application/json;\tcharset=utf-8",
    ] {
        let hv = axum::http::HeaderValue::from_str(v).unwrap();
        assert!(
            !is_json_content_type(&hv),
            "Rust (authoritative) must dispatch {v:?} to raw"
        );
    }
    // Strict-but-legal forms stay JSON (regression lock for the Python
    // mirror — these must NOT be tightened away).
    for v in [
        "application/json;",
        "application/json;charset=utf-8",
        "application/json; charset=utf-8",
        "application/json;  charset=utf-8",
        "application/json; charset=\"utf-8\"",
        "application/json; charset=utf-8;",
        "application/json; charset=utf-8; ",
        "application/json; charset=UTF-8",
    ] {
        let hv = axum::http::HeaderValue::from_str(v).unwrap();
        assert!(
            is_json_content_type(&hv),
            "Rust must keep dispatching {v:?} to JSON"
        );
    }
}

#[test]
fn test_request_body_bytes_shares_underlying_buffer() {
    // A Bytes clone must share the same underlying memory buffer
    // (refcount increment, O(1), zero extra copy). This is the
    // foundational guarantee for the zero-copy chain.
    let data = vec![0u8; 4096]; // large enough for heap allocation
    let original = Bytes::from(data);
    let cloned = original.clone();

    assert_eq!(original.len(), cloned.len(), "clone must preserve length");
    assert_eq!(
        original.as_ptr(),
        cloned.as_ptr(),
        "clone must share the same underlying buffer pointer"
    );
}
