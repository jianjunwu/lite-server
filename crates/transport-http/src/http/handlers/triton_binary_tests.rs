//! Tests for the Triton Binary Tensor Data Extension extractor.
//!
//! Gates: a port of the kserve wire fixture (the 546B JSON head + 14B binary
//! tail from `test_infer_type.py:262`, as Rust test constants) plus all wire
//! robustness rules.

use super::*;
use axum::body::Body;
use axum::http::{Request, StatusCode};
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

/// Port of the kserve-master `test_infer_type.py:262` wire fixture:
/// 546B JSON head (input1 uses JSON data, input2/input3 are binary) +
/// `\x04\x00\x00\x00test` (BYTES 4B length prefix + "test") + 6B FP16 LE.
/// Σ binary_data_size = 8 + 6 = 14 == tail length.
const KSERVE_WIRE_HEAD: &str = r#"{"id":"4be4e82f-5500-420a-a5c5-ac86841e271b","model_name":"test_model","inputs":[{"name":"input1","shape":[3],"datatype":"INT32","parameters":{"test-str":"dummy"},"data":[1,2,3]},{"name":"input2","shape":[1],"datatype":"BYTES","parameters":{"test-int":2,"binary_data_size":8}},{"name":"input3","shape":[3],"datatype":"FP16","parameters":{"binary_data_size":6}}],"outputs":[{"name":"output-0","parameters":{"test-str":"dummy","test-bool":true,"test-int":100}},{"name":"output-1","parameters":{"test-str":"dummy","test-bool":true,"test-int":100}}]}"#;
const KSERVE_WIRE_TAIL: &[u8] = b"\x04\x00\x00\x00test\xcd<f@fB";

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
        .route(
            "/echo-head-len",
            axum::routing::post(|ApiBody(body): ApiBody| async move {
                body.json_head_len()
                    .map_or_else(|| "none".to_string(), |n| n.to_string())
            }),
        )
        .route(
            "/echo-tail-len",
            axum::routing::post(|ApiBody(body): ApiBody| async move {
                match body {
                    RequestBody::TritonBinary {
                        body,
                        json_head_len,
                    } => (body.len() - json_head_len).to_string(),
                    _ => "not-triton".to_string(),
                }
            }),
        )
        .layer(axum::extract::DefaultBodyLimit::max(max_body))
        .with_state(state)
}

/// POST and return the response. body = the complete wire (JSON head + binary
/// tail).
async fn post(
    app: &axum::Router,
    body: Vec<u8>,
    header_len: Option<usize>,
) -> axum::response::Response {
    let mut builder = Request::builder()
        .uri("/echo-kind")
        .method("POST")
        .header("content-type", "application/octet-stream");
    if let Some(n) = header_len {
        builder = builder.header("inference-header-content-length", n.to_string());
    }
    app.clone()
        .oneshot(builder.body(Body::from(body)).unwrap())
        .await
        .unwrap()
}

async fn read_body(response: axum::response::Response) -> Vec<u8> {
    axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap()
        .to_vec()
}

/// Hit all four echo routes and assert kind/head-len/tail-len/bytes echo back
/// (head/tail byte-for-byte identical).
async fn assert_triton_split(app: &axum::Router, body: Vec<u8>, head_len: usize) {
    let head = body[..head_len].to_vec();
    let tail = body[head_len..].to_vec();
    // kind
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/octet-stream")
                .header("inference-header-content-length", head_len.to_string())
                .body(Body::from(body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(read_body(resp).await, b"triton_binary");

    // head-len
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/echo-head-len")
                .method("POST")
                .header("content-type", "application/octet-stream")
                .header("inference-header-content-length", head_len.to_string())
                .body(Body::from(body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(read_body(resp).await, head_len.to_string().as_bytes());

    // tail-len
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/echo-tail-len")
                .method("POST")
                .header("content-type", "application/octet-stream")
                .header("inference-header-content-length", head_len.to_string())
                .body(Body::from(body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(read_body(resp).await, tail.len().to_string().as_bytes());

    // The full bytes are echoed back (byte-for-byte identical)
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/echo-bytes")
                .method("POST")
                .header("content-type", "application/octet-stream")
                .header("inference-header-content-length", head_len.to_string())
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let echoed = read_body(resp).await;
    assert_eq!(&echoed[..head_len], &head, "JSON 头逐字节不变");
    assert_eq!(&echoed[head_len..], &tail, "二进制尾逐字节不变");
}

// ===== Gate: kserve wire fixture port (covers mixed inputs together) =====

/// The fixture itself: 546B JSON head (input1 JSON data + input2/3 binary) +
/// 14B tail → TritonBinary, Σ 8+6=14 validates, split is correct.
#[tokio::test]
async fn test_triton_binary_kserve_wire_fixture() {
    let head = KSERVE_WIRE_HEAD;
    assert_eq!(
        head.len(),
        546,
        "fixture JSON head must be 546 bytes (test_infer_type.py:262)"
    );
    assert_eq!(KSERVE_WIRE_TAIL.len(), 14);
    let mut body = head.as_bytes().to_vec();
    body.extend_from_slice(KSERVE_WIRE_TAIL);

    let app = test_app(64 * 1024 * 1024);
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/octet-stream")
                .header("inference-header-content-length", "546")
                .body(Body::from(body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(read_body(resp).await, b"triton_binary");

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/echo-head-len")
                .method("POST")
                .header("content-type", "application/octet-stream")
                .header("inference-header-content-length", "546")
                .body(Body::from(body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(read_body(resp).await, b"546");

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/echo-bytes")
                .method("POST")
                .header("content-type", "application/octet-stream")
                .header("inference-header-content-length", "546")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    let echoed = read_body(resp).await;
    assert_eq!(&echoed[..546], head.as_bytes(), "JSON 头逐字节不变");
    assert_eq!(&echoed[546..], KSERVE_WIRE_TAIL, "二进制尾逐字节不变");
}

// ===== Wire robustness =====

#[tokio::test]
async fn test_triton_binary_single_input() {
    let head = r#"{"inputs":[{"name":"x","shape":[2],"datatype":"FP32","parameters":{"binary_data_size":8}}]}"#;
    let tail = [0u8, 1, 2, 3, 4, 5, 6, 7];
    let mut body = head.as_bytes().to_vec();
    body.extend_from_slice(&tail);
    let app = test_app(64 * 1024 * 1024);
    assert_triton_split(&app, body, head.len()).await;
}

#[tokio::test]
async fn test_triton_binary_multi_input() {
    let head = r#"{"inputs":[{"name":"a","shape":[2],"datatype":"FP32","parameters":{"binary_data_size":4}},{"name":"b","shape":[3],"datatype":"FP32","parameters":{"binary_data_size":6}}]}"#;
    let tail = [0u8, 1, 2, 3, 4, 5, 6, 7, 8, 9];
    let mut body = head.as_bytes().to_vec();
    body.extend_from_slice(&tail);
    let app = test_app(64 * 1024 * 1024);
    assert_triton_split(&app, body, head.len()).await;
}

#[tokio::test]
async fn test_triton_binary_size_mismatch() {
    // Σ = 12 ≠ tail 10 → 400
    let head = r#"{"inputs":[{"name":"a","shape":[2],"datatype":"FP32","parameters":{"binary_data_size":6}},{"name":"b","shape":[3],"datatype":"FP32","parameters":{"binary_data_size":6}}]}"#;
    let mut body = head.as_bytes().to_vec();
    body.extend_from_slice(&[0u8; 10]);
    let app = test_app(64 * 1024 * 1024);
    let resp = post(&app, body, Some(head.len())).await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn test_triton_binary_malformed_header() {
    let app = test_app(64 * 1024 * 1024);
    // Not a number
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/octet-stream")
                .header("inference-header-content-length", "abc")
                .body(Body::from(r#"{"inputs":[]}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    // Exceeds body len
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/octet-stream")
                .header("inference-header-content-length", "1000")
                .body(Body::from(r#"{"inputs":[]}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn test_triton_binary_zero_header() {
    // N==0 → fall back to the existing Content-Type split (octet-stream → Raw),
    // byte-identical
    let app = test_app(64 * 1024 * 1024);
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/octet-stream")
                .header("inference-header-content-length", "0")
                .body(Body::from(vec![1u8, 2, 3]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(read_body(resp).await, b"raw");

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/echo-bytes")
                .method("POST")
                .header("content-type", "application/octet-stream")
                .header("inference-header-content-length", "0")
                .body(Body::from(vec![1u8, 2, 3]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(read_body(resp).await, vec![1u8, 2, 3]);
}

#[tokio::test]
async fn test_triton_binary_invalid_json_head() {
    let app = test_app(64 * 1024 * 1024);
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/octet-stream")
                .header("inference-header-content-length", "5")
                .body(Body::from(b"not-a-json!!!tail".to_vec()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn test_triton_binary_no_header_regression() {
    // No header → the existing json/raw split stays byte-identical (regression)
    let app = test_app(64 * 1024 * 1024);
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"x":1}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(read_body(resp).await, b"json");
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/octet-stream")
                .body(Body::from(vec![9u8]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(read_body(resp).await, b"raw");
}

#[tokio::test]
async fn test_triton_binary_missing_size_param() {
    // input has neither binary_data_size nor data → 400
    let head = r#"{"inputs":[{"name":"x","shape":[2],"datatype":"FP32"}]}"#;
    let mut body = head.as_bytes().to_vec();
    body.extend_from_slice(&[0u8; 8]);
    let app = test_app(64 * 1024 * 1024);
    let resp = post(&app, body, Some(head.len())).await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn test_triton_binary_mixed_inputs() {
    // Some inputs use JSON data, others are binary → Σ only counts the binary
    // ones (the fixture covers this; this is the simplified unit-test version)
    let head = r#"{"inputs":[{"name":"json_in","shape":[2],"datatype":"INT32","data":[1,2]},{"name":"bin_in","shape":[1],"datatype":"BYTES","parameters":{"binary_data_size":6}}]}"#;
    let mut body = head.as_bytes().to_vec();
    body.extend_from_slice(b"\x04\x00\x00\x00hi");
    let app = test_app(64 * 1024 * 1024);
    assert_triton_split(&app, body, head.len()).await;
}

#[tokio::test]
async fn test_triton_binary_size_overflow() {
    // Huge binary_data_size (2^63) → checked arithmetic gives 400; no wrap, no
    // panic
    let head = r#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","parameters":{"binary_data_size":9223372036854775808}}]}"#;
    let mut body = head.as_bytes().to_vec();
    body.extend_from_slice(&[0u8; 4]);
    let app = test_app(64 * 1024 * 1024);
    let resp = post(&app, body, Some(head.len())).await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn test_triton_binary_duplicate_input_name() {
    let head = r#"{"inputs":[{"name":"x","shape":[1],"datatype":"FP32","parameters":{"binary_data_size":4}},{"name":"x","shape":[1],"datatype":"FP32","parameters":{"binary_data_size":4}}]}"#;
    let mut body = head.as_bytes().to_vec();
    body.extend_from_slice(&[0u8; 8]);
    let app = test_app(64 * 1024 * 1024);
    let resp = post(&app, body, Some(head.len())).await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn test_triton_binary_negative_size() {
    // Negative
    let head = r#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","parameters":{"binary_data_size":-1}}]}"#;
    let mut body = head.as_bytes().to_vec();
    body.extend_from_slice(&[0u8; 4]);
    let app = test_app(64 * 1024 * 1024);
    let resp = post(&app, body, Some(head.len())).await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // Floating point
    let head = r#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","parameters":{"binary_data_size":2.5}}]}"#;
    let mut body = head.as_bytes().to_vec();
    body.extend_from_slice(&[0u8; 4]);
    let resp = post(&app, body, Some(head.len())).await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn test_triton_binary_empty_tail() {
    // N == body.len(), all sizes 0 → valid
    let head = r#"{"inputs":[{"name":"a","shape":[1],"datatype":"FP32","parameters":{"binary_data_size":0}}]}"#;
    let app = test_app(64 * 1024 * 1024);
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/octet-stream")
                .header("inference-header-content-length", head.len().to_string())
                .body(Body::from(head.as_bytes().to_vec()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(read_body(resp).await, b"triton_binary");
}

#[tokio::test]
async fn test_triton_binary_header_beats_content_type() {
    // header + application/json → still goes through TritonBinary (lenient;
    // Triton clients always send octet-stream)
    let head = r#"{"inputs":[{"name":"x","shape":[2],"datatype":"FP32","parameters":{"binary_data_size":8}}]}"#;
    let mut body = head.as_bytes().to_vec();
    body.extend_from_slice(&[0u8; 8]);
    let app = test_app(64 * 1024 * 1024);
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/json")
                .header("inference-header-content-length", head.len().to_string())
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(read_body(resp).await, b"triton_binary");
}

#[tokio::test]
async fn test_triton_binary_body_limit() {
    // Exceeds max_request_body_bytes → 413 (existing layer)
    let head = r#"{"inputs":[{"name":"x","shape":[2],"datatype":"FP32","parameters":{"binary_data_size":200}}]}"#;
    let mut body = head.as_bytes().to_vec();
    body.extend_from_slice(&[0u8; 200]);
    let app = test_app(100);
    let resp = post(&app, body, Some(head.len())).await;
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
}

// ===== Extractor rejection protocol awareness =====

/// Production-stack router: `context_middleware` fills the request context and
/// the protocol hint, so extractor rejections render the hinted error envelope.
fn prod_test_app(max_body: usize) -> axum::Router {
    let state = Arc::new(TestState { max_body });
    axum::Router::new()
        .route(
            "/echo-kind",
            axum::routing::post(|ApiBody(body): ApiBody| async move { body.kind().to_string() }),
        )
        .layer(axum::extract::DefaultBodyLimit::max(max_body))
        .layer(axum::middleware::from_fn_with_state(
            Arc::new(crate::client_ip::TrustedNetworks::new()),
            crate::http::context::context_middleware,
        ))
        .with_state(state)
}

/// The same request ± the IHCL header — malformed body + header → flat 400;
/// without the header → OpenAI shape, bytes unchanged.
#[tokio::test]
async fn test_api_body_rejection_protocol_aware_flat() {
    let app = prod_test_app(64 * 1024 * 1024);

    // IHCL header present → the strong signal sets Kserve → extractor rejection
    // renders the flat error body
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/octet-stream")
                .header("inference-header-content-length", "5")
                .body(Body::from(b"not-json!!!tail".to_vec()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let v: serde_json::Value = serde_json::from_slice(&read_body(resp).await).unwrap();
    assert!(
        v["error"].is_string(),
        "KServe-mode 拒绝必须是扁平错误体,got: {v}"
    );

    // The same request without the header → Legacy → OpenAI shape (bytes
    // unchanged); use a malformed body with JSON content-type to trigger the
    // extractor rejection
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/json")
                .body(Body::from(b"not-json!!!tail".to_vec()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let v: serde_json::Value = serde_json::from_slice(&read_body(resp).await).unwrap();
    assert!(
        v["error"].is_object(),
        "非 KServe 保持 OpenAI 形状,got: {v}"
    );
}

/// 413 (over body limit) + IHCL header → flat.
#[tokio::test]
async fn test_api_body_413_kserve_flat() {
    let app = prod_test_app(100);
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/echo-kind")
                .method("POST")
                .header("content-type", "application/octet-stream")
                .header("inference-header-content-length", "5")
                .body(Body::from(vec![0u8; 200]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let v: serde_json::Value = serde_json::from_slice(&read_body(resp).await).unwrap();
    assert!(v["error"].is_string(), "KServe-mode 413 必须扁平,got: {v}");
}
