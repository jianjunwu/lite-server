// Tests for the ApiJson / ApiQuery extractors, moved out of mod.rs to keep
// it under the file-size ratchet.
use super::*;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use tower::ServiceExt;

async fn read_error_body(response: Response) -> Value {
    let body_bytes = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    serde_json::from_slice(&body_bytes).unwrap()
}

#[tokio::test]
async fn test_api_json_valid_body_passes() {
    let app = axum::Router::new().route(
        "/t",
        axum::routing::post(|ApiJson(v): ApiJson<Value>| async move { v.to_string() }),
    );

    let response = app
        .oneshot(
            Request::builder()
                .uri("/t")
                .method("POST")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"input": 1}"#))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_api_json_malformed_body_standardized_error() {
    let app = axum::Router::new().route(
        "/t",
        axum::routing::post(|ApiJson(v): ApiJson<Value>| async move { v.to_string() }),
    );

    let response = app
        .oneshot(
            Request::builder()
                .uri("/t")
                .method("POST")
                .header("content-type", "application/json")
                .body(Body::from("{not json"))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = read_error_body(response).await;
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert_eq!(body["error"]["code"], "invalid_request_body");
    assert_eq!(body["error"]["param"], Value::Null);
}

#[tokio::test]
async fn test_api_json_missing_content_type_standardized_error() {
    let app = axum::Router::new().route(
        "/t",
        axum::routing::post(|ApiJson(v): ApiJson<Value>| async move { v.to_string() }),
    );

    let response = app
        .oneshot(
            Request::builder()
                .uri("/t")
                .method("POST")
                .body(Body::from(r#"{"input": 1}"#))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = read_error_body(response).await;
    assert_eq!(body["error"]["code"], "invalid_request_body");
}

#[tokio::test]
async fn test_api_query_invalid_param_standardized_error() {
    #[derive(serde::Deserialize)]
    struct TestQuery {
        #[allow(dead_code)]
        flag: bool,
    }

    let app = axum::Router::new().route(
        "/t",
        axum::routing::get(|ApiQuery(q): ApiQuery<TestQuery>| async move { q.flag.to_string() }),
    );

    let response = app
        .oneshot(
            Request::builder()
                .uri("/t?flag=notabool")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = read_error_body(response).await;
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert_eq!(body["error"]["code"], "invalid_query_param");
    assert_eq!(body["error"]["param"], Value::Null);
}
