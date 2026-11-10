use std::sync::Arc;

use lite_server_worker_spike::runtime::{handle, spawn_handle};
use lite_server_worker_spike::testkit::echo::EchoBackend;
use lite_server_worker_spike::{
    Backend, BatchContext, CapabilitySet, InboundPayload, InboundRequest, MetricsHandle,
    RequestContext, RequestMeta,
};

fn request(body: serde_json::Value) -> InboundRequest {
    InboundRequest {
        payload: InboundPayload::Json(body),
        meta: RequestMeta {
            request_id: "req-1".to_string(),
            model: "echo".to_string(),
            ..RequestMeta::default()
        },
    }
}

fn context() -> RequestContext {
    RequestContext::new(RequestMeta {
        request_id: "req-1".to_string(),
        model: "echo".to_string(),
        ..RequestMeta::default()
    })
}

#[tokio::test]
async fn echo_unary_pipeline() {
    let backend = EchoBackend;
    let response = handle(
        &backend,
        request(serde_json::json!({"input": 21})),
        &context(),
    )
    .await
    .unwrap();

    assert_eq!(response.status_code, 200);
    assert_eq!(response.media_type.as_deref(), Some("application/json"));
    let body: serde_json::Value = serde_json::from_slice(&response.data).unwrap();
    assert_eq!(body, serde_json::json!({"output": 42}));
}

#[tokio::test]
async fn decode_error_is_invalid_request() {
    let backend = EchoBackend;
    let err = handle(&backend, request(serde_json::json!({})), &context())
        .await
        .unwrap_err();

    assert_eq!(err.status_code(), Some(400));
    assert_eq!(err.code(), "INVALID_REQUEST");
}

#[tokio::test]
async fn shared_backend_can_be_spawned() {
    let handle = spawn_handle(
        Arc::new(EchoBackend),
        request(serde_json::json!({"input": 1})),
        context(),
    );

    let response = handle.await.unwrap().unwrap();
    assert_eq!(response.status_code, 200);
}

#[tokio::test]
async fn unsupported_batch_maps_to_501() {
    let backend = EchoBackend;
    let metrics = MetricsHandle::new();
    let requests: Vec<RequestContext> = Vec::new();
    let ctx = BatchContext {
        requests: &requests,
        metrics: &metrics,
    };

    let err = backend.batch(Vec::new(), &ctx).await.unwrap_err();
    assert_eq!(err.status_code(), Some(501));
}

#[test]
fn batching_can_opt_out_with_unit_types() {
    // Compiles only if both associated types are exactly `()`.
    let _: <EchoBackend as Backend>::BatchedInput = ();
    let _: <EchoBackend as Backend>::BatchedOutput = ();
    assert_eq!(EchoBackend::CAPABILITIES, CapabilitySet::UNARY);
}
