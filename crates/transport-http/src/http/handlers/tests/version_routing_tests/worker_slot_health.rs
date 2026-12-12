use super::*;
use crate::registry::types::{WorkerInfo, WorkerStatus};
use serde_json::json;

#[tokio::test]
async fn server_health_reports_additive_worker_slot_state() {
    // /health keeps the `workers` count and adds per-slot detail. With no
    // active queue the outlier facts are false but the registry state
    // (id/status/pid) still surfaces.
    let state = test_state();
    register_ready(&state, "m", &["1"]);
    state
        .registry
        .set_workers(
            "m",
            "1",
            vec![WorkerInfo {
                worker_id: 0.into(),
                device: "cpu:0".to_string(),
                endpoint: "ipc:///tmp/slot-state.sock".to_string(),
                pid: Some(4242),
                status: WorkerStatus::Ready,
                capacity: None,
            }],
        )
        .unwrap();

    let app = Router::new()
        .route("/health", axum::routing::get(health_handler))
        .with_state(state.clone());
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = axum::body::to_bytes(resp.into_body(), 8192).await.unwrap();
    let json: Value = serde_json::from_slice(&body).unwrap();

    let version = &json["models"][0]["versions"][0];
    assert_eq!(version["workers"], 1, "the existing count is unchanged");
    let slots = version["worker_slots"].as_array().unwrap();
    assert_eq!(slots.len(), 1);
    assert_eq!(
        slots[0],
        json!({
            "worker_id": 0,
            "status": "ready",
            "pid": 4242,
            "dead": false,
            "ejected": false,
        })
    );
}
