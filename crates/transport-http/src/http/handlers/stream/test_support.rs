//! Shared state builders and worker fixtures for the SSE stream tests.
//!
//! The builders live here so the stream handler and its inline tests stay
//! focused; they are only compiled for tests.

use super::tests::{ipc_endpoint, json_body, spawn_decoupled_recording_worker, test_cx};
use super::*;

use crate::callback::CallbackRunner;
use crate::config::ModelConfig;
use crate::inference_queue::InferenceQueue;
use crate::registry::types::{ModelType, WorkerInfo, WorkerStatus};
use crate::registry::ModelRegistry;
use crate::transport::zmq::WorkerZmqClient;
use crate::worker::WorkerManager;
use std::sync::Arc;

fn make_state_with_stream_budgets(
    cb: Arc<CallbackRunner>,
    idle_secs: f32,
    server_timeout: f32,
    first_chunk_secs: f32,
) -> Arc<AppState> {
    let mut config = crate::config::Config::default();
    config.server.timeout = server_timeout;
    config.server.decoupled_idle_timeout_secs = idle_secs;
    config.server.stream_first_chunk_timeout_secs = first_chunk_secs;
    // Disable the keepalive ticker: the budget tests below assert reclaim and
    // disconnect behavior from the receive path, never from a periodic send.
    config.server.stream_keepalive_interval_secs = 0.0;
    let registry = Arc::new(ModelRegistry::new());
    let queue = Arc::new(InferenceQueue::new());
    let wm = Arc::new(WorkerManager::new(
        registry.clone(),
        std::path::PathBuf::new(),
        queue.clone(),
        "warn".to_string(),
        cb.clone(),
    ));
    Arc::new(AppState::new(
        registry,
        wm,
        queue,
        config,
        std::path::PathBuf::new(),
        cb,
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
        Arc::new(crate::rate_limit::RateLimiter::default()),
    ))
}

pub(super) async fn ready_state_with_budgets(
    model: &str,
    endpoint: String,
    cb: Arc<CallbackRunner>,
    idle_secs: f32,
    server_timeout: f32,
    first_chunk_secs: f32,
) -> Arc<AppState> {
    let state = make_state_with_stream_budgets(cb, idle_secs, server_timeout, first_chunk_secs);
    state
        .registry
        .register(
            model,
            "1",
            ModelConfig::default(),
            ModelType::LitAPI,
            std::path::PathBuf::new(),
        )
        .unwrap();
    state.registry.mark_ready(model, "1").unwrap();
    state
        .registry
        .set_workers(
            model,
            "1",
            vec![WorkerInfo {
                worker_id: 0.into(),
                device: "cpu:0".to_string(),
                endpoint: String::new(),
                pid: None,
                status: WorkerStatus::Ready,
                capacity: None,
            }],
        )
        .unwrap();
    let client = Arc::new(WorkerZmqClient::new(endpoint));
    state
        .worker_manager
        .insert_zmq_clients_for_test(model, "1", vec![client])
        .await;
    state
}

/// A worker that never yields its first chunk is reclaimed by the
/// configured first-chunk budget long before the (300s) idle budget, with
/// a terminal error naming the first chunk; the worker receives a cancel.
#[tokio::test]
async fn sse_first_chunk_timeout_reclaims_a_silent_stream() {
    let model = "sse_first_chunk";
    let endpoint = ipc_endpoint(model);
    let (_w, actions) = spawn_decoupled_recording_worker(endpoint.clone(), 0);
    let state = ready_state_with_budgets(
        model,
        endpoint,
        Arc::new(CallbackRunner::new()),
        300.0,
        crate::config::Config::default().server.timeout,
        0.1,
    )
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    let start = std::time::Instant::now();
    let sse = sse_infer_impl(
        state,
        model.to_string(),
        "1".to_string(),
        None,
        HeaderMap::new(),
        json_body(json!({})),
        test_cx(),
        crate::admission::AdmissionSlot::default(),
        false,
        SseFrameStyle::Legacy,
    )
    .await
    .expect("sse must open");
    let resp = sse.into_response();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .expect("drain sse body");
    let elapsed = start.elapsed();

    let body = String::from_utf8_lossy(&bytes);
    assert!(
        body.contains("first chunk timed out"),
        "terminal error must name the first chunk: {body}"
    );
    assert!(
        !body.contains("[DONE]"),
        "a first-chunk timeout must not reach Done: {body}"
    );
    assert!(
        elapsed < std::time::Duration::from_secs(2),
        "first-chunk reclaim must fire well before the idle budget; took {elapsed:?}"
    );

    let first = actions
        .recv_timeout(std::time::Duration::from_secs(2))
        .expect("worker must observe the open");
    assert_eq!(first.0, "open");
    let second = actions
        .recv_timeout(std::time::Duration::from_secs(2))
        .expect("first-chunk reclaim must cancel the worker stream");
    assert_eq!(second.0, "cancel");
}

/// A client that drops the SSE body while the worker is silent must be noticed
/// immediately, not on the next chunk send or keepalive tick. With keepalive,
/// idle, and first-chunk budgets all disabled the forward task used to park in
/// `recv` forever, pinning the admission slot, in-flight guard, and worker
/// permit. The disconnect must cancel the worker stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sse_disconnect_without_keepalive_or_idle_cancels_worker() {
    let model = "sse_disconnect_quiet";
    let endpoint = ipc_endpoint(model);
    let (_w, actions) = spawn_decoupled_recording_worker(endpoint.clone(), 0);
    let state = ready_state_with_budgets(
        model,
        endpoint,
        Arc::new(CallbackRunner::new()),
        0.0,
        0.0,
        0.0,
    )
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    let sse = sse_infer_impl(
        state,
        model.to_string(),
        "1".to_string(),
        None,
        HeaderMap::new(),
        json_body(json!({})),
        test_cx(),
        crate::admission::AdmissionSlot::default(),
        true,
        SseFrameStyle::Legacy,
    )
    .await
    .expect("sse must open");

    let first = actions
        .recv_timeout(std::time::Duration::from_secs(2))
        .expect("worker must observe the open");
    assert_eq!(first.0, "open");

    // Client disconnects while the worker is quiet: no chunk and no Done.
    drop(sse);

    let second = actions
        .recv_timeout(std::time::Duration::from_secs(2))
        .expect("client disconnect must cancel the worker without a keepalive/idle tick");
    assert_eq!(second.0, "cancel");
}
