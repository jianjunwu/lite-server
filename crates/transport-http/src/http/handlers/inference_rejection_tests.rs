// Unary rejection-metrics tests, split out of inference.rs to hold the
// file-size ratchet. Included by the `rejection_metrics_tests` mod.
use super::*;
use crate::config::Config;
use crate::inference_queue::InferenceQueue;
use crate::registry::ModelRegistry;
use crate::worker::WorkerManager;
use std::sync::{atomic::AtomicBool, Arc};

fn test_cx() -> HttpContext {
    HttpContext::from(crate::request_context::RequestContext {
        request_id: crate::request_context::RequestId::try_new("a1-test").unwrap(),
        client_ip: String::new(),
        trace_cx: opentelemetry::Context::new(),
        protocol: crate::callback::Protocol::Http,
        principal: None,
    })
}

fn test_state() -> Arc<AppState> {
    let registry = Arc::new(ModelRegistry::new());
    let inference_queue = Arc::new(InferenceQueue::new());
    let callback_runner = Arc::new(crate::callback::CallbackRunner::new());
    let worker_manager = Arc::new(WorkerManager::new(
        registry.clone(),
        std::path::PathBuf::new(),
        inference_queue.clone(),
        "warn".to_string(),
        callback_runner.clone(),
    ));
    Arc::new(AppState::new(
        registry,
        worker_manager,
        inference_queue,
        Config::default(),
        std::path::PathBuf::new(),
        callback_runner,
        Arc::new(AtomicBool::new(false)),
        Arc::new(crate::rate_limit::RateLimiter::default()),
    ))
}

fn requests_total(model: &str, version: &str, family: &str) -> f64 {
    prometheus::REQUESTS_TOTAL
        .with_label_values(&[model, version, family])
        .get()
}

fn json_body() -> RequestBody {
    RequestBody::Json(bytes::Bytes::from_static(b"{\"x\": 1}"))
}

/// Unknown model → 404 (resolution failure) must record requests_total.
/// A never-registered pair records under the
/// constant ~unknown~ label — nothing ever unloads it, so raw-label
/// recording is a permanent, unbounded series per probe.
#[tokio::test]
async fn unary_unknown_model_records_4xx() {
    let _ = prometheus::register_metrics();
    let state = test_state();
    let before = requests_total(prometheus::UNKNOWN_MODEL_LABEL, "", "4xx");
    let before_raw = requests_total("a1_unknown", "", "4xx");
    let result = do_infer(
        state,
        "a1_unknown".to_string(),
        None,
        "/predict".to_string(),
        HeaderMap::new(),
        json_body(),
        test_cx(),
        crate::protocol::ApiProtocol::Legacy,
        None,
        None,
        None,
        false,
    )
    .await;
    assert!(result.is_err());
    // Concurrent tests share the constant label — assert at-least-one.
    assert!(
        requests_total(prometheus::UNKNOWN_MODEL_LABEL, "", "4xx") >= before + 1.0,
        "unresolved rejects record under the constant label"
    );
    assert_eq!(
        requests_total("a1_unknown", "", "4xx"),
        before_raw,
        "a never-registered model name must not create its own series"
    );
}

/// Cardinality bound — an enumeration of unknown model names grows
/// the request families by O(1), not O(probes).
#[tokio::test]
async fn unary_unknown_model_enumeration_is_cardinality_capped() {
    let _ = prometheus::register_metrics();
    let series_count = || {
        prometheus::REGISTRY
            .gather()
            .iter()
            .find(|f| f.name() == "liteserver_request_duration_seconds")
            .map(|f| f.get_metric().len())
            .unwrap_or(0)
    };
    let before = series_count();
    for i in 0..2000 {
        let state = test_state();
        let _ = do_infer(
            state,
            format!("ghost_enum_{i}"),
            None,
            "/predict".to_string(),
            HeaderMap::new(),
            json_body(),
            test_cx(),
            crate::protocol::ApiProtocol::Legacy,
            None,
            None,
            None,
            false,
        )
        .await;
    }
    let grew = series_count() - before;
    assert!(
        grew <= 64,
        "2000 unknown-model rejects grew liteserver_request_duration_seconds by {grew} series"
    );
}

/// Registered but not ready → 503 must record requests_total under the
/// resolved version label.
#[tokio::test]
async fn unary_model_not_ready_records_5xx() {
    let _ = prometheus::register_metrics();
    let state = test_state();
    state
        .registry
        .register(
            "a1_notready",
            "1",
            Default::default(),
            ModelType::LitAPI,
            std::path::PathBuf::new(),
        )
        .unwrap();
    let before = requests_total("a1_notready", "1", "5xx");
    let result = do_infer(
        state,
        "a1_notready".to_string(),
        Some("1".to_string()),
        "/predict".to_string(),
        HeaderMap::new(),
        json_body(),
        test_cx(),
        crate::protocol::ApiProtocol::Legacy,
        None,
        None,
        None,
        false,
    )
    .await;
    assert!(result.is_err());
    assert_eq!(requests_total("a1_notready", "1", "5xx"), before + 1.0);
}

/// A ready backend that did not advertise the request's protocol or
/// operation is rejected with an explicit 501 before dispatch.
#[tokio::test]
async fn unary_rejects_unadvertised_protocol_and_operation() {
    use crate::protocol::ApiProtocol;
    use axum::http::StatusCode;

    let _ = prometheus::register_metrics();
    let state = test_state();
    state
        .registry
        .register(
            "a1_caps",
            "1",
            Default::default(),
            ModelType::LitAPI,
            std::path::PathBuf::new(),
        )
        .unwrap();
    let mut capabilities = crate::domain::CapabilitySet::from_flag("UNARY").unwrap();
    capabilities.protocols.native = true;
    state
        .registry
        .set_capabilities("a1_caps", "1", capabilities);
    state.registry.mark_ready("a1_caps", "1").unwrap();

    // Unadvertised protocol (KServe) is rejected even though unary is on.
    let err = do_infer(
        state.clone(),
        "a1_caps".to_string(),
        Some("1".to_string()),
        "/predict".to_string(),
        HeaderMap::new(),
        json_body(),
        test_cx(),
        ApiProtocol::Kserve,
        None,
        None,
        None,
        false,
    )
    .await
    .unwrap_err();
    assert_eq!(err.http_status(), StatusCode::NOT_IMPLEMENTED);

    // Native protocol advertised, but unary is not.
    state.registry.set_capabilities(
        "a1_caps",
        "1",
        crate::domain::CapabilitySet {
            protocols: crate::domain::ProtocolCapabilities {
                native: true,
                ..crate::domain::ProtocolCapabilities::none()
            },
            ..crate::domain::CapabilitySet::none()
        },
    );
    let err = do_infer(
        state,
        "a1_caps".to_string(),
        Some("1".to_string()),
        "/predict".to_string(),
        HeaderMap::new(),
        json_body(),
        test_cx(),
        ApiProtocol::Legacy,
        None,
        None,
        None,
        false,
    )
    .await
    .unwrap_err();
    assert_eq!(err.http_status(), StatusCode::NOT_IMPLEMENTED);
}

include!("inference_timeout_tests.rs");
include!("inference_unexpected_status_tests.rs");

/// A worker-token request presents no client API key; the per-model
/// `policies.auth` gate must not turn it into a 401. Anything past auth (for
/// this workerless fixture, a not-ready/not-found style failure) is acceptable.
#[tokio::test]
async fn worker_token_auth_skips_the_per_model_api_key_gate() {
    use axum::http::StatusCode;
    let _ = prometheus::register_metrics();
    let state = test_state();
    state
        .registry
        .register(
            "a1_worker_token",
            "1",
            Default::default(),
            ModelType::LitAPI,
            std::path::PathBuf::new(),
        )
        .unwrap();
    state.registry.set_policies(
        "a1_worker_token",
        "1",
        Some(crate::config::ModelPolicies {
            auth: Some(crate::config::AuthPolicy {
                header: "x-api-key".to_string(),
                keys: vec!["sk-client".to_string()],
            }),
            ..Default::default()
        }),
    );
    state.registry.mark_ready("a1_worker_token", "1").unwrap();

    let result = do_infer(
        state,
        "a1_worker_token".to_string(),
        Some("1".to_string()),
        "/predict".to_string(),
        HeaderMap::new(),
        json_body(),
        test_cx(),
        crate::protocol::ApiProtocol::Legacy,
        None,
        None,
        None,
        true,
    )
    .await;

    if let Err(error) = result {
        assert_ne!(
            error.http_status(),
            StatusCode::UNAUTHORIZED,
            "the worker principal must bypass the per-model API-key gate: {error}"
        );
    }
}

/// Auth declared but no credential header → 401 must record requests_total.
#[tokio::test]
async fn unary_auth_rejection_records_4xx() {
    let _ = prometheus::register_metrics();
    let state = test_state();
    state
        .registry
        .register(
            "a1_auth",
            "1",
            Default::default(),
            ModelType::LitAPI,
            std::path::PathBuf::new(),
        )
        .unwrap();
    state.registry.set_policies(
        "a1_auth",
        "1",
        Some(crate::config::ModelPolicies {
            auth: Some(crate::config::AuthPolicy {
                header: "x-api-key".to_string(),
                keys: vec![],
            }),
            ..Default::default()
        }),
    );
    state.registry.mark_ready("a1_auth", "1").unwrap();
    let before = requests_total("a1_auth", "1", "4xx");
    let result = do_infer(
        state,
        "a1_auth".to_string(),
        Some("1".to_string()),
        "/predict".to_string(),
        HeaderMap::new(),
        json_body(),
        test_cx(),
        crate::protocol::ApiProtocol::Legacy,
        None,
        None,
        None,
        false,
    )
    .await;
    assert!(result.is_err());
    assert_eq!(requests_total("a1_auth", "1", "4xx"), before + 1.0);
}

// ===== Ensemble unary success counts requests_total =====

/// Ensemble unary success (Json egress) must record the top-level
/// request as 2xx — sub-model steps are not counted (one request = one
/// count, same as the non-ensemble unary path).
#[test]
fn ensemble_unary_json_success_records_2xx() {
    let _ = prometheus::register_metrics();
    let before = requests_total("b7_ens", "1", "2xx");
    let outcome = crate::ensemble::EnsembleOutcome::Unary(
        crate::ensemble::EnsembleValue::Json(json!({"ok": true})),
        None,
    );
    let resp = ensemble_outcome_response("b7_ens", "1", Instant::now(), outcome);
    assert!(resp.is_ok());
    assert_eq!(requests_total("b7_ens", "1", "2xx"), before + 1.0);
}

/// Envelope egress with a non-empty tail is also a 2xx success.
#[test]
fn ensemble_unary_envelope_success_records_2xx() {
    let _ = prometheus::register_metrics();
    let before = requests_total("b7_ens_env", "1", "2xx");
    let outcome = crate::ensemble::EnsembleOutcome::Unary(
        crate::ensemble::EnsembleValue::Envelope {
            head: json!({"h": 1}),
            tail: bytes::Bytes::from_static(b"\x00\x01"),
        },
        None,
    );
    let resp = ensemble_outcome_response("b7_ens_env", "1", Instant::now(), outcome);
    assert!(resp.is_ok());
    assert_eq!(requests_total("b7_ens_env", "1", "2xx"), before + 1.0);
}
