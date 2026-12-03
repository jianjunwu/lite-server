// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

//! Evidence tests — middleware convergence surface.
//! Named test_audit_<dimension>_<scenario>; they FAIL on the current code,
//! proving the defect exists, and turn green as a regression lock after the fix.
//! Tests only; no implementation changes.

use lite_server::access_control::{AccessControl, EndpointClass};
use lite_server::callback::CallbackRunner;
use lite_server::config::{AccessControlConfig, Config};
use lite_server::grpc::interceptor::service_interceptor;
use lite_server::grpc::{GrpcService, GrpcServiceDeps, LiteServer};
use lite_server::http::state::AppState;
use lite_server::inference_queue::InferenceQueue;
use lite_server::proto::liteserver as pb;
use lite_server::rate_limit::RateLimiter;
use lite_server::registry::ModelRegistry;
use lite_server::request_context::RequestContext;
use lite_server::worker::WorkerManager;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

fn build_grpc_service(max_inflight: usize) -> (GrpcService, Arc<AppState>) {
    let registry = Arc::new(ModelRegistry::new());
    let queue = Arc::new(InferenceQueue::new());
    let wm = Arc::new(WorkerManager::new(
        registry.clone(),
        std::env::temp_dir(),
        queue.clone(),
        "error".to_string(),
        Arc::new(CallbackRunner::new()),
    ));
    let mut config = Config::default();
    config.server.max_inflight = max_inflight;
    let app_state = Arc::new(AppState::new(
        registry.clone(),
        wm.clone(),
        queue,
        config,
        std::env::temp_dir(),
        Arc::new(CallbackRunner::new()),
        Arc::new(AtomicBool::new(false)),
        Arc::new(RateLimiter::default()),
    ));
    let service = GrpcService::new(GrpcServiceDeps {
        registry,
        worker_manager: wm,
        streaming_metrics: false,
        canary_override: false,
        grpc_streaming: true,
        callback_runner: Arc::new(CallbackRunner::new()),
        shutdown_state: Arc::new(lite_server::server::ShutdownState::new()),
        server_timeout: Duration::from_secs(5),
        rate_limiter: Arc::new(RateLimiter::default()),
        decoupled_idle_timeout: None,
        app_state: app_state.clone(),
        trusted: Arc::new(Vec::new()),
    });
    (service, app_state)
}

/// Evidence (control-flow / field-population omission): the gRPC Admin service
/// interceptor does not backfill a missing request_id with a UUID v4 — the
/// inference path backfills in the handler's finalize_context and HTTP backfills
/// in observability_middleware, but Admin/health has no finalize step, so the
/// audit record (admin.rs `audit()` reads cx.request_id) is always an empty string.
#[test]
fn test_audit_control_grpc_admin_interceptor_generates_request_id_when_absent() {
    let ac = Arc::new(AccessControl::build(&AccessControlConfig::default()).unwrap());
    let mut interceptor = service_interceptor(ac, EndpointClass::Admin, Arc::new(Vec::new()));
    // No metadata, no remote_addr (UDS shape): unconfigured admin → loopback
    // fail-closed → this request should be allowed.
    let request =
        interceptor(tonic::Request::new(())).expect("unconfigured admin + no peer is loopback");
    let cx = request
        .extensions()
        .get::<RequestContext>()
        .expect("interceptor must fill RequestContext");
    assert!(
        uuid::Uuid::parse_str(&cx.request_id).is_ok(),
        "蓝图 §4.0.1 + D27：request_id 须 UUID v4 兜底（HTTP observability 与 gRPC \
         inference finalize 均如此）；Admin 审计需要可关联的 request_id，实际为空串 {:?}",
        cx.request_id
    );
}

/// Evidence (dual-stack parity / missing error-path echo): a gRPC admission
/// rejection (max_inflight exceeded → Unavailable) happens before the handler's
/// echo wrapper → the response metadata has no x-request-id / x-processing-time-ms.
/// The same HTTP scenario returns 503 through the outermost observability layer,
/// which always echoes them; the contract requires error paths to echo as well.
#[tokio::test]
async fn test_audit_parity_grpc_admission_rejection_echoes_request_id() {
    let (service, app_state) = build_grpc_service(1);
    // Saturate the single admission slot.
    let _held = app_state.admission.try_acquire().expect("cap=1 admits one");

    let mut request = tonic::Request::new(pb::InferRequest {
        model_name: "any".to_string(),
        version: String::new(),
        data: Vec::new().into(),
        headers: Default::default(),
        sequence_id: None,
    });
    request.metadata_mut().insert(
        tonic::metadata::MetadataKey::from_bytes(b"x-client-request-id").unwrap(),
        "echo-rid-admission".parse().unwrap(),
    );

    let err = LiteServer::infer(&service, request)
        .await
        .expect_err("saturated admission must reject");
    assert_eq!(err.code(), tonic::Code::Unavailable);
    assert_eq!(
        err.metadata()
            .get("x-request-id")
            .and_then(|v| v.to_str().ok()),
        Some("echo-rid-admission"),
        "P2-2（蓝图 §4.1）：错误路径须回显 x-request-id（对齐 HTTP observability 错误路径）；\
         admission 拒绝发生在 echo 包装之前，当前无回显"
    );
    assert!(
        err.metadata().contains_key("x-processing-time-ms"),
        "P2-2：错误路径须回显 x-processing-time-ms"
    );
}
