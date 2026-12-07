// Test moved out of the enclosing module to keep its file under the ratchet.
#[test]
    fn resolve_admin_bind_unix_forces_owner_only_mode() {
        let (host, port, mode) = resolve_admin_bind("unix:/tmp/admin.sock").unwrap();
        assert_eq!(host, "unix:/tmp/admin.sock");
        assert_eq!(port, 0, "port unused for a UDS target");
        assert_eq!(mode, 0o600, "admin UDS must be owner-only 0o600");
    }
    use super::*;

    // ===== resolve_admin_bind =====

    #[test]
    fn resolve_admin_bind_tcp_splits_host_port() {
        let (host, port, mode) = resolve_admin_bind("127.0.0.1:19090").unwrap();
        assert_eq!(host, "127.0.0.1");
        assert_eq!(port, 19090);
        assert_eq!(mode, 0o600, "socket_mode unused on TCP but returned 0o600");
    }

    #[test]
    fn resolve_admin_bind_rejects_missing_port_and_garbage() {
        assert!(
            resolve_admin_bind("127.0.0.1").is_err(),
            "bare host without :port is invalid"
        );
        assert!(
            resolve_admin_bind("127.0.0.1:notaport").is_err(),
            "non-numeric port is invalid"
        );
    }

    // --- HTTP/2 keepalive params ---

    #[test]
    fn test_http2_keepalive_params_none_by_default() {
        let cfg = crate::config::GrpcConfig::default();
        assert_eq!(http2_keepalive_params(&cfg), None);
    }

    #[test]
    fn test_http2_keepalive_params_timeout_without_interval_never_applies() {
        // Timeout alone can never fire (no ping is ever sent) → params stay
        // disabled and startup warns.
        let cfg = crate::config::GrpcConfig {
            http2_keepalive_timeout_secs: Some(5),
            ..Default::default()
        };
        assert_eq!(http2_keepalive_params(&cfg), None);
    }

    #[test]
    fn test_http2_keepalive_params_default_timeout_20s() {
        let cfg = crate::config::GrpcConfig {
            http2_keepalive_interval_secs: Some(30),
            ..Default::default()
        };
        assert_eq!(
            http2_keepalive_params(&cfg),
            Some((Duration::from_secs(30), Duration::from_secs(20)))
        );
    }

    #[test]
    fn test_http2_keepalive_params_custom_timeout() {
        let cfg = crate::config::GrpcConfig {
            http2_keepalive_interval_secs: Some(30),
            http2_keepalive_timeout_secs: Some(5),
            ..Default::default()
        };
        assert_eq!(
            http2_keepalive_params(&cfg),
            Some((Duration::from_secs(30), Duration::from_secs(5)))
        );
    }

    // An interval or timeout of 0 is
    // passed through to tonic/hyper as Duration::ZERO instead of being treated
    // as "off" (the project's 0=off convention). hyper's ping loop has no
    // zero-value guard: a zero interval pings on every poll of an active
    // connection (ping storm) and a zero timeout kills the connection right
    // after the first ping. The test asserts the required normalization
    // (0 -> disabled / default), which FAILS on the current code.
    #[test]
    fn test_f01_keepalive_zero_values_must_not_reach_hyper() {
        let interval_zero = crate::config::GrpcConfig {
            http2_keepalive_interval_secs: Some(0),
            ..Default::default()
        };
        assert_eq!(
            http2_keepalive_params(&interval_zero),
            None,
            "interval 0 must disable keepalive (0=off), not produce a zero-interval ping loop"
        );
        let timeout_zero = crate::config::GrpcConfig {
            http2_keepalive_interval_secs: Some(30),
            http2_keepalive_timeout_secs: Some(0),
            ..Default::default()
        };
        assert_eq!(
            http2_keepalive_params(&timeout_zero),
            Some((Duration::from_secs(30), Duration::from_secs(20))),
            "timeout 0 must fall back to the 20s default, not a zero timeout that drops the connection after the first ping"
        );
    }

    // ===== request_id / client_ip extraction =====
    // The extract_* unit tests moved with the logic to
    // `grpc::interceptor` (metadata side: `RequestContext::from_grpc_metadata`;
    // post-decode fallback: `finalize_context`).

    // ===== gRPC streaming bypasses ejected workers =====

    /// Regression guard: gRPC streaming endpoints (`stream_infer`,
    /// `bidi_stream`) and `batch_infer` use `pick_worker_skip_ejected` for
    /// worker selection, which skips ejected (outlier) workers — matching HTTP
    /// SSE/WS (`open_worker_stream`) behavior.
    ///
    /// This test guards against regression by confirming that
    /// `pick_worker_skip_ejected` is used in production code.
    #[test]
    fn test_grpc_worker_selection_skips_ejected() {
        // After the module split, direct-RPC production code lives in rpc/*.rs —
        // truncate each file at the #[cfg(test)] boundary (so the tests' own
        // mentions are excluded) and then concatenate for checking.
        let prod_source: String = [
            include_str!("rpc/batch.rs"),
            include_str!("rpc/stream.rs"),
            include_str!("rpc/decoupled.rs"),
            include_str!("rpc/bidi.rs"),
            // Stream/decoupled/bidi now delegate worker selection to
            // `pick_streaming_worker`, which is where skip-ejected lives.
            include_str!("../../../../crates/engine/src/worker/routing.rs"),
        ]
        .into_iter()
        .map(|s| {
            let boundary = s.find("#[cfg(test)]").unwrap_or(s.len());
            &s[..boundary]
        })
        .collect();

        let random_calls: Vec<&str> = prod_source
            .lines()
            .filter(|l| l.contains("pick_worker_random"))
            .collect();
        let ejected_calls: Vec<&str> = prod_source
            .lines()
            .filter(|l| l.contains("pick_worker_skip_ejected"))
            .collect();

        // Production code must call pick_worker_skip_ejected — all three direct
        // gRPC RPCs (stream_infer / bidi_stream / batch_infer) need to skip
        // ejected workers, matching HTTP SSE/WS.
        assert!(
            !ejected_calls.is_empty(),
            "B2: gRPC streaming endpoints must skip ejected workers via \
             pick_worker_skip_ejected (parity with HTTP SSE/WS). \
             Found {} pick_worker_random calls, {} pick_worker_skip_ejected \
             calls in production code.",
            random_calls.len(),
            ejected_calls.len()
        );
    }

    // Lives here rather than in mod.rs to keep that file under the size ratchet.
    #[tokio::test]
    async fn admission_saturation_preserves_health_and_admin_headroom() {
        // The System admission-priority tier (health probes + admin control
        // plane) must not starve while inference admission rejects: with the
        // single slot held, Infer is Unavailable but the grpc.health.v1 check
        // and the Admin GetInfo RPC on the SAME saturated app_state still
        // succeed — both are separate tonic services that never reach
        // acquire_admission.
        let registry = Arc::new(ModelRegistry::new());
        let queue = Arc::new(crate::inference_queue::InferenceQueue::new());
        let wm = Arc::new(WorkerManager::new(
            registry.clone(),
            std::env::temp_dir(),
            queue.clone(),
            "error".to_string(),
            Arc::new(CallbackRunner::new()),
        ));
        let mut cfg = crate::config::Config::default();
        cfg.server.max_inflight = 1;
        let app_state = Arc::new(AppState::new(
            registry.clone(),
            wm.clone(),
            queue.clone(),
            cfg,
            std::env::temp_dir(),
            Arc::new(CallbackRunner::new()),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            Arc::new(crate::rate_limit::RateLimiter::default()),
        ));
        let service = GrpcService::new(GrpcServiceDeps {
            registry,
            worker_manager: wm,
            streaming_metrics: false,
            canary_override: false,
            grpc_streaming: true,
            callback_runner: Arc::new(CallbackRunner::new()),
            shutdown_state: Arc::new(crate::server::ShutdownState::new()),
            server_timeout: Duration::from_secs(5),
            rate_limiter: Arc::new(crate::rate_limit::RateLimiter::default()),
            decoupled_idle_timeout: None,
            app_state: app_state.clone(),
            trusted: Arc::new(Vec::new()),
        });

        // Saturate the single inference slot.
        let _fill = app_state.admission.try_acquire().expect("cap=1 admits one");

        // Inference tier: rejected at the cap.
        let infer_req = Request::new(pb::InferRequest {
            model_name: "any".to_string(),
            version: "1".to_string(),
            data: bytes::Bytes::from_static(b"{}"),
            headers: std::collections::HashMap::new(),
            sequence_id: None,
        });
        let err = service.infer(infer_req).await.unwrap_err();
        assert_eq!(
            err.code(),
            tonic::Code::Unavailable,
            "inference is rejected at the cap"
        );

        // System tier: grpc.health.v1 still answers ("" is the overall server
        // status, Serving by default).
        use tonic_health::pb::health_server::Health;
        let (reporter, _health_server) = tonic_health::server::health_reporter();
        let health_service = tonic_health::server::HealthService::from_health_reporter(reporter);
        let health = health_service
            .check(Request::new(tonic_health::pb::HealthCheckRequest {
                service: String::new(),
            }))
            .await
            .expect("health check must succeed while inference admission rejects");
        assert_eq!(
            health.into_inner().status,
            tonic_health::pb::health_check_response::ServingStatus::Serving as i32
        );

        // System tier: the admin control plane still answers on the same
        // saturated app_state.
        use crate::grpc::admin::Admin;
        let admin = crate::grpc::admin::GrpcAdminService::new(
            app_state.clone(),
            Arc::new(crate::access_control::AccessControl::default()),
        );
        admin
            .get_info(Request::new(pb::GetInfoRequest {}))
            .await
            .expect("admin RPC must succeed while inference admission rejects");

        assert_eq!(
            app_state.admission.current(),
            1,
            "System-tier traffic never consumes an inference slot"
        );
    }


/// An invalid (over-length) client ID is replaced by a UUID v4 before echo,
/// matching the HTTP observability fallback.
#[tokio::test]
async fn should_replace_invalid_request_id_with_uuid_on_echo() {
    use crate::grpc::request_metrics_tests::{build_service, infer_request};
    use crate::inference_queue::InferenceQueue;
    use crate::registry::ModelRegistry;
    use std::sync::Arc;

    let service = build_service(
        Arc::new(ModelRegistry::new()),
        Arc::new(InferenceQueue::new()),
    );

    let mut req = infer_request("echo_invalid", "");
    req.metadata_mut()
        .insert("x-client-request-id", "x".repeat(513).parse().unwrap());

    let err = service.infer(req).await.unwrap_err();
    let echoed = err
        .metadata()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .expect("x-request-id must be echoed");
    assert_eq!(echoed.len(), 36, "expected a UUID v4, got {echoed}");
    assert!(
        uuid::Uuid::parse_str(echoed).is_ok(),
        "expected a UUID v4, got {echoed}"
    );
}
