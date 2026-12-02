// Test moved out of the enclosing module to keep its file under the ratchet.
#[test]
    fn resolve_admin_bind_unix_forces_owner_only_mode() {
        let (host, port, mode) = resolve_admin_bind("unix:/tmp/admin.sock").unwrap();
        assert_eq!(host, "unix:/tmp/admin.sock");
        assert_eq!(port, 0, "port unused for a UDS target");
        assert_eq!(mode, 0o600, "admin UDS must be owner-only 0o600");
    }
    use super::*;

    // ===== P7-2 resolve_admin_bind =====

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

    // --- P1-2: HTTP/2 keepalive params ---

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

    // F-01 (audit, .claude/functional-defects-plan.md): interval/timeout 0 are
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
    // P-MW: the extract_* unit tests moved with the logic to
    // `grpc::interceptor` (metadata side: `RequestContext::from_grpc_metadata`;
    // post-decode fallback: `finalize_context`).

    // ===== B2: gRPC streaming bypasses ejected workers =====

    /// B2 回归守卫: gRPC streaming endpoints (`stream_infer`, `bidi_stream`)
    /// and `batch_infer` use `pick_worker_skip_ejected` for worker selection,
    /// which skips ejected (outlier) workers — 与 HTTP SSE/WS
    /// (`open_worker_stream`) 行为一致。
    ///
    /// This test guards against regression by confirming that
    /// `pick_worker_skip_ejected` is used in production code.
    #[test]
    fn test_grpc_worker_selection_skips_ejected() {
        // 模块拆分后直连 RPC 的生产代码分布在 rpc/*.rs——逐文件按 #[cfg(test)]
        // 边界截断（避免计入测试自身的提及）再拼接检查。
        let prod_source: String = [
            include_str!("rpc/batch.rs"),
            include_str!("rpc/stream.rs"),
            include_str!("rpc/decoupled.rs"),
            include_str!("rpc/bidi.rs"),
            // Task F: stream/decoupled/bidi now delegate worker selection to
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

        // 生产代码必须调用 pick_worker_skip_ejected —— gRPC 三个直连 RPC
        // (stream_infer / bidi_stream / batch_infer) 均需跳过被驱逐的 worker,
        // 与 HTTP SSE/WS 一致。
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
