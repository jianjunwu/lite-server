// Worker process monitor tests moved out of `process.rs` to keep the
// module under the file-size ratchet.

    #[tokio::test]
    async fn test_monitor_crash_fails_inflight_requests() {
        use crate::transport::zmq::WorkerZmqClient;
        use liteserver_proto::liteserver as pb;

        // Fake worker peer: connects and stays silent so in-flight entries
        // stay registered. rcvtimeo-bounded so the thread exits at teardown.
        #[cfg(unix)]
        let endpoint = {
            let sock = std::env::temp_dir()
                .join(format!("lite-monitor-failall-{}.sock", std::process::id()));
            let _ = std::fs::remove_file(&sock);
            format!("ipc://{}", sock.display())
        };
        #[cfg(windows)]
        let endpoint = format!("tcp://127.0.0.1:{}", 37000 + std::process::id() % 1000);
        let ep = endpoint.clone();
        let worker = std::thread::spawn(move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).unwrap();
            s.connect(&ep).unwrap();
            let _ = s.set_rcvtimeo(5000);
            loop {
                match s.recv_bytes(0) {
                    Ok(_) => {}
                    Err(_) => return,
                }
            }
        });

        let client = std::sync::Arc::new(WorkerZmqClient::new(endpoint));
        tokio::time::sleep(Duration::from_millis(200)).await;

        // One in-flight unary with a 30s timeout — fail_all, not the
        // timeout, must resolve it.
        let req = pb::Request {
            uid: "crash-inflight".to_string(),
            meta: None,
            payload: Some(pb::request::Payload::Single(pb::SingleRequest {
                data: bytes::Bytes::from_static(b"{}"),
            })),
        };
        let inflight = tokio::spawn({
            let c = client.clone();
            async move { c.send_with_timeout(req, Duration::from_secs(30)).await }
        });
        tokio::time::sleep(Duration::from_millis(150)).await;
        let crashes_before = crate::metrics::prometheus::WORKER_CRASHES_TOTAL
            .with_label_values(&["test_model", "1"])
            .get();

        // Child that crashes (exit 1) right away.
        #[cfg(unix)]
        let child = tokio::process::Command::new("false")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        #[cfg(windows)]
        let child = tokio::process::Command::new("cmd")
            .args(["/c", "exit", "1"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();

        let observed = std::sync::Arc::new(std::sync::Mutex::new(None));
        let observed_c = observed.clone();
        // The production crash closure: fail_all + mark_dead + Stopped.
        let outlier = std::sync::Arc::new(crate::inference_queue::OutlierState::new(1));
        let registry = std::sync::Arc::new(crate::registry::ModelRegistry::new());
        registry
            .register(
                "test_model",
                "1",
                crate::config::ModelConfig::default(),
                crate::registry::types::ModelType::LitAPI,
                std::path::PathBuf::new(),
            )
            .unwrap();
        registry
            .set_workers(
                "test_model",
                "1",
                vec![crate::registry::types::WorkerInfo {
                    worker_id: 0.into(),
                    device: "cpu:0".to_string(),
                    endpoint: String::new(),
                    pid: Some(12345),
                    status: crate::registry::types::WorkerStatus::Ready,
                    capacity: None,
                }],
            )
            .unwrap();
        let (_shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let done_rx = spawn_worker_monitor(
            SupervisedChild::unsupervised(child),
            "test_model",
            "1",
            0,
            shutdown_rx,
            {
                let handler = crash_exit_handler(
                    Some(client.clone()),
                    Some(outlier.clone()),
                    registry.clone(),
                    "test_model".to_string(),
                    "1".to_string(),
                    0,
                    None,
                    CrashRecovery::default(),
                );
                move |kind| {
                    *observed_c.lock().unwrap() = Some(kind);
                    handler(kind);
                }
            },
            None,
            Arc::new(std::sync::Mutex::new(tokio::task::JoinSet::new())),
            Arc::new(AtomicBool::new(false)),
        );

        timeout(Duration::from_secs(5), done_rx)
            .await
            .expect("monitor did not observe the crash")
            .expect("completion channel dropped");

        let resp = timeout(Duration::from_secs(3), inflight)
            .await
            .expect("in-flight request was not released after the crash")
            .expect("inflight task panicked")
            .expect("send failed");
        match resp.payload {
            Some(pb::response::Payload::Single(single)) => {
                assert_eq!(single.status.unwrap().code, "Error");
            }
            other => panic!("expected Single error, got {:?}", other),
        }
        assert_eq!(*observed.lock().unwrap(), Some(WorkerExitKind::Crash));
        let crashes_after = crate::metrics::prometheus::WORKER_CRASHES_TOTAL
            .with_label_values(&["test_model", "1"])
            .get();
        assert!(
            crashes_after >= crashes_before + 1.0,
            "an unexpected exit must increment the crash counter ({crashes_before} -> {crashes_after})"
        );
        // Crash bookkeeping: the slot is dead for routing and the registry
        // entry no longer shows the dead process as Ready.
        assert!(
            outlier.is_dead(0),
            "crash must mark the worker slot dead for routing"
        );
        let w = &registry
            .get("test_model", Some("1"))
            .expect("model still registered")
            .workers[0];
        assert_eq!(w.status, crate::registry::types::WorkerStatus::Stopped);
        assert_eq!(w.pid, None, "the dead pid must be cleared");

        drop(client);
        let _ = worker.join();
    }


    // ===== Stderr line classification =====

    #[test]
    fn test_classify_stderr_line_info_not_dropped() {
        // BUG: [INFO] fell through to DEBUG, making Python info logs invisible
        // at the default Rust tracing level ("info").
        assert_eq!(
            classify_stderr_line("[INFO] hello world"),
            tracing::Level::INFO,
            "BUG: [INFO] was classified as DEBUG, making info logs invisible"
        );
        assert_eq!(classify_stderr_line("[ERROR] boom"), tracing::Level::ERROR);
        assert_eq!(classify_stderr_line("[WARN] hmm"), tracing::Level::WARN);
        assert_eq!(classify_stderr_line("plain text"), tracing::Level::DEBUG);
        assert_eq!(
            classify_stderr_line("[DEBUG] debug stuff"),
            tracing::Level::DEBUG
        );
        // Traceback lines (indented) should be DEBUG so they don't spam unless
        // the user wants full verbosity.
        assert_eq!(
            classify_stderr_line("  File \"x.py\", line 1"),
            tracing::Level::DEBUG
        );
        assert_eq!(
            classify_stderr_line("Traceback (most recent call last):"),
            tracing::Level::DEBUG
        );
    }

    #[test]
    fn test_strip_level_prefix_all_levels() {
        assert_eq!(strip_level_prefix("[ERROR] boom"), "boom");
        assert_eq!(strip_level_prefix("[WARN] hmm"), "hmm");
        assert_eq!(strip_level_prefix("[INFO] ok"), "ok");
        assert_eq!(strip_level_prefix("[DEBUG] dbg"), "dbg");
        assert_eq!(strip_level_prefix("plain text"), "plain text");
        // Indented [ERROR] is stripped because trim() is applied first
        assert_eq!(strip_level_prefix("  [ERROR] indented"), "indented");
    }
