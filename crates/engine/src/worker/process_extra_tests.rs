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

    // ===== Respawn aliveness + capability narrowing =====

    fn registered_version(status: VersionStatus) -> crate::registry::ModelRegistry {
        let registry = crate::registry::ModelRegistry::new();
        registry
            .register(
                "m",
                "1",
                crate::config::ModelConfig::default(),
                ModelType::LitAPI,
                std::path::PathBuf::new(),
            )
            .unwrap();
        registry.set_status("m", "1", status).unwrap();
        registry
    }

    #[test]
    fn respawn_target_requires_a_live_serving_generation() {
        let shutdown = tokio_util::sync::CancellationToken::new();
        let absent = crate::registry::ModelRegistry::new();
        assert!(
            !respawn_target_alive(&absent, &shutdown, "m", "1"),
            "an absent version owns no slot to replace"
        );

        let ready = registered_version(VersionStatus::Ready);
        assert!(respawn_target_alive(&ready, &shutdown, "m", "1"));

        let impaired = registered_version(VersionStatus::Impaired);
        assert!(respawn_target_alive(&impaired, &shutdown, "m", "1"));

        let unloading = registered_version(VersionStatus::Unloading);
        assert!(
            !respawn_target_alive(&unloading, &shutdown, "m", "1"),
            "an unload in progress must not be respawned into"
        );

        let failed = registered_version(VersionStatus::Failed);
        assert!(!respawn_target_alive(&failed, &shutdown, "m", "1"));

        let cancelled = tokio_util::sync::CancellationToken::new();
        cancelled.cancel();
        assert!(!respawn_target_alive(&ready, &cancelled, "m", "1"));
    }

    #[test]
    fn respawn_capabilities_can_only_narrow_the_version_set() {
        use crate::domain::CapabilitySet;

        // The pool advertises only stream; a replacement handshaking with the
        // full set must not widen what the version advertises.
        let mut current = CapabilitySet::none();
        current.stream = true;
        let widened = intersect_respawn_capabilities(Some(current), CapabilitySet::all());
        assert_eq!(widened, current);
        assert!(widened.stream && !widened.batch);

        // The first handshake of a generation has no prior set to intersect.
        assert_eq!(
            intersect_respawn_capabilities(None, CapabilitySet::all()),
            CapabilitySet::all()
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

    /// An overlong line with no trailing newline must resynchronize at EOF
    /// and report EOF on the next call instead of hanging.
    #[tokio::test]
    async fn read_stderr_line_bounded_overlong_then_eof() {
        let cap = 8;
        let mut cursor = std::io::Cursor::new(vec![b'a'; 4096]);
        let mut buf = Vec::new();
        let n = read_stderr_line_bounded(&mut cursor, &mut buf, cap)
            .await
            .unwrap();
        assert_eq!(n, cap + 1);
        assert!(buf.ends_with(b"...[truncated]"));
        let n = read_stderr_line_bounded(&mut cursor, &mut buf, cap)
            .await
            .unwrap();
        assert_eq!(n, 0, "EOF after an unterminated overlong line");
    }

    /// A natural exit must clean up descendants the dead worker left in its
    /// process group: the monitor closes the tree guard after the reap.
    #[cfg(unix)]
    #[tokio::test]
    async fn monitor_cleans_up_descendants_after_natural_exit() {
        let pid_file = std::env::temp_dir().join(format!(
            "lite-server-natural-tree-{}-{}.pid",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        let _ = std::fs::remove_file(&pid_file);

        // `sh` is the group leader; it forks a sleep, records its pid, and
        // exits non-zero without reaping it — the crash shape that left the
        // grandchild (dataloader/helper) orphaned.
        let child = tokio::process::Command::new("sh")
            .arg("-c")
            .arg(format!(
                "sleep 300 & echo $! > '{}'; exit 1",
                pid_file.display()
            ))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .process_group(0)
            .spawn()
            .expect("spawn crashing tree");
        let child = SupervisedChild::supervise(child, "test", "1", 0);

        let (_shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let done_rx = spawn_worker_monitor(
            child,
            "test",
            "1",
            0,
            shutdown_rx,
            |_kind| {},
            None,
            Arc::new(std::sync::Mutex::new(tokio::task::JoinSet::new())),
            Arc::new(AtomicBool::new(false)),
        );
        timeout(Duration::from_secs(5), done_rx)
            .await
            .expect("monitor must observe the natural exit")
            .expect("completion channel dropped");

        let pid: i32 = std::fs::read_to_string(&pid_file)
            .expect("grandchild pid was recorded before the crash")
            .trim()
            .parse()
            .expect("grandchild pid parses");
        let gone = timeout(Duration::from_secs(10), async {
            // SAFETY: signal 0 only probes existence.
            while unsafe { libc::kill(pid, 0) } == 0 {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .is_ok();
        if !gone {
            // SAFETY: best-effort cleanup of our own descendant.
            unsafe { libc::kill(pid, libc::SIGKILL) };
        }
        let _ = std::fs::remove_file(&pid_file);
        assert!(
            gone,
            "grandchild pid {pid} survived the worker's natural exit"
        );
    }

#[test]
    fn should_report_reaped_when_done_channel_dropped() {
        let (tx, rx) = oneshot::channel::<()>();
        drop(tx);
        let mut proc = proc_with_done_rx(Some(rx));
        assert!(
            worker_already_reaped(&mut proc),
            "a resolved-by-drop channel also means the process is gone"
        );
        assert!(proc.done_rx.is_none(), "dead channel is taken out");
    }
