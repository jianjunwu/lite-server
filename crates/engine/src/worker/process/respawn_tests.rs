//! Respawn retry and shutdown-race regression tests, kept out of
//! `process.rs` so the module stays under the file-size ratchet.

use super::tests::proc_with_done_rx;
use super::*;

/// A retry must be driven by a live-process fact, not by the mere
/// presence of a `WorkerProcess` record. On a crash the monitor clears
/// the registry pid but leaves the record behind; if the retryable
/// failure happened before the record was removed, the retry sees that
/// stale record. Treating it as "slot recovered" drops the retry
/// permanently — with no live process and no other recovery path, the
/// slot stays stranded until an operator reloads the model.
#[tokio::test]
async fn respawn_retry_is_resent_when_a_stale_process_record_remains() {
    let registry = Arc::new(crate::registry::ModelRegistry::new());
    registry
        .register(
            "mstale-record",
            "1",
            crate::config::ModelConfig {
                respawn_max_retries: 2,
                ..Default::default()
            },
            ModelType::LitAPI,
            PathBuf::new(),
        )
        .unwrap();
    registry.mark_ready("mstale-record", "1").unwrap();
    registry
        .set_workers(
            "mstale-record",
            "1",
            vec![WorkerInfo {
                worker_id: 0.into(),
                device: "cpu:0".to_string(),
                endpoint: String::new(),
                // The crash monitor's fact: this slot has no process.
                pid: None,
                status: WorkerStatus::Stopped,
                capacity: None,
            }],
        )
        .unwrap();

    let wm = Arc::new(WorkerManager::new(
        registry,
        std::env::temp_dir(),
        Arc::new(crate::inference_queue::InferenceQueue::new()),
        "warn".to_string(),
        Arc::new(crate::callback::CallbackRunner::new()),
    ));
    // The stale record a pre-removal respawn failure leaves behind.
    wm.workers.write().await.insert(
        model_version_key("mstale-record", "1"),
        vec![proc_with_done_rx(None)],
    );
    let mut retry_rx = wm
        .respawn_rx
        .lock()
        .await
        .take()
        .expect("the listener was not started");

    let signal = RespawnSignal {
        model_name: "mstale-record".to_string(),
        version: "1".to_string(),
        worker_id: 0,
        reason: "crash",
        graceful: false,
        delayed: false,
    };
    wm.schedule_respawn_retry(
        &signal,
        &AppError::Io(std::io::Error::other("transient resolve failure")),
    )
    .await;

    let resent = timeout(Duration::from_secs(2), retry_rx.recv())
        .await
        .expect("the retry must be re-sent, not swallowed by the stale record")
        .expect("the retry channel must stay open");
    assert!(resent.delayed, "a re-sent retry is marked delayed");
    assert_eq!(resent.worker_id, 0);
}

/// A shutdown during the respawn startup wait must cancel that wait
/// instead of holding the child for the full `startup_timeout`. The child
/// must also be killed and reaped on this path: the respawn can run from
/// the detached retry task, and the hard-exit paths skip destructors, so
/// an un-killed child becomes an orphan.
#[cfg(unix)]
#[tokio::test]
async fn shutdown_cancels_respawn_startup_wait_and_kills_child() {
    use std::os::unix::fs::PermissionsExt;

    let unique = format!(
        "{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let model = format!("mshutdown-cancel-{unique}");
    let repo = std::env::temp_dir().join(format!("lite-server-shutdown-cancel-{unique}"));
    let _ = std::fs::remove_dir_all(&repo);
    let model_dir = repo.join(&model).join("1");
    std::fs::create_dir_all(&model_dir).unwrap();
    std::fs::write(model_dir.join("model.py"), "# stub\n").unwrap();
    std::fs::write(model_dir.join("config.yaml"), "max_batch_size: 1\n").unwrap();

    // Never prints the ready line; records its pid so the test can prove
    // the cancelled replacement was actually killed.
    let pidfile = repo.join("shim.pid");
    let shim = repo.join("shim-python.sh");
    std::fs::write(
        &shim,
        format!(
            "#!/bin/sh\necho $$ > '{}'\nexec sleep 300\n",
            pidfile.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o755)).unwrap();

    let registry = std::sync::Arc::new(crate::registry::ModelRegistry::new());
    let queue = std::sync::Arc::new(crate::inference_queue::InferenceQueue::new());
    let cb = std::sync::Arc::new(crate::callback::CallbackRunner::new());
    let wm = std::sync::Arc::new(
        WorkerManager::new(
            registry.clone(),
            repo.clone(),
            queue,
            "warn".to_string(),
            cb,
        )
        .with_python_interpreter(&shim),
    );
    registry
        .register(
            &model,
            "1",
            crate::config::ModelConfig {
                // Long enough that only the shutdown race can end the
                // wait inside the test deadline.
                startup_timeout: 30.0,
                worker_kill_timeout: 1.0,
                ..Default::default()
            },
            ModelType::LitAPI,
            model_dir,
        )
        .unwrap();
    registry.mark_ready(&model, "1").unwrap();

    let respawn = tokio::spawn({
        let wm = wm.clone();
        let model = model.clone();
        async move {
            wm.respawn_worker(&model, "1", 0, "health_check", false)
                .await
        }
    });

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let child_pid = loop {
        if let Ok(contents) = std::fs::read_to_string(&pidfile) {
            if let Ok(pid) = contents.trim().parse::<i32>() {
                break pid;
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the replacement child never started"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    wm.shutdown_token.cancel();

    let err = tokio::time::timeout(Duration::from_secs(5), respawn)
        .await
        .expect("the startup wait must be cancelled by shutdown, not wait out the timeout")
        .expect("the respawn task must not panic")
        .expect_err("shutdown during startup must fail the respawn");
    assert!(
        err.to_string().contains("shutting down"),
        "the cancellation must surface as a shutdown error, got: {err}"
    );

    let gone = tokio::time::timeout(Duration::from_secs(5), async {
        // SAFETY: signal 0 only probes existence.
        while unsafe { libc::kill(child_pid, 0) } == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .is_ok();
    if !gone {
        // SAFETY: best-effort cleanup of our own descendant.
        unsafe { libc::kill(child_pid, libc::SIGKILL) };
    }
    assert!(
        gone,
        "the cancelled replacement must be killed, not left as an orphan"
    );
    let _ = std::fs::remove_dir_all(&repo);
}
