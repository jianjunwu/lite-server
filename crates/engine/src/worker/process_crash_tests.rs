//! Crash-handler and worker-monitor tests: exit classification, the
//! stale-occupant guard, and crash-restart enqueueing.

use super::process::{
    crash_exit_handler, crash_exit_handler_with_grace, spawn_worker_monitor, WorkerExitKind,
};
use super::restart::CrashRecovery;
use super::win_job::SupervisedChild;
use crate::registry::types::ModelType;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::timeout;

/// Spawn a child that exits 0 immediately and run its monitor with the
/// given handler; returns once the monitor reaped it.
async fn run_clean_exit_monitor(on_exit: impl FnOnce(WorkerExitKind) + Send + 'static) {
    #[cfg(unix)]
    let child = tokio::process::Command::new("sh")
        .args(["-c", "exit 0"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    #[cfg(windows)]
    let child = tokio::process::Command::new("cmd")
        .args(["/c", "exit", "0"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    let (_shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let done_rx = spawn_worker_monitor(
        SupervisedChild::unsupervised(child),
        "test_model",
        "1",
        0,
        shutdown_rx,
        on_exit,
        None,
        Arc::new(std::sync::Mutex::new(tokio::task::JoinSet::new())),
        Arc::new(AtomicBool::new(false)),
    );
    timeout(Duration::from_secs(5), done_rx)
        .await
        .expect("monitor did not observe the clean exit")
        .expect("completion channel dropped");
}

#[tokio::test]
async fn should_treat_clean_exit_within_grace_as_crash() {
    let outlier = Arc::new(crate::inference_queue::OutlierState::new(1));
    let registry = Arc::new(crate::registry::ModelRegistry::new());
    let handler = crash_exit_handler_with_grace(
        None,
        Some(outlier.clone()),
        registry,
        "test_model".to_string(),
        "1".to_string(),
        0,
        None,
        Some(Duration::from_secs(60)),
        CrashRecovery::default(),
    );
    run_clean_exit_monitor(handler).await;
    assert!(
        outlier.is_dead(0),
        "a Clean exit inside the grace window is a stale-stop replay — mark dead"
    );
}

#[tokio::test]
async fn should_ignore_clean_exit_beyond_grace_window() {
    let outlier = Arc::new(crate::inference_queue::OutlierState::new(1));
    let registry = Arc::new(crate::registry::ModelRegistry::new());
    let handler = crash_exit_handler_with_grace(
        None,
        Some(outlier.clone()),
        registry,
        "test_model".to_string(),
        "1".to_string(),
        0,
        None,
        Some(Duration::ZERO), // window already elapsed at creation
        CrashRecovery::default(),
    );
    run_clean_exit_monitor(handler).await;
    assert!(
        !outlier.is_dead(0),
        "a Clean exit outside the grace window keeps the ignore semantics"
    );
}

#[tokio::test]
async fn should_ignore_clean_exit_without_grace() {
    let outlier = Arc::new(crate::inference_queue::OutlierState::new(1));
    let registry = Arc::new(crate::registry::ModelRegistry::new());
    let handler = crash_exit_handler(
        None,
        Some(outlier.clone()),
        registry,
        "test_model".to_string(),
        "1".to_string(),
        0,
        None,
        CrashRecovery::default(),
    );
    run_clean_exit_monitor(handler).await;
    assert!(
        !outlier.is_dead(0),
        "initial-spawn monitors keep ignoring Clean exits (unload semantics)"
    );
}

#[tokio::test]
async fn crash_enqueues_restart_and_refreshes_only_for_current_occupant() {
    let registry = Arc::new(crate::registry::ModelRegistry::new());
    registry
        .register(
            "crash_recovery",
            "1",
            crate::config::ModelConfig::default(),
            ModelType::LitAPI,
            std::path::PathBuf::new(),
        )
        .unwrap();
    registry
        .set_workers(
            "crash_recovery",
            "1",
            vec![crate::registry::types::WorkerInfo {
                worker_id: 0.into(),
                device: "cpu:0".to_string(),
                endpoint: String::new(),
                pid: Some(2222),
                status: crate::registry::types::WorkerStatus::Ready,
                capacity: None,
            }],
        )
        .unwrap();
    let outlier = Arc::new(crate::inference_queue::OutlierState::new(1));

    // Stale pid: neither refresh nor a restart signal may fire.
    let (stale_tx, mut stale_rx) = tokio::sync::mpsc::unbounded_channel();
    let stale_refreshes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let stale_refreshes_c = stale_refreshes.clone();
    let stale_handler = crash_exit_handler(
        None,
        Some(outlier.clone()),
        registry.clone(),
        "crash_recovery".to_string(),
        "1".to_string(),
        0,
        Some(1111),
        CrashRecovery {
            respawn_tx: Some(stale_tx),
            refresh_status: Some(Arc::new(move || {
                stale_refreshes_c.fetch_add(1, Ordering::SeqCst);
            })),
        },
    );
    stale_handler(WorkerExitKind::Crash);
    assert_eq!(
        stale_refreshes.load(Ordering::SeqCst),
        0,
        "a stale exit event must not refresh readiness"
    );
    assert!(
        stale_rx.try_recv().is_err(),
        "a stale exit event must not enqueue a crash restart"
    );
    assert!(!outlier.is_dead(0));

    // Current occupant: both side effects fire.
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let refreshes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let refreshes_c = refreshes.clone();
    let handler = crash_exit_handler(
        None,
        Some(outlier.clone()),
        registry.clone(),
        "crash_recovery".to_string(),
        "1".to_string(),
        0,
        Some(2222),
        CrashRecovery {
            respawn_tx: Some(tx),
            refresh_status: Some(Arc::new(move || {
                refreshes_c.fetch_add(1, Ordering::SeqCst);
            })),
        },
    );
    handler(WorkerExitKind::Crash);
    assert_eq!(refreshes.load(Ordering::SeqCst), 1);
    let signal = rx.try_recv().expect("crash must enqueue a restart");
    assert_eq!(signal.model_name, "crash_recovery");
    assert_eq!(signal.version, "1");
    assert_eq!(signal.worker_id, 0);
    assert_eq!(signal.reason, "crash");
    assert!(!signal.graceful);
    assert!(
        !signal.delayed,
        "a fresh crash signal is not a delayed re-send"
    );
    assert!(outlier.is_dead(0));
}

#[tokio::test]
async fn reclassified_stale_stop_does_not_auto_respawn() {
    let outlier = Arc::new(crate::inference_queue::OutlierState::new(1));
    let registry = Arc::new(crate::registry::ModelRegistry::new());
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let handler = crash_exit_handler_with_grace(
        None,
        Some(outlier.clone()),
        registry,
        "reclassified".to_string(),
        "1".to_string(),
        0,
        None,
        Some(Duration::from_secs(60)),
        CrashRecovery {
            respawn_tx: Some(tx),
            refresh_status: None,
        },
    );
    run_clean_exit_monitor(handler).await;
    assert!(outlier.is_dead(0), "the stale-stop replay is still a crash");
    assert!(
        rx.try_recv().is_err(),
        "a stale-stop replay must not feed the crash-restart loop"
    );
}

#[tokio::test]
async fn draining_nonzero_exit_is_killed_not_crash() {
    let model = "drain_classify";
    let before = crate::metrics::prometheus::WORKER_CRASHES_TOTAL
        .with_label_values(&[model, "1"])
        .get();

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

    let observed = Arc::new(std::sync::Mutex::new(None));
    let observed_c = observed.clone();
    let (_shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let done_rx = spawn_worker_monitor(
        SupervisedChild::unsupervised(child),
        model,
        "1",
        0,
        shutdown_rx,
        move |kind| {
            *observed_c.lock().unwrap() = Some(kind);
        },
        None,
        Arc::new(std::sync::Mutex::new(tokio::task::JoinSet::new())),
        Arc::new(AtomicBool::new(true)), // draining
    );
    timeout(Duration::from_secs(5), done_rx)
        .await
        .expect("monitor should signal completion")
        .expect("completion channel dropped");

    assert_eq!(
        *observed.lock().unwrap(),
        Some(WorkerExitKind::Killed),
        "a non-zero exit while draining is expected teardown, not a crash"
    );
    let after = crate::metrics::prometheus::WORKER_CRASHES_TOTAL
        .with_label_values(&[model, "1"])
        .get();
    assert_eq!(after, before, "drain exits must not count as crashes");
}
