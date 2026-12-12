use super::{
    drain_plan, first_event, force_quit_decision, reset_startup_gauges, DrainPlan, LiteServer,
    StartupLoad, EARLY_STARTUP_ABORTS,
};
use std::sync::atomic::Ordering;
use std::time::Duration;

/// `liteserver_draining` is process-global and was only ever set, never
/// cleared: a serve/stop/serve cycle kept reporting draining (and failing
/// health) for the fresh run. Startup must clear it.
#[test]
#[serial_test::serial(server_startup_teardown)]
fn startup_clears_a_stale_draining_gauge() {
    crate::metrics::prometheus::set_draining(true);
    reset_startup_gauges();
    assert_eq!(
        crate::metrics::prometheus::DRAINING.get(),
        0,
        "startup must clear the previous serve's draining gauge"
    );
}

/// The event that starts teardown is graceful; only a repeat event while
/// teardown is already running force-quits. Driving the helper through a
/// channel keeps the test off `process::exit`.
#[tokio::test]
async fn first_shutdown_event_is_graceful_and_the_second_forces_quit() {
    use std::future::Future;
    use std::pin::Pin;
    use tokio::sync::watch;

    type Events = Vec<Pin<Box<dyn Future<Output = ()> + Send>>>;
    fn once(rx: &watch::Receiver<u64>) -> Events {
        let mut rx = rx.clone();
        vec![Box::pin(async move {
            let _ = rx.changed().await;
        })]
    }

    let (tx, mut rx) = watch::channel(0_u64);

    let mut first = tokio::spawn(force_quit_decision(once(&rx), false));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut first)
            .await
            .is_err(),
        "no decision before a shutdown event arrives"
    );
    tx.send(1).unwrap();
    assert!(
        !first.await.unwrap(),
        "the first event starts graceful teardown, never a force-quit"
    );

    // Advance the test's own view past the first event so the second
    // receiver waits for the next one instead of the stored value.
    rx.changed().await.unwrap();
    let mut second = tokio::spawn(force_quit_decision(once(&rx), true));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut second)
            .await
            .is_err(),
        "the repeat decision waits for a second event"
    );
    tx.send(2).unwrap();
    assert!(
        second.await.unwrap(),
        "a repeat event during teardown must force exit"
    );
}

// The platform event sets (signal::unix / signal::windows) exist only on
// their own OS, so the Windows runtime path is not executed by these
// host tests; what is shared — and tested here — is the fan-in.

#[tokio::test]
async fn first_event_resolves_when_a_later_future_completes() {
    let never = std::future::pending::<()>();
    let done = std::future::ready(());
    first_event(vec![Box::pin(never), Box::pin(done)]).await;
}

#[tokio::test(start_paused = true)]
async fn first_event_resolves_on_the_earliest_completion() {
    let slow = async { tokio::time::sleep(Duration::from_secs(60)).await };
    let fast = async { tokio::time::sleep(Duration::from_millis(1)).await };
    first_event(vec![Box::pin(slow), Box::pin(fast)]).await;
}

#[tokio::test]
async fn first_event_stays_pending_while_no_event_fires() {
    let all_pending = first_event(vec![Box::pin(std::future::pending::<()>())]);
    assert!(tokio::time::timeout(Duration::from_millis(20), all_pending)
        .await
        .is_err());
}

/// A model-load error must be classified as a startup error (which drives
/// the shared teardown), never as a completed load that proceeds to serve.
#[test]
fn initial_load_failure_is_routed_to_the_startup_error_path() {
    let failed = StartupLoad::<()>::from_result(Err(crate::error::AppError::Validation(
        "identifier cannot be empty".to_string(),
    )));
    match failed {
        StartupLoad::Failed(e) => assert!(e.to_string().contains("identifier")),
        StartupLoad::Done(()) => panic!("a load failure must not look like a completed load"),
    }
    assert!(matches!(
        StartupLoad::from_result(Ok(7_u32)),
        StartupLoad::Done(7)
    ));
}

/// Unique temp dir removed on drop (including on panic).
struct TempDir(std::path::PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "lite-server-rt-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> String {
        self.0.to_string_lossy().into_owned()
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Regression: an initial model-load failure must run the shared teardown.
/// `run` sets the draining flag in that teardown; the old early `?` returned
/// before it. (The deeper effect — reaping ZMQ worker actors so the Python
/// runtime can drop — is only observable with live workers; this test
/// covers the entry into the teardown path.)
#[tokio::test]
#[serial_test::serial(server_startup_teardown)]
async fn initial_load_failure_runs_the_shared_teardown() {
    let dir = TempDir::new("startup-fail");
    let mut config = crate::config::Config::default();
    config.server.host = "127.0.0.1".to_string();
    config.server.http_port = 0;
    config.grpc.enabled = false;
    config.metrics.enabled = false;
    config.model_repository.path = dir.path();
    // An empty model name fails identifier validation inside
    // `load_initial_models` after the listeners are bound.
    config.orchestration.models = vec![crate::config::ModelStrategyConfig {
        name: String::new(),
        ..Default::default()
    }];

    crate::metrics::prometheus::set_draining(false);
    let server = LiteServer::new(config);
    let error = server
        .run(None)
        .await
        .expect_err("a bad initial model load must fail startup");
    assert!(error.to_string().contains("identifier"), "{error}");
    assert_eq!(
        crate::metrics::prometheus::DRAINING.get(),
        1,
        "the startup failure must enter the shared teardown (draining is set there)"
    );
}

/// Pre-serving failures must not drain (no listener ever ran), while a
/// listener that failed or finished AFTER serving started must not be
/// awaited again but must not stop the surviving listener from draining.
#[test]
fn drain_plan_separates_pre_serving_failures_from_serving_listener_exits() {
    assert_eq!(
        drain_plan(false, true, true),
        DrainPlan {
            drain: false,
            await_http: false,
            await_grpc: false,
        },
        "a pre-serving failure has no listener to drain"
    );
    assert_eq!(
        drain_plan(true, false, false),
        DrainPlan {
            drain: true,
            await_http: true,
            await_grpc: true,
        },
        "a normal shutdown drains both listeners"
    );
    assert_eq!(
        drain_plan(true, true, false),
        DrainPlan {
            drain: true,
            await_http: false,
            await_grpc: true,
        },
        "an HTTP runtime error must not re-await HTTP; gRPC still drains"
    );
    assert_eq!(
        drain_plan(true, false, true),
        DrainPlan {
            drain: true,
            await_http: true,
            await_grpc: false,
        },
        "a gRPC runtime error (or disabled gRPC) leaves only HTTP to drain"
    );
}

/// Invalid TLS material fails after telemetry init but before serving.
/// That early return used to bypass the cleanup the bind-failure path
/// runs (force-quit watcher + telemetry flush + worker reap).
#[tokio::test]
#[serial_test::serial(server_startup_teardown)]
async fn invalid_tls_pem_runs_the_early_startup_cleanup() {
    let dir = TempDir::new("tls-fail");
    let cert = dir.0.join("cert.pem");
    let key = dir.0.join("key.pem");
    std::fs::write(&cert, b"not a certificate").unwrap();
    std::fs::write(&key, b"not a private key").unwrap();

    let mut config = crate::config::Config::default();
    config.server.host = "127.0.0.1".to_string();
    config.server.http_port = 0;
    config.grpc.enabled = false;
    config.metrics.enabled = false;
    config.model_repository.path = dir.path();
    config.server.tls_cert_path = Some(cert.to_string_lossy().into_owned());
    config.server.tls_key_path = Some(key.to_string_lossy().into_owned());

    let before = EARLY_STARTUP_ABORTS.load(Ordering::SeqCst);
    let server = LiteServer::new(config);
    let error = server
        .run(None)
        .await
        .expect_err("invalid TLS material must fail startup");
    assert!(error.to_string().contains("TLS"), "{error}");
    assert!(
        EARLY_STARTUP_ABORTS.load(Ordering::SeqCst) > before,
        "the early-startup cleanup must run before the TLS error returns"
    );
}
