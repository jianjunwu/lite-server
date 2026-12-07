// Test and benchmark code may use unwrap/expect freely.
#![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

use serde_json::{json, Value};
use std::process::{Command, Stdio};
use std::time::Duration;
use tokio::time::sleep;

#[cfg(unix)]
use std::os::unix::process::CommandExt;

//
// Helpers
//

fn project_root() -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn lite_server_bin() -> std::path::PathBuf {
    project_root().join("target/debug/lite-server-core")
}

/// Hand out a monotonically-unique TCP port for a dedicated-server test.
///
/// The 20800-20899 block belongs exclusively to this integration binary, and
/// the counter makes each allocation unique within its process. The file-level
/// parallel runner starts only one process for this target, so a sibling target
/// can never allocate from this block.
///
/// `kill_stale_on_port` pre-emptively `SIGKILL`s any `lite-server` holding the
/// port. Disjoint target blocks ensure this can only find a stale server from
/// a previous crashed run of this target, never a sibling target's live server.
/// Without that ownership, concurrent cleanup could kill a server mid-test and,
/// depending on timing, hang the runner with no FAILED line.
fn next_test_port() -> u16 {
    use std::sync::atomic::{AtomicU16, Ordering};
    // Block 20800-20899: above every fixed port baked into this file's
    // server_yaml literals (18111-18118, 18991-18992) and below the
    // macOS/Linux ephemeral ranges. The main integration target owns
    // 19000-19999; this disjoint block keeps the two allocators from ever
    // handing the same port to concurrently running targets.
    static NEXT: AtomicU16 = AtomicU16::new(20800);
    let p = NEXT.fetch_add(1, Ordering::Relaxed);
    assert!(p < 20900, "orchestration port range 20800-20899 exhausted");
    p
}

fn start_server(args: &[&str]) -> std::process::Child {
    let mut cmd = Command::new(lite_server_bin());
    cmd.arg("serve")
        .current_dir(project_root())
        // Nobody reads the child's stdout: a pipe would fill its 64KB buffer
        // and block the server on write. null also keeps the orphaned-server
        // footprint minimal when cleanup never runs.
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        // Self-terminate when the test binary (our parent) dies — including
        // SIGKILL, which atexit/ServerGuard cannot catch. The server watches
        // its parent pid and runs its normal graceful shutdown (reaping python
        // workers) once reparented to init. Test-only flag; production never
        // sets it, so the watchdog is not even spawned there.
        .env("LITESERVER_DIE_WITH_PARENT", "1");

    for arg in args {
        cmd.arg(arg);
    }
    // Test servers do I/O only (real work lives in the Python workers) —
    // 2 tokio threads each instead of the default CPU count. With dozens of
    // dedicated servers under full-suite parallelism this removes pure
    // scheduling waste (a startup-time flake factor).
    if !args.contains(&"--threads") {
        cmd.args(["--threads", "2"]);
    }

    #[cfg(unix)]
    unsafe {
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }

    cmd.spawn().expect("Failed to start server")
}

fn stop_server(mut child: std::process::Child) {
    #[cfg(unix)]
    {
        let pid = child.id() as i32;
        let _ = unsafe { libc::kill(-pid, libc::SIGKILL) };
    }
    #[cfg(not(unix))]
    {
        let _ = child.kill();
    }
    let _ = child.wait();
}

/// RAII guard that kills a dedicated server on drop — including when the test
/// panics before an explicit `stop_server()`. Without it, a failing
/// dedicated-server test orphans the server, which inherits the test's stderr
/// pipe (the `2>&1 | tail` of the runner) so the pipe never sees EOF and the
/// whole test command hangs.
struct ServerGuard(Option<std::process::Child>);

impl ServerGuard {
    fn start(args: &[&str]) -> Self {
        ServerGuard(Some(start_server(args)))
    }
}

impl Drop for ServerGuard {
    fn drop(&mut self) {
        if let Some(child) = self.0.take() {
            stop_server(child);
        }
    }
}

/// Kill any stale lite-server-core process listening on the given port.
fn kill_stale_on_port(port: u16) {
    let output = Command::new("lsof")
        .args(["-ti", &format!(":{}", port)])
        .output();
    if let Ok(out) = output {
        let pids = String::from_utf8_lossy(&out.stdout);
        for pid_str in pids.lines() {
            if let Ok(pid) = pid_str.trim().parse::<i32>() {
                // Verify it's our binary before killing
                let ps = Command::new("ps")
                    .args(["-p", &pid.to_string(), "-o", "comm="])
                    .output();
                if let Ok(ps_out) = ps {
                    let comm = String::from_utf8_lossy(&ps_out.stdout);
                    if comm.contains("lite-server") {
                        unsafe {
                            libc::kill(pid, libc::SIGKILL);
                        }
                    }
                }
            }
        }
    }
}

async fn wait_for_server(port: u16, timeout_secs: u64) {
    let client = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{}/health", port);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);

    while tokio::time::Instant::now() < deadline {
        if let Ok(resp) = client
            .get(&url)
            .timeout(Duration::from_secs(1))
            .send()
            .await
        {
            if resp.status() == 200 {
                return;
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!("Server did not start within {} seconds", timeout_secs);
}

/// Poll until a model is ready. Returns false on timeout.
async fn wait_model_ready(base: &str, model: &str, timeout_secs: u64) -> bool {
    let client = reqwest::Client::new();
    let url = format!("{}/v2/models/{}/ready", base, model);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);

    while tokio::time::Instant::now() < deadline {
        if let Ok(resp) = client
            .get(&url)
            .timeout(Duration::from_secs(1))
            .send()
            .await
        {
            if let Ok(body) = resp.json::<Value>().await {
                if body["ready"].as_bool() == Some(true) {
                    return true;
                }
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    false
}

/// Load a model and wait until ready.
async fn load_model(base: &str, model: &str, version: &str) {
    let client = reqwest::Client::new();
    let resp = client
        .post(format!(
            "{}/v2/repository/models/{}/versions/{}/load",
            base, model, version
        ))
        .send()
        .await
        .expect("load request failed");
    assert_eq!(resp.status(), 200, "load failed: {:?}", resp.text().await);
    assert!(
        wait_model_ready(base, model, 30).await,
        "model {} did not become ready",
        model
    );
}

//
// max_requests rolling recycle must target the triggering worker only
//

/// v1 hits max_requests while v2 is the active version: the per-worker
/// rolling recycle must respawn exactly one worker of v1 (one
/// `liteserver_worker_respawns_total{reason="rolling_recycle"}` tick) and
/// leave v1's sibling worker, the whole v2 version (loaded_at unchanged),
/// and the active pointer untouched.
#[tokio::test]
async fn test_max_requests_rolling_recycle_targets_triggering_worker() {
    let model_py = r#"from lite_server import LitAPI


class ReloadAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {"output": x * 2}

    def encode_response(self, output):
        return output
"#;

    let tmp_dir =
        std::env::temp_dir().join(format!("lite-server-reloadver-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    let base_cfg =
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\n";
    for (v, cfg) in [
        (
            "1",
            format!("{}workers_per_device: 2\nmax_requests: 1\n", base_cfg),
        ),
        ("2", format!("{}workers_per_device: 1\n", base_cfg)),
    ] {
        let dir = tmp_dir.join("reload_model").join(v);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("model.py"), model_py).unwrap();
        std::fs::write(dir.join("config.yaml"), cfg).unwrap();
    }

    let port = next_test_port();
    let metrics_port = next_test_port();
    kill_stale_on_port(port);
    kill_stale_on_port(metrics_port);
    let _server = ServerGuard::start(&[
        "--port",
        &port.to_string(),
        "--metrics-port",
        &metrics_port.to_string(),
        "--model-repo",
        &tmp_dir.to_string_lossy(),
        "--no-grpc",
        "--log-level",
        "warn",
    ]);
    wait_for_server(port, 60).await;
    let base = format!("http://127.0.0.1:{}", port);
    let client = reqwest::Client::new();

    // /health: per-version entries nested under their model.
    let health_entry = |body: &Value, v: &str| {
        body["models"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["name"] == "reload_model")
            .and_then(|m| {
                m["versions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|e| e["version"] == v)
            })
            .cloned()
    };
    let get_health = || async {
        let resp = client.get(format!("{}/health", base)).send().await.unwrap();
        resp.json::<Value>().await.unwrap()
    };
    // Rolling-recycle count per version from the metrics endpoint (the
    // series is absent until the first recycle).
    let rolling_recycles = |body: &str, v: &str| -> f64 {
        let needle = format!(
            "liteserver_worker_respawns_total{{model=\"reload_model\",reason=\"rolling_recycle\",version=\"{v}\"}}"
        );
        body.lines()
            .find(|l| l.starts_with(&needle))
            .and_then(|l| l.rsplit_once(' '))
            .and_then(|(_, n)| n.parse().ok())
            .unwrap_or(0.0)
    };
    let get_metrics = || async {
        let resp = client
            .get(format!("http://127.0.0.1:{}/metrics", metrics_port))
            .send()
            .await
            .unwrap();
        resp.text().await.unwrap()
    };

    // Load both versions explicitly (default control_mode loads nothing at
    // startup). Loading v1 auto-activates it (no active version yet).
    load_model(&base, "reload_model", "1").await;
    load_model(&base, "reload_model", "2").await;

    // load_model waits on the bare /ready (active version); poll /health until
    // v2 itself reports ready.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut v2 = None;
    while tokio::time::Instant::now() < deadline {
        let body = get_health().await;
        v2 = health_entry(&body, "2").filter(|e| e["status"] == "ready");
        if v2.is_some() {
            break;
        }
        sleep(Duration::from_millis(200)).await;
    }
    let v2 = v2.expect("v2 did not become ready");
    let v2_loaded_at = v2["loaded_at"].clone();
    // Without this presence check a missing loaded_at would make the
    // poll-loop equality below pass vacuously (Null == Null).
    assert!(
        v2_loaded_at.as_u64().is_some(),
        "v2 loaded_at: {:?}",
        v2_loaded_at
    );
    let body = get_health().await;
    let v1_loaded_at = health_entry(&body, "1").expect("v1 loaded")["loaded_at"].clone();
    assert!(
        v1_loaded_at.as_u64().is_some(),
        "v1 loaded_at: {:?}",
        v1_loaded_at
    );

    // Make v2 the active version.
    let resp = client
        .post(format!(
            "{}/v2/models/reload_model/versions/2/activate",
            base
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // Hit v1's per-worker max_requests via the versioned path.
    let resp = client
        .post(format!("{}/v2/models/reload_model/versions/1/infer", base))
        .json(&json!({"input": 21}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // Poll: exactly one rolling recycle for v1 (one worker only — its
    // sibling keeps serving), none for v2, and NEITHER version is reloaded
    // (loaded_at unchanged — a rolling recycle is not a version reload).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut recycled = false;
    while tokio::time::Instant::now() < deadline {
        let body = get_health().await;
        let v2 = health_entry(&body, "2").expect("v2 must stay registered");
        assert_eq!(
            v2["status"], "ready",
            "active v2 must be untouched: {:?}",
            v2
        );
        assert_eq!(
            v2["loaded_at"], v2_loaded_at,
            "active v2 must not be reloaded"
        );
        let v1 = health_entry(&body, "1")
            .expect("v1 must stay registered — rolling recycle is not an unload");
        assert_eq!(v1["loaded_at"], v1_loaded_at, "v1 must not be reloaded");
        let m = get_metrics().await;
        assert_eq!(rolling_recycles(&m, "2"), 0.0, "v2 must not recycle");
        if rolling_recycles(&m, "1") == 1.0 {
            recycled = true;
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(
        recycled,
        "v1 did not roll a worker within 60s of hitting max_requests"
    );

    // Exactly one slot recycled, and v1 returns to ready.
    let m = get_metrics().await;
    assert_eq!(
        rolling_recycles(&m, "1"),
        1.0,
        "exactly one worker recycles for a single crossing"
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut v1_back = false;
    while tokio::time::Instant::now() < deadline {
        let body = get_health().await;
        if health_entry(&body, "1").is_some_and(|v1| v1["status"] == "ready") {
            v1_back = true;
            break;
        }
        sleep(Duration::from_millis(200)).await;
    }
    assert!(v1_back, "v1 did not return to ready after recycle");

    // The recycled standby version must not steal the active pointer.
    let resp = client
        .get(format!("{}/v2/models/reload_model/versions", base))
        .send()
        .await
        .unwrap();
    let body: Value = resp.json().await.unwrap();
    assert_eq!(
        body["active_version"], "2",
        "active must stay v2 after v1 recycle"
    );

    let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
}

/// A rolling recycle must not drop traffic: with two workers and a small
/// max_requests, a sequential burst is fully served (200s) while workers
/// recycle underneath.
#[tokio::test]
async fn should_keep_serving_during_rolling_recycle() {
    let model_py = r#"from lite_server import LitAPI


class RollingAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {"output": x * 2}

    def encode_response(self, output):
        return output
"#;

    let tmp_dir = std::env::temp_dir().join(format!("lite-server-rolling-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    let dir = tmp_dir.join("rolling_model").join("1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("model.py"), model_py).unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 2\nmax_requests: 3\n",
    )
    .unwrap();

    let port = next_test_port();
    let metrics_port = next_test_port();
    kill_stale_on_port(port);
    kill_stale_on_port(metrics_port);
    let _server = ServerGuard::start(&[
        "--port",
        &port.to_string(),
        "--metrics-port",
        &metrics_port.to_string(),
        "--model-repo",
        &tmp_dir.to_string_lossy(),
        "--no-grpc",
        "--log-level",
        "warn",
    ]);
    wait_for_server(port, 60).await;
    let base = format!("http://127.0.0.1:{}", port);
    let client = reqwest::Client::new();
    load_model(&base, "rolling_model", "1").await;

    // Sequential burst: 8 requests against two slots with max_requests=3 —
    // both slots cross their budget mid-burst.
    for i in 0..8 {
        let resp = client
            .post(format!("{}/v2/models/rolling_model/infer", base))
            .json(&json!({"input": i}))
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            200,
            "request {i} must be served during recycle"
        );
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["output"], json!(i * 2));
    }

    // At least one worker must have been replaced by a rolling recycle.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut recycled = false;
    while tokio::time::Instant::now() < deadline {
        let resp = client
            .get(format!("http://127.0.0.1:{}/metrics", metrics_port))
            .send()
            .await
            .unwrap();
        let body = resp.text().await.unwrap();
        let count = body.lines()
            .find(|l| l.starts_with(
                "liteserver_worker_respawns_total{model=\"rolling_model\",reason=\"rolling_recycle\",version=\"1\"}"
            ))
            .and_then(|l| l.rsplit_once(' '))
            .and_then(|(_, n)| n.parse::<f64>().ok())
            .unwrap_or(0.0);
        if count >= 1.0 {
            recycled = true;
            break;
        }
        sleep(Duration::from_millis(200)).await;
    }
    assert!(
        recycled,
        "at least one worker must be recycled during the burst"
    );

    let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
}

/// Regression: with the status coordinator running (health_check_interval
/// > 0), a rolling recycle must NEVER flip the version to Degraded — every
/// request during the recycle window is served (200), because the recycle
/// claims the slot without ejecting it. setup() sleeps 2s so the recycle
/// window spans many coordinator (0.2s) ticks; a 0.5s predict keeps several
/// request admissions inside that window.
#[tokio::test]
async fn should_stay_ready_during_rolling_recycle_with_health_checks() {
    let model_py = r#"import time
from lite_server import LitAPI


class ReadyAPI(LitAPI):
    def setup(self, device):
        time.sleep(2)

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        time.sleep(0.5)
        return {"output": x * 2}

    def encode_response(self, output):
        return output
"#;

    let tmp_dir = std::env::temp_dir().join(format!("lite-server-ready-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    let dir = tmp_dir.join("ready_model").join("1");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("model.py"), model_py).unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 2\nmax_requests: 3\nhealth_check_interval: 0.2\n",
    )
    .unwrap();

    let port = next_test_port();
    let metrics_port = next_test_port();
    kill_stale_on_port(port);
    kill_stale_on_port(metrics_port);
    let _server = ServerGuard::start(&[
        "--port",
        &port.to_string(),
        "--metrics-port",
        &metrics_port.to_string(),
        "--model-repo",
        &tmp_dir.to_string_lossy(),
        "--no-grpc",
        "--log-level",
        "warn",
    ]);
    wait_for_server(port, 60).await;
    let base = format!("http://127.0.0.1:{}", port);
    let client = reqwest::Client::new();
    load_model(&base, "ready_model", "1").await;

    // Sequential burst: 8 slow requests (≈4s) against two slots with
    // max_requests=3 — both slots cross their budget mid-burst, and the
    // 0.2s coordinator ticks many times inside each recycle window.
    for i in 0..8 {
        let resp = client
            .post(format!("{}/v2/models/ready_model/infer", base))
            .json(&json!({"input": i}))
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            200,
            "request {i} must be served: a rolling recycle must not degrade the version"
        );
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["output"], json!(i * 2));
    }

    // Sanity: the burst really did trigger at least one rolling recycle.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut recycled = false;
    while tokio::time::Instant::now() < deadline {
        let resp = client
            .get(format!("http://127.0.0.1:{}/metrics", metrics_port))
            .send()
            .await
            .unwrap();
        let body = resp.text().await.unwrap();
        let count = body.lines()
            .find(|l| l.starts_with(
                "liteserver_worker_respawns_total{model=\"ready_model\",reason=\"rolling_recycle\",version=\"1\"}"
            ))
            .and_then(|l| l.rsplit_once(' '))
            .and_then(|(_, n)| n.parse::<f64>().ok())
            .unwrap_or(0.0);
        if count >= 1.0 {
            recycled = true;
            break;
        }
        sleep(Duration::from_millis(200)).await;
    }
    assert!(recycled, "the burst must have triggered a rolling recycle");

    let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
}

/// Regression (path a): the old worker dies on its own after the recycle
/// was claimed but before the respawn runs. The graceful respawn must NOT
/// queue a stop for the dead peer — ZMQ PAIR would replay it to the
/// replacement on reconnect and kill it silently.
///
/// The kill window is created deterministically WITHOUT in-flight tricks
/// (a worker slot executes batches serially, so a quick request can never
/// cross the budget while a slow one is still in flight): the respawn
/// listener is serial and global — a blocker model's slow-starting recycle
/// (8s setup) occupies it while replay_model's recycle signal sits queued,
/// leaving ample time to SIGKILL the already-claimed worker.
#[tokio::test]
async fn should_not_replay_stop_to_replacement_when_old_worker_dies_mid_recycle() {
    let blocker_py = r#"import time
from lite_server import LitAPI


class BlockerAPI(LitAPI):
    def setup(self, device):
        time.sleep(8)

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {"output": x}

    def encode_response(self, output):
        return output
"#;
    let replay_py = r#"from lite_server import LitAPI


class ReplayAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {"output": x}

    def encode_response(self, output):
        return output
"#;

    let tmp_dir = std::env::temp_dir().join(format!("lite-server-replay-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    let blocker_dir = tmp_dir.join("blocker_model").join("1");
    let replay_dir = tmp_dir.join("replay_model").join("1");
    std::fs::create_dir_all(&blocker_dir).unwrap();
    std::fs::create_dir_all(&replay_dir).unwrap();
    std::fs::write(blocker_dir.join("model.py"), blocker_py).unwrap();
    std::fs::write(
        blocker_dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\nmax_requests: 1\n",
    )
    .unwrap();
    std::fs::write(replay_dir.join("model.py"), replay_py).unwrap();
    std::fs::write(
        replay_dir.join("config.yaml"),
        "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 2\nmax_requests: 1\n",
    )
    .unwrap();

    let port = next_test_port();
    kill_stale_on_port(port);
    // Clean leftover workers from a previous failed run — replay_model's
    // worker 0 is found by pgrep below, and a stale match would be killed
    // instead of the real one.
    let _ = std::process::Command::new("pkill")
        .args([
            "-9",
            "-f",
            "lite_server.worker.inference --model-name replay_model",
        ])
        .status();
    let _server = ServerGuard::start(&[
        "--port",
        &port.to_string(),
        "--model-repo",
        &tmp_dir.to_string_lossy(),
        "--no-grpc",
        "--log-level",
        "warn",
    ]);
    // 60s: dedicated-server startup is the suite's bottleneck under full
    // parallel load (30s proved flaky there).
    wait_for_server(port, 60).await;
    let base = format!("http://127.0.0.1:{}", port);
    let client = reqwest::Client::new();
    load_model(&base, "blocker_model", "1").await;
    load_model(&base, "replay_model", "1").await;

    // replay_model's worker 0 python process, found by its command line
    // (unique to this test's model name; /health exposes no pids).
    let worker_pid = || {
        let out = std::process::Command::new("pgrep")
            .args([
                "-f",
                "lite_server.worker.inference --model-name replay_model .* --worker-id 0 ",
            ])
            .output()
            .expect("pgrep runs");
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter_map(|l| l.trim().parse::<u32>().ok())
            .next()
    };
    let infer = |model: &str, pin_worker0: bool| {
        let client = client.clone();
        let base = base.clone();
        let model = model.to_string();
        async move {
            let mut req = client
                .post(format!("{}/v2/models/{}/infer", base, model))
                .timeout(Duration::from_secs(30))
                .json(&json!({"input": 1}));
            if pin_worker0 {
                req = req.header("x-lite-worker-id", "0");
            }
            req.send().await.map(|r| r.status().as_u16())
        }
    };

    // 1. Occupy the serial respawn listener: blocker_model crosses its
    //    budget and its replacement takes ~8s to start.
    let status = infer("blocker_model", false)
        .await
        .expect("blocker answered");
    assert_eq!(status, 200);

    // 2. replay_model slot 0 crosses its budget; its recycle signal queues
    //    behind blocker_model's respawn.
    let status = infer("replay_model", true).await.expect("replay answered");
    assert_eq!(status, 200, "the crossing request itself is served");

    // 3. Kill the claimed worker while its recycle signal is still queued
    // (path a: the old worker dies on its own before the respawn).
    let old_pid = worker_pid().expect("replay_model worker 0 python process found");
    let killed = std::process::Command::new("kill")
        .args(["-9", &old_pid.to_string()])
        .status()
        .map(|s| s.success())
        .unwrap_or(false);
    assert!(killed, "must SIGKILL the claimed worker 0 (pid {old_pid})");

    // 4. The replacement must come up with a fresh pid (only after the
    //    listener finishes blocker_model's ~8s respawn)…
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut new_pid = None;
    while tokio::time::Instant::now() < deadline {
        match worker_pid() {
            Some(pid) if pid != old_pid => {
                new_pid = Some(pid);
                break;
            }
            _ => sleep(Duration::from_millis(200)).await,
        }
    }
    let new_pid = new_pid.expect("replacement worker 0 came up");

    // …and it must SURVIVE: a replayed stop would kill it within seconds of
    // its connect. Observe well past the startup window, then serve slot 0.
    sleep(Duration::from_secs(5)).await;
    assert_eq!(
        worker_pid(),
        Some(new_pid),
        "replacement must not be killed by a replayed stale stop"
    );
    let status = infer("replay_model", true).await.expect("slot 0 answered");
    assert_eq!(status, 200, "the recycled slot serves its replacement");

    let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
}

//
// max_loaded_versions LRU eviction
//

/// With max_loaded_versions=2 and v1 active, loading a third version must
/// evict the least-recently-used non-active version (v2) while the active
/// version stays untouched.
#[tokio::test]
async fn test_max_loaded_versions_lru_eviction() {
    let model_py = r#"from lite_server import LitAPI


class LruAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {"output": x * 2}

    def encode_response(self, output):
        return output
"#;

    let tmp_dir = std::env::temp_dir().join(format!("lite-server-lru-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    let cfg = "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n";
    for v in ["1", "2", "3"] {
        let dir = tmp_dir.join("lru_model").join(v);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("model.py"), model_py).unwrap();
        std::fs::write(dir.join("config.yaml"), cfg).unwrap();
    }
    let port = next_test_port();
    let server_yaml = tmp_dir.join("server.yaml");
    std::fs::write(
        &server_yaml,
        format!(
            "server:\n  host: 0.0.0.0\n  http_port: {}\n  grpc_port: 18991\n  metrics_port: 18992\n  log_level: warn\nmetrics:\n  enabled: false\ngrpc:\n  enabled: false\nmodel_repository:\n  path: {}\norchestration:\n  control_mode: explicit\n  models:\n    - name: lru_model\n      load_policy: explicit\n      max_loaded_versions: 2\n",
            port,
            tmp_dir.to_string_lossy()
        ),
    )
    .unwrap();

    kill_stale_on_port(port);
    let _server = ServerGuard::start(&["--config", &server_yaml.to_string_lossy()]);
    wait_for_server(port, 60).await;
    let base = format!("http://127.0.0.1:{}", port);
    let client = reqwest::Client::new();

    let health_versions = |body: &Value| -> Vec<String> {
        body["models"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|m| m["name"] == "lru_model")
            .flat_map(|m| {
                m["versions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|e| e["version"].as_str().unwrap().to_string())
                    .collect::<Vec<_>>()
            })
            .collect()
    };

    // v1 loads first and becomes active (no active version yet); v2 loads
    // next without taking over active.
    load_model(&base, "lru_model", "1").await;
    load_model(&base, "lru_model", "2").await;

    // Loading v3 exceeds max_loaded_versions=2 → v2 (the only non-active
    // version) is evicted; active v1 must survive.
    load_model(&base, "lru_model", "3").await;

    let resp = client.get(format!("{}/health", base)).send().await.unwrap();
    let body: Value = resp.json().await.unwrap();
    let mut versions = health_versions(&body);
    versions.sort();
    assert_eq!(
        versions,
        vec!["1".to_string(), "3".to_string()],
        "v2 must be evicted, active v1 and new v3 remain: {:?}",
        body["models"]
    );

    // Active v1 still serves.
    let resp = client
        .post(format!("{}/v2/models/lru_model/infer", base))
        .json(&json!({"input": 21}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["output"], 42);

    let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
}

//
// control_mode: auto — model poller
//

const POLL_MODEL_PY: &str = r#"from lite_server import LitAPI


class PollAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {"output": x * 2}

    def encode_response(self, output):
        return output
"#;

const POLL_MODEL_CFG: &str =
    "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n";

fn write_poll_model_version(repo: &std::path::Path, version: &str) {
    let dir = repo.join("poll_model").join(version);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("model.py"), POLL_MODEL_PY).unwrap();
    std::fs::write(dir.join("config.yaml"), POLL_MODEL_CFG).unwrap();
}

fn write_auto_poll_server_yaml(
    tmp_dir: &std::path::Path,
    port: u16,
    grpc_port: u16,
    metrics_port: u16,
) -> std::path::PathBuf {
    let server_yaml = tmp_dir.join("server.yaml");
    std::fs::write(
        &server_yaml,
        format!(
            "server:\n  host: 0.0.0.0\n  http_port: {}\n  grpc_port: {}\n  metrics_port: {}\n  log_level: warn\nmetrics:\n  enabled: false\ngrpc:\n  enabled: false\nmodel_repository:\n  path: {}\norchestration:\n  control_mode: auto\n  poll_interval: 1\n  load_models:\n    - poll_model\n",
            port,
            grpc_port,
            metrics_port,
            tmp_dir.to_string_lossy()
        ),
    )
    .unwrap();
    server_yaml
}

/// Auto-mode server.yaml with a per-model strategy entry. Unlike
/// `write_auto_poll_server_yaml` (no strategy → legacy load-all default),
/// this exercises the documented load_policy paths under reconcile.
fn write_auto_poll_strategy_yaml(
    tmp_dir: &std::path::Path,
    port: u16,
    grpc_port: u16,
    metrics_port: u16,
    load_policy: &str,
    versions_to_load: &[&str],
) -> std::path::PathBuf {
    let versions_yaml = versions_to_load
        .iter()
        .map(|v| format!("\"{}\"", v))
        .collect::<Vec<_>>()
        .join(", ");
    let server_yaml = tmp_dir.join("server.yaml");
    std::fs::write(
        &server_yaml,
        format!(
            "server:\n  host: 0.0.0.0\n  http_port: {}\n  grpc_port: {}\n  metrics_port: {}\n  log_level: warn\nmetrics:\n  enabled: false\ngrpc:\n  enabled: false\nmodel_repository:\n  path: {}\norchestration:\n  control_mode: auto\n  poll_interval: 1\n  load_models:\n    - poll_model\n  models:\n    - name: poll_model\n      load_policy: {}\n      versions_to_load: [{}]\n",
            port,
            grpc_port,
            metrics_port,
            tmp_dir.to_string_lossy(),
            load_policy,
            versions_yaml
        ),
    )
    .unwrap();
    server_yaml
}

/// Versions of poll_model listed in a /health response body.
fn poll_model_versions(body: &Value) -> Vec<String> {
    body["models"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["name"] == "poll_model")
        .flat_map(|m| {
            m["versions"]
                .as_array()
                .unwrap()
                .iter()
                .map(|e| e["version"].as_str().unwrap().to_string())
                .collect::<Vec<_>>()
        })
        .collect()
}

/// control_mode=auto: a version directory created after startup is
/// discovered by the poller and loaded without any API call.
#[tokio::test]
async fn test_auto_poll_discovers_new_version() {
    let tmp_dir =
        std::env::temp_dir().join(format!("lite-server-autopoll-disc-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    write_poll_model_version(&tmp_dir, "1");

    let port = next_test_port();
    let server_yaml = write_auto_poll_server_yaml(&tmp_dir, port, 18111, 18112);
    kill_stale_on_port(port);
    let _server = ServerGuard::start(&["--config", &server_yaml.to_string_lossy()]);
    wait_for_server(port, 60).await;
    let base = format!("http://127.0.0.1:{}", port);
    let client = reqwest::Client::new();

    // v1 is loaded at startup (initial reconcile).
    assert!(
        wait_model_ready(&base, "poll_model", 30).await,
        "v1 did not become ready at startup"
    );

    // Create v2 after startup; the poller must discover and load it.
    write_poll_model_version(&tmp_dir, "2");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut found = false;
    while tokio::time::Instant::now() < deadline {
        if let Ok(resp) = client.get(format!("{}/health", base)).send().await {
            let body: Value = resp.json().await.unwrap();
            if poll_model_versions(&body).iter().any(|v| v == "2") {
                found = true;
                break;
            }
        }
        sleep(Duration::from_millis(500)).await;
    }
    assert!(found, "poller did not discover and load v2 within 30s");

    let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
}

/// control_mode=auto: a version directory removed from disk is unloaded by
/// the poller (declarative semantics — disk state is the source of truth).
#[tokio::test]
async fn test_auto_poll_unloads_removed_version() {
    let tmp_dir = std::env::temp_dir().join(format!(
        "lite-server-autopoll-unload-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    write_poll_model_version(&tmp_dir, "1");
    write_poll_model_version(&tmp_dir, "2");

    let port = next_test_port();
    let server_yaml = write_auto_poll_server_yaml(&tmp_dir, port, 18113, 18114);
    kill_stale_on_port(port);
    let _server = ServerGuard::start(&["--config", &server_yaml.to_string_lossy()]);
    wait_for_server(port, 60).await;
    let base = format!("http://127.0.0.1:{}", port);
    let client = reqwest::Client::new();

    // Both versions load at startup (no strategy → all disk versions).
    assert!(
        wait_model_ready(&base, "poll_model", 30).await,
        "startup versions did not become ready"
    );
    let resp = client.get(format!("{}/health", base)).send().await.unwrap();
    let body: Value = resp.json().await.unwrap();
    assert_eq!(
        poll_model_versions(&body).len(),
        2,
        "both versions should be loaded at startup: {:?}",
        body["models"]
    );

    // Remove v2 from disk; the poller must unload it.
    std::fs::remove_dir_all(tmp_dir.join("poll_model").join("2")).unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut removed = false;
    while tokio::time::Instant::now() < deadline {
        if let Ok(resp) = client.get(format!("{}/health", base)).send().await {
            let body: Value = resp.json().await.unwrap();
            let versions = poll_model_versions(&body);
            if versions.len() == 1 && versions[0] == "1" {
                removed = true;
                break;
            }
        }
        sleep(Duration::from_millis(500)).await;
    }
    assert!(removed, "poller did not unload removed v2 within 30s");

    let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
}

/// control_mode=auto + load_policy=latest: when a newer version directory
/// appears, reconcile loads it AND unloads the superseded version (the
/// target set is the single latest version).
#[tokio::test]
async fn test_auto_poll_latest_unloads_superseded_version() {
    let tmp_dir = std::env::temp_dir().join(format!(
        "lite-server-autopoll-latest-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    write_poll_model_version(&tmp_dir, "1");

    let port = next_test_port();
    let server_yaml = write_auto_poll_strategy_yaml(&tmp_dir, port, 18115, 18116, "latest", &[]);
    kill_stale_on_port(port);
    let _server = ServerGuard::start(&["--config", &server_yaml.to_string_lossy()]);
    wait_for_server(port, 60).await;
    let base = format!("http://127.0.0.1:{}", port);
    let client = reqwest::Client::new();

    // v1 is the latest on disk at startup.
    assert!(
        wait_model_ready(&base, "poll_model", 30).await,
        "v1 did not become ready at startup"
    );

    // A newer version appears; reconcile must load v2 and unload v1.
    write_poll_model_version(&tmp_dir, "2");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut swapped = false;
    while tokio::time::Instant::now() < deadline {
        if let Ok(resp) = client.get(format!("{}/health", base)).send().await {
            let body: Value = resp.json().await.unwrap();
            if poll_model_versions(&body) == vec!["2".to_string()] {
                swapped = true;
                break;
            }
        }
        sleep(Duration::from_millis(500)).await;
    }
    assert!(
        swapped,
        "latest policy did not swap to v2 (load v2 + unload v1) within 30s"
    );

    let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
}

/// control_mode=auto + load_policy=explicit: a version directory that is not
/// in versions_to_load must NOT be loaded, no matter how many poll ticks pass.
#[tokio::test]
async fn test_auto_poll_explicit_ignores_unlisted_version() {
    let tmp_dir =
        std::env::temp_dir().join(format!("lite-server-autopoll-expl-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    write_poll_model_version(&tmp_dir, "1");

    let port = next_test_port();
    let server_yaml =
        write_auto_poll_strategy_yaml(&tmp_dir, port, 18117, 18118, "explicit", &["1"]);
    kill_stale_on_port(port);
    let _server = ServerGuard::start(&["--config", &server_yaml.to_string_lossy()]);
    wait_for_server(port, 60).await;
    let base = format!("http://127.0.0.1:{}", port);
    let client = reqwest::Client::new();

    assert!(
        wait_model_ready(&base, "poll_model", 30).await,
        "v1 did not become ready at startup"
    );

    // v2 is not in versions_to_load; it must stay unloaded across several
    // poll ticks (poll_interval = 1s).
    write_poll_model_version(&tmp_dir, "2");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        let resp = client.get(format!("{}/health", base)).send().await.unwrap();
        let body: Value = resp.json().await.unwrap();
        assert_eq!(
            poll_model_versions(&body),
            vec!["1".to_string()],
            "explicit policy must not load unlisted v2: {:?}",
            body["models"]
        );
        sleep(Duration::from_millis(500)).await;
    }

    let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
}

//
// Weighted / canary routing
//

/// Two versions of canary_model — v1 computes x*2, v2 computes x*3, so
/// responses identify the serving version (weights / canary pin).
fn write_canary_model_repo(tmp_dir: &std::path::Path) {
    let model_py = |factor: i32| {
        format!(
            r#"from lite_server import LitAPI


class CanaryAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request.get("input", 0)

    def predict(self, x):
        return {{"output": x * {}}}

    def encode_response(self, output):
        return output
"#,
            factor
        )
    };

    let _ = std::fs::remove_dir_all(tmp_dir);
    let cfg = "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n";
    for (v, factor) in [("1", 2), ("2", 3)] {
        let dir = tmp_dir.join("canary_model").join(v);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("model.py"), model_py(factor)).unwrap();
        std::fs::write(dir.join("config.yaml"), cfg).unwrap();
    }
}

/// Weights drive bare-request distribution; x-lite-version pins explicitly
/// (requires `features.canary_override: true`); activate is a hard
/// cutover.
#[tokio::test]
async fn test_weighted_routing_canary() {
    let tmp_dir = std::env::temp_dir().join(format!("lite-server-canary-{}", std::process::id()));
    write_canary_model_repo(&tmp_dir);

    let port = next_test_port();
    kill_stale_on_port(port);
    let cfg_dir =
        std::env::temp_dir().join(format!("lite-server-canary-cfg-{}", std::process::id()));
    std::fs::create_dir_all(&cfg_dir).unwrap();
    let server_yaml = cfg_dir.join("server.yaml");
    std::fs::write(
        &server_yaml,
        format!(
            "server:\n  host: 127.0.0.1\n  http_port: {}\n  log_level: warn\nmetrics:\n  enabled: false\ngrpc:\n  enabled: false\nmodel_repository:\n  path: {}\nfeatures:\n  canary_override: true\n",
            port,
            tmp_dir.to_string_lossy()
        ),
    )
    .unwrap();
    let _server = ServerGuard::start(&["--config", &server_yaml.to_string_lossy()]);
    wait_for_server(port, 60).await;
    let base = format!("http://127.0.0.1:{}", port);
    let client = reqwest::Client::new();

    load_model(&base, "canary_model", "1").await;
    load_model(&base, "canary_model", "2").await;

    let infer_output = |headers: &[(&str, &str)]| {
        let base = base.clone();
        let client = client.clone();
        let headers: Vec<(String, String)> = headers
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        async move {
            let mut req = client
                .post(format!("{}/v2/models/canary_model/infer", base))
                .json(&json!({"input": 1}));
            for (k, v) in headers {
                req = req.header(k, v);
            }
            let resp = req.send().await.unwrap();
            assert_eq!(resp.status(), 200);
            resp.json::<Value>().await.unwrap()["output"]
                .as_i64()
                .unwrap()
        }
    };
    let put_weights = |body: &str| {
        let base = base.clone();
        let client = client.clone();
        let body = body.to_string();
        async move {
            let resp = client
                .put(format!("{}/v2/models/canary_model/routing", base))
                .header("content-type", "application/json")
                .body(body)
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 200);
        }
    };

    // 100/0: all traffic to v1.
    put_weights(r#"{"weights":{"1":100,"2":0}}"#).await;
    for _ in 0..20 {
        assert_eq!(infer_output(&[]).await, 2, "100/0 must serve only v1");
    }

    // 90/10: roughly proportional split (n=100, expect ~10 v2, wide bounds).
    put_weights(r#"{"weights":{"1":90,"2":10}}"#).await;
    let mut v2_count = 0;
    for _ in 0..100 {
        if infer_output(&[]).await == 3 {
            v2_count += 1;
        }
    }
    assert!(
        (2..=25).contains(&v2_count),
        "v2 served {} / 100, expected ~10",
        v2_count
    );

    // Header pin beats weights: 0/100 with x-lite-version: 1 → v1.
    put_weights(r#"{"weights":{"2":100}}"#).await;
    assert_eq!(infer_output(&[]).await, 3, "100% v2 after zeroing v1");
    assert_eq!(
        infer_output(&[("x-lite-version", "1")]).await,
        2,
        "x-lite-version header must pin to v1"
    );

    // activate(v1) is a hard cutover: weights become 100/0.
    let resp = client
        .post(format!(
            "{}/v2/models/canary_model/versions/1/activate",
            base
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    for _ in 0..20 {
        assert_eq!(
            infer_output(&[]).await,
            2,
            "activate must hard-switch to v1"
        );
    }

    let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
}

/// Streaming variant of the canary fixture — v1 yields token "one", v2 yields
/// token "two", so the first SSE frame identifies the serving version.
fn write_canary_stream_model_repo(tmp_dir: &std::path::Path) {
    let model_py = |token: &str| {
        format!(
            r#"from lite_server import LitAPI


class CanaryStreamAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request

    async def stream_predict(self, request, ctx):
        yield {{"token": "{token}"}}
"#,
            token = token
        )
    };

    let _ = std::fs::remove_dir_all(tmp_dir);
    let cfg = "max_batch_size: 1\nbatch_timeout: 0.0\nstream: true\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n";
    for (v, token) in [("1", "one"), ("2", "two")] {
        let dir = tmp_dir.join("canary_stream_model").join(v);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("model.py"), model_py(token)).unwrap();
        std::fs::write(dir.join("config.yaml"), cfg).unwrap();
    }
}

/// Weighted routing applies to bare streaming URLs too — SSE/WS/h2 bidi
/// share `resolve_version` with unary (explicit version > pin > weighted >
/// active). `test_weighted_routing_canary` only covers /infer; this closes
/// the SSE gap (weighted split + pin + versioned-path skip).
#[tokio::test]
async fn test_weighted_routing_canary_sse() {
    let tmp_dir =
        std::env::temp_dir().join(format!("lite-server-canary-sse-{}", std::process::id()));
    write_canary_stream_model_repo(&tmp_dir);

    let port = next_test_port();
    kill_stale_on_port(port);
    let cfg_dir =
        std::env::temp_dir().join(format!("lite-server-canary-sse-cfg-{}", std::process::id()));
    std::fs::create_dir_all(&cfg_dir).unwrap();
    let server_yaml = cfg_dir.join("server.yaml");
    std::fs::write(
        &server_yaml,
        format!(
            "server:\n  host: 127.0.0.1\n  http_port: {}\n  log_level: warn\nmetrics:\n  enabled: false\ngrpc:\n  enabled: false\nmodel_repository:\n  path: {}\nfeatures:\n  canary_override: true\n",
            port,
            tmp_dir.to_string_lossy()
        ),
    )
    .unwrap();
    let _server = ServerGuard::start(&["--config", &server_yaml.to_string_lossy()]);
    wait_for_server(port, 60).await;
    let base = format!("http://127.0.0.1:{}", port);
    let client = reqwest::Client::new();

    load_model(&base, "canary_stream_model", "1").await;
    load_model(&base, "canary_stream_model", "2").await;

    // One bare /events request; the worker yields a single token then [DONE],
    // so the SSE body closes quickly. Returns 1/2 per the served version.
    let sse_version = |headers: &[(&str, &str)]| {
        let base = base.clone();
        let client = client.clone();
        let headers: Vec<(String, String)> = headers
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        async move {
            let mut req = client
                .post(format!("{}/v2/models/canary_stream_model/events", base))
                .json(&json!({"input": 1}));
            for (k, v) in headers {
                req = req.header(k, v);
            }
            let resp = req.send().await.unwrap();
            assert_eq!(resp.status(), 200);
            let body = tokio::time::timeout(Duration::from_secs(15), resp.text())
                .await
                .expect("SSE body did not close within 15s")
                .unwrap();
            if body.contains(r#""token":"one""#) {
                1
            } else if body.contains(r#""token":"two""#) {
                2
            } else {
                panic!("unexpected SSE body: {body}");
            }
        }
    };
    let put_weights = |body: &str| {
        let base = base.clone();
        let client = client.clone();
        let body = body.to_string();
        async move {
            let resp = client
                .put(format!("{}/v2/models/canary_stream_model/routing", base))
                .header("content-type", "application/json")
                .body(body)
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 200);
        }
    };

    // 100/0: all traffic to v1.
    put_weights(r#"{"weights":{"1":100,"2":0}}"#).await;
    for _ in 0..20 {
        assert_eq!(sse_version(&[]).await, 1, "100/0 must serve only v1");
    }

    // 90/10: roughly proportional split (n=100, expect ~10 v2, wide bounds).
    put_weights(r#"{"weights":{"1":90,"2":10}}"#).await;
    let mut v2_count = 0;
    for _ in 0..100 {
        if sse_version(&[]).await == 2 {
            v2_count += 1;
        }
    }
    assert!(
        (2..=25).contains(&v2_count),
        "v2 served {} / 100, expected ~10",
        v2_count
    );

    // Header pin beats weights: 0/100 with x-lite-version: 1 → v1.
    put_weights(r#"{"weights":{"2":100}}"#).await;
    assert_eq!(sse_version(&[]).await, 2, "100% v2 after zeroing v1");
    assert_eq!(
        sse_version(&[("x-lite-version", "1")]).await,
        1,
        "x-lite-version header must pin to v1"
    );

    // Versioned URL skips pin and weights: /versions/1/events under 0/100.
    let resp = client
        .post(format!(
            "{base}/v2/models/canary_stream_model/versions/1/events"
        ))
        .json(&json!({"input": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = tokio::time::timeout(Duration::from_secs(15), resp.text())
        .await
        .expect("SSE body did not close within 15s")
        .unwrap();
    assert!(
        body.contains(r#""token":"one""#),
        "versioned path must serve the explicit v1: {body}"
    );

    let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
}

/// Bidi variant of the canary fixture — v1's `on_chunk` returns token "one",
/// v2 returns token "two", so the echo frame identifies the serving version.
fn write_canary_bidi_model_repo(tmp_dir: &std::path::Path) {
    let model_py = |token: &str| {
        format!(
            r#"from lite_server import LitAPI


class BidiHandler:
    def on_open(self, initial_data):
        return {{"opened": True}}

    def on_chunk(self, chunk):
        return {{"token": "{token}"}}

    def on_close(self):
        pass


class CanaryBidiAPI(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request):
        return request

    def predict(self, x):
        return {{"output": x}}

    def encode_response(self, output):
        return output

    def bidi_stream(self):
        return BidiHandler()
"#,
            token = token
        )
    };

    let _ = std::fs::remove_dir_all(tmp_dir);
    let cfg = "max_batch_size: 1\nbatch_timeout: 0.0\nstream: false\naccelerator: cpu\ndevices: 1\nworkers_per_device: 1\n";
    for (v, token) in [("1", "one"), ("2", "two")] {
        let dir = tmp_dir.join("canary_bidi_model").join(v);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("model.py"), model_py(token)).unwrap();
        std::fs::write(dir.join("config.yaml"), cfg).unwrap();
    }
}

/// Weighted routing applies to bare h2 bidi URLs too — h2 bidi shares
/// `resolve_version` with SSE/WS/unary (bidi.rs). This closes the last
/// transport gap: weighted split + pin + versioned-path skip, over real h2
/// full-duplex sessions (harness = test_h2_bidi_prior_knowledge_full_duplex).
#[tokio::test]
async fn test_weighted_routing_canary_h2_bidi() {
    use lite_server::proto::liteserver as pb;
    use lite_server::streaming::lpm;

    let tmp_dir =
        std::env::temp_dir().join(format!("lite-server-canary-bidi-{}", std::process::id()));
    write_canary_bidi_model_repo(&tmp_dir);

    let port = next_test_port();
    kill_stale_on_port(port);
    let cfg_dir = std::env::temp_dir().join(format!(
        "lite-server-canary-bidi-cfg-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&cfg_dir).unwrap();
    let server_yaml = cfg_dir.join("server.yaml");
    std::fs::write(
        &server_yaml,
        format!(
            "server:\n  host: 127.0.0.1\n  http_port: {}\n  log_level: warn\nmetrics:\n  enabled: false\ngrpc:\n  enabled: false\nmodel_repository:\n  path: {}\nfeatures:\n  canary_override: true\n",
            port,
            tmp_dir.to_string_lossy()
        ),
    )
    .unwrap();
    let _server = ServerGuard::start(&["--config", &server_yaml.to_string_lossy()]);
    wait_for_server(port, 60).await;
    let base = format!("http://127.0.0.1:{}", port);
    let client = reqwest::Client::builder()
        .http2_prior_knowledge()
        .build()
        .unwrap();

    load_model(&base, "canary_bidi_model", "1").await;
    load_model(&base, "canary_bidi_model", "2").await;

    // One full-duplex h2 bidi session: Open → on_open frame → Data chunk →
    // echo frame (token identifies the served version) → Close → terminal
    // Close frame. Returns 1/2 per the served version.
    let bidi_version = |path: String, headers: &[(&str, &str)]| {
        let base = base.clone();
        let client = client.clone();
        let headers: Vec<(String, String)> = headers
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        async move {
            async fn read_frame(
                stream: &mut (impl futures::Stream<Item = Result<bytes::Bytes, reqwest::Error>> + Unpin),
                buf: &mut bytes::BytesMut,
            ) -> pb::BidiChunk {
                use futures::StreamExt;
                let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
                loop {
                    if let Ok(Some(c)) = lpm::try_decode_frame(buf) {
                        return c;
                    }
                    let next = tokio::time::timeout_at(deadline, stream.next())
                        .await
                        .expect("timed out waiting for LPM frame")
                        .expect("response stream ended before frame");
                    buf.extend_from_slice(&next.expect("response stream error"));
                }
            }

            let (body_tx, body_rx) =
                tokio::sync::mpsc::channel::<Result<bytes::Bytes, std::io::Error>>(8);
            let body_rx = std::sync::Arc::new(std::sync::Mutex::new(body_rx));
            let body_stream =
                futures::stream::poll_fn(move |cx| body_rx.lock().unwrap().poll_recv(cx));
            // Full-duplex bootstrap: the server awaits the first LPM frame
            // before committing the 200 — queue BidiOpen up front.
            body_tx
                .send(Ok(lpm::encode_frame(&pb::BidiChunk {
                    stream_id: String::new(),
                    payload: Some(pb::bidi_chunk::Payload::Open(pb::BidiOpen {
                        initial_data: bytes::Bytes::from_static(b"{}"),
                        ..Default::default()
                    })),
                })))
                .await
                .unwrap();
            let mut req = client
                .post(format!("{base}{path}"))
                .header("content-type", "application/x-lite-bidi")
                .body(reqwest::Body::wrap_stream(body_stream));
            for (k, v) in headers {
                req = req.header(k, v);
            }
            let resp = req.send().await.unwrap();
            assert_eq!(resp.status(), 200, "h2 bidi must accept the session");

            let mut resp_stream = resp.bytes_stream();
            let mut buf = bytes::BytesMut::new();

            // 1. The queued Open → on_open Data frame.
            let f = read_frame(&mut resp_stream, &mut buf).await;
            assert!(
                matches!(f.payload, Some(pb::bidi_chunk::Payload::Data(_))),
                "expected on_open Data frame, got {:?}",
                f.payload
            );

            // 2. Data sent mid-stream → echo Data frame carrying the token.
            body_tx
                .send(Ok(lpm::encode_frame(&pb::BidiChunk {
                    stream_id: String::new(),
                    payload: Some(pb::bidi_chunk::Payload::Data(pb::BidiData {
                        data: bytes::Bytes::from_static(br#"{"chunk": 1}"#),
                    })),
                })))
                .await
                .unwrap();
            let f = read_frame(&mut resp_stream, &mut buf).await;
            let served = match f.payload {
                Some(pb::bidi_chunk::Payload::Data(d)) => {
                    let body = String::from_utf8_lossy(&d.data);
                    if body.contains(r#""token":"one""#) {
                        1
                    } else if body.contains(r#""token":"two""#) {
                        2
                    } else {
                        panic!("unexpected echo frame: {body}");
                    }
                }
                other => panic!("expected echo Data frame, got {other:?}"),
            };

            // 3. Close → terminal Close frame.
            body_tx
                .send(Ok(lpm::encode_frame(&pb::BidiChunk {
                    stream_id: String::new(),
                    payload: Some(pb::bidi_chunk::Payload::Close(pb::BidiClose {})),
                })))
                .await
                .unwrap();
            let f = read_frame(&mut resp_stream, &mut buf).await;
            assert!(
                matches!(f.payload, Some(pb::bidi_chunk::Payload::Close(_))),
                "expected terminal Close frame, got {:?}",
                f.payload
            );
            served
        }
    };
    let put_weights = |body: &str| {
        let base = base.clone();
        let client = reqwest::Client::new();
        let body = body.to_string();
        async move {
            let resp = client
                .put(format!("{}/v2/models/canary_bidi_model/routing", base))
                .header("content-type", "application/json")
                .body(body)
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 200);
        }
    };
    let bare = "/v2/models/canary_bidi_model/bidi".to_string();

    // 100/0: all traffic to v1.
    put_weights(r#"{"weights":{"1":100,"2":0}}"#).await;
    for _ in 0..20 {
        assert_eq!(
            bidi_version(bare.clone(), &[]).await,
            1,
            "100/0 must serve only v1"
        );
    }

    // 90/10: roughly proportional split (n=100, expect ~10 v2, wide bounds).
    put_weights(r#"{"weights":{"1":90,"2":10}}"#).await;
    let mut v2_count = 0;
    for _ in 0..100 {
        if bidi_version(bare.clone(), &[]).await == 2 {
            v2_count += 1;
        }
    }
    assert!(
        (2..=25).contains(&v2_count),
        "v2 served {} / 100, expected ~10",
        v2_count
    );

    // Header pin beats weights: 0/100 with x-lite-version: 1 → v1.
    put_weights(r#"{"weights":{"2":100}}"#).await;
    assert_eq!(
        bidi_version(bare.clone(), &[]).await,
        2,
        "100% v2 after zeroing v1"
    );
    assert_eq!(
        bidi_version(bare.clone(), &[("x-lite-version", "1")]).await,
        1,
        "x-lite-version header must pin to v1"
    );

    // Versioned URL skips pin and weights: /versions/1/bidi under 0/100.
    assert_eq!(
        bidi_version(
            "/v2/models/canary_bidi_model/versions/1/bidi".to_string(),
            &[]
        )
        .await,
        1,
        "versioned path must serve the explicit v1"
    );

    let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
}

/// gRPC x-lite-version pin parity — metadata takes precedence, with a fallback
/// to the proto headers map; invalid pin → InvalidArgument; pinned version missing → NotFound.
#[tokio::test]
async fn test_grpc_canary_pin_parity() {
    use lite_server::proto::liteserver::lite_server_client::LiteServerClient;
    use lite_server::proto::liteserver::InferRequest;
    use std::collections::HashMap;

    async fn grpc_infer(
        infer: &mut LiteServerClient<tonic::transport::Channel>,
        pin_metadata: Option<&'static str>,
        pin_proto_header: Option<&'static str>,
    ) -> Result<i64, tonic::Status> {
        let mut req = tonic::Request::new(InferRequest {
            model_name: "canary_model".to_string(),
            version: String::new(),
            data: br#"{"input":1}"#.to_vec().into(),
            headers: pin_proto_header
                .map(|p| HashMap::from([("x-lite-version".to_string(), p.to_string())]))
                .unwrap_or_default(),

            ..Default::default()
        });
        if let Some(p) = pin_metadata {
            req.metadata_mut()
                .insert("x-lite-version", p.parse().unwrap());
        }
        let resp = infer.infer(req).await?.into_inner();
        let body: Value = serde_json::from_slice(&resp.data).unwrap();
        Ok(body["output"].as_i64().unwrap())
    }

    let http_port = next_test_port();
    let grpc_port = next_test_port();
    kill_stale_on_port(http_port);
    kill_stale_on_port(grpc_port);
    let tmp_dir =
        std::env::temp_dir().join(format!("lite-server-grpc-canary-{}", std::process::id()));
    write_canary_model_repo(&tmp_dir);
    let cfg_dir = std::env::temp_dir().join(format!(
        "lite-server-grpc-canary-cfg-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&cfg_dir).unwrap();
    let server_yaml = cfg_dir.join("server.yaml");
    std::fs::write(
        &server_yaml,
        format!(
            "server:\n  host: 127.0.0.1\n  http_port: {}\n  grpc_port: {}\n  log_level: warn\nmetrics:\n  enabled: false\ngrpc:\n  enabled: true\nmodel_repository:\n  path: {}\nfeatures:\n  canary_override: true\n",
            http_port,
            grpc_port,
            tmp_dir.to_string_lossy()
        ),
    )
    .unwrap();
    let _server = ServerGuard::start(&["--config", &server_yaml.to_string_lossy()]);
    wait_for_server(http_port, 30).await;
    let base = format!("http://127.0.0.1:{}", http_port);
    load_model(&base, "canary_model", "1").await;
    load_model(&base, "canary_model", "2").await;

    // Weights 0/100: bare infer goes to v2 — only a pin can land on v1.
    let resp = reqwest::Client::new()
        .put(format!("{}/v2/models/canary_model/routing", base))
        .header("content-type", "application/json")
        .body(r#"{"weights":{"2":100}}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let channel =
        tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{}", grpc_port))
            .unwrap()
            .connect()
            .await
            .unwrap();
    let mut infer = LiteServerClient::new(channel);

    // metadata pin → v1 despite 0/100 weights.
    assert_eq!(
        grpc_infer(&mut infer, Some("1"), None).await.unwrap(),
        2,
        "metadata pin must route to v1"
    );
    // proto headers map fallback → v1.
    assert_eq!(
        grpc_infer(&mut infer, None, Some("1")).await.unwrap(),
        2,
        "proto headers map pin must route to v1"
    );
    // metadata beats proto headers when both are present.
    assert_eq!(
        grpc_infer(&mut infer, Some("1"), Some("2")).await.unwrap(),
        2,
        "metadata pin must win over proto headers pin"
    );
    // no pin → weighted routing (v2).
    assert_eq!(
        grpc_infer(&mut infer, None, None).await.unwrap(),
        3,
        "no pin → weights route to v2"
    );
    // pin to an unregistered version → NotFound.
    let err = grpc_infer(&mut infer, Some("9"), None).await.unwrap_err();
    assert_eq!(
        err.code(),
        tonic::Code::NotFound,
        "unknown pin version → NotFound"
    );
    // invalid pin → InvalidArgument.
    let err = grpc_infer(&mut infer, Some("a b"), None).await.unwrap_err();
    assert_eq!(
        err.code(),
        tonic::Code::InvalidArgument,
        "invalid pin → InvalidArgument"
    );

    let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
}

/// With the default config (features section absent → canary_override=false), x-lite-version is
/// ignored entirely — a pin does not affect weighted routing, and an invalid/missing pin does not error.
#[tokio::test]
async fn test_canary_override_default_off_ignores_pin() {
    let port = next_test_port();
    kill_stale_on_port(port);
    let tmp_dir =
        std::env::temp_dir().join(format!("lite-server-canary-off-{}", std::process::id()));
    write_canary_model_repo(&tmp_dir);
    let cfg_dir =
        std::env::temp_dir().join(format!("lite-server-canary-off-cfg-{}", std::process::id()));
    std::fs::create_dir_all(&cfg_dir).unwrap();
    let server_yaml = cfg_dir.join("server.yaml");
    std::fs::write(
        &server_yaml,
        format!(
            "server:\n  host: 127.0.0.1\n  http_port: {}\n  log_level: warn\nmetrics:\n  enabled: false\ngrpc:\n  enabled: false\nmodel_repository:\n  path: {}\n",
            port,
            tmp_dir.to_string_lossy()
        ),
    )
    .unwrap();
    let _server = ServerGuard::start(&["--config", &server_yaml.to_string_lossy()]);
    wait_for_server(port, 60).await;
    let base = format!("http://127.0.0.1:{}", port);
    let client = reqwest::Client::new();
    load_model(&base, "canary_model", "1").await;
    load_model(&base, "canary_model", "2").await;

    let resp = client
        .put(format!("{}/v2/models/canary_model/routing", base))
        .header("content-type", "application/json")
        .body(r#"{"weights":{"2":100}}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let infer_output = |pin: Option<&str>| {
        let base = base.clone();
        let client = client.clone();
        let pin = pin.map(str::to_string);
        async move {
            let mut req = client
                .post(format!("{}/v2/models/canary_model/infer", base))
                .json(&json!({"input": 1}));
            if let Some(p) = pin {
                req = req.header("x-lite-version", p);
            }
            let resp = req.send().await.unwrap();
            assert_eq!(
                resp.status(),
                200,
                "pin must not affect status when switch is off"
            );
            resp.json::<Value>().await.unwrap()["output"]
                .as_i64()
                .unwrap()
        }
    };

    assert_eq!(
        infer_output(Some("1")).await,
        3,
        "switch off → pin ignored, weights (v2) serve"
    );
    assert_eq!(
        infer_output(Some("9")).await,
        3,
        "switch off → unknown pin ignored, no 404"
    );
    assert_eq!(infer_output(None).await, 3);

    let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
}
