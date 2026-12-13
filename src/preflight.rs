//! Startup config preflight — hard-cutover protection replacing deprecated
//! switches.
//! Detects three legacy config shapes and emits migration warnings (warn level,
//! naming the `docs/migration.md` entry):
//! 1. multi-origin CORS (the old build illegally joined multiple origins into
//!    one ACAO value; the new one matches one Origin exactly per request);
//! 2. rate limiting with `key=ip` but empty `server.trusted_proxies` (client
//!    XFF/X-Real-IP is no longer trusted by default, so ip-dimension limiting
//!    buckets by the direct peer addr);
//! 3. remote admin relying on "bind means open" (an admin without
//!    access_control is reachable only over loopback).
//!
//! All are warnings (not fail-fast): these shapes still work under the new
//! semantics, but the behavior has changed.

use crate::access_control::AccessControl;
use crate::config::{unix_socket_path, Config, ModelConfig};
use std::net::IpAddr;
use std::path::Path;

/// Run preflight, returning migration warnings (empty = no legacy config shapes found).
pub fn startup_preflight(cfg: &Config) -> Vec<String> {
    let mut warnings = Vec::new();
    check_cors_multi_origin(cfg, &mut warnings);
    check_ip_rate_limit_without_trusted_proxies(cfg, &mut warnings);
    check_remote_admin_bind_open(cfg, &mut warnings);
    warnings
}

/// Emit every startup preflight migration warning at warn level.
///
/// Shared by the binary (`serve`) and the Python-embedded `run_server` path so
/// both report the same legacy config shapes; each entry point calls this
/// exactly once per start.
pub fn warn_startup_preflight(cfg: &Config) {
    for warning in startup_preflight(cfg) {
        tracing::warn!("config preflight: {warning}");
    }
}

/// 1. Multi-origin CORS (global server.cors + per-version model policies.cors).
fn check_cors_multi_origin(cfg: &Config, warnings: &mut Vec<String>) {
    let mut hits: Vec<String> = Vec::new();
    if cfg
        .server
        .cors
        .as_ref()
        .is_some_and(|c| c.allow_origins.len() > 1)
    {
        hits.push("server.cors".to_string());
    }
    for (model, version, mc) in load_model_configs(cfg) {
        if mc
            .policies
            .cors
            .as_ref()
            .is_some_and(|c| c.allow_origins.len() > 1)
        {
            hits.push(format!("{model}/{version} policies.cors"));
        }
    }
    if !hits.is_empty() {
        warnings.push(format!(
            "M2: 多 origin CORS 语义已变（旧：多 origin 非法 join 为单值 ACAO；新：按请求 \
             Origin 精确匹配其一）——命中: {}。见 docs/migration.md#M2",
            hits.join(", ")
        ));
    }
}

/// 2. Rate limiting with key=ip + empty trusted_proxies.
fn check_ip_rate_limit_without_trusted_proxies(cfg: &Config, warnings: &mut Vec<String>) {
    if !cfg.server.trusted_proxies.is_empty() {
        return;
    }
    let hits: Vec<String> = load_model_configs(cfg)
        .into_iter()
        .filter(|(_, _, mc)| {
            mc.policies
                .rate_limit
                .as_ref()
                .is_some_and(|rl| rl.key == "ip")
        })
        .map(|(m, v, _)| format!("{m}/{v}"))
        .collect();
    if !hits.is_empty() {
        warnings.push(format!(
            "M1: 限流 key=ip 但 server.trusted_proxies 为空——默认不再信任客户端 \
             XFF/X-Real-IP，ip 限流将按直连 peer addr 计桶；前置网关部署请配置 \
             trusted_proxies——命中: {}。见 docs/migration.md#M1",
            hits.join(", ")
        ));
    }
}

/// 3. Bind non-loopback and admin has no access_control (legacy "bind means open" no longer applies).
fn check_remote_admin_bind_open(cfg: &Config, warnings: &mut Vec<String>) {
    let grpc_host = crate::config::resolve_grpc_host(cfg.grpc.host.as_deref(), &cfg.server.host);
    if !bind_is_remote(&cfg.server.host) && !bind_is_remote(&grpc_host) {
        return;
    }
    // AccessControl::build failure (bad config) is reported by the main path;
    // preflight does not repeat it.
    let Ok(ac) = AccessControl::build(&cfg.access_control) else {
        return;
    };
    if ac.admin_denies_non_loopback() {
        warnings.push(
            "M4: 绑定非 loopback 且未配置 access_control.admin——远程 admin 不再\
             「绑定即开放」（仅 loopback 可达）；远程 admin 请配 access_control.admin 或 \
             grpc.admin_bind（UDS），Prometheus 抓取改用 metrics_port。见 docs/migration.md#M4"
                .to_string(),
        );
    }
}

/// Whether the bind address is remotely reachable (non-loopback TCP). UDS is
/// false; host names and other forms that cannot be resolved to an IP are
/// conservatively false — better to under-report than to false-alarm.
/// Public so the metrics-listener startup check can reuse the same
/// classification rather than duplicating "what counts as remotely reachable".
pub(crate) fn bind_is_remote(host: &str) -> bool {
    if unix_socket_path(host).is_some() {
        return false;
    }
    bind_ip(host).is_some_and(|ip| !ip.is_loopback())
}

fn bind_ip(host: &str) -> Option<IpAddr> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Some(ip);
    }
    if let Ok(sa) = host.parse::<std::net::SocketAddr>() {
        return Some(sa.ip());
    }
    // Fallback for the [v6]:port / host:port form
    if let Some((h, _)) = host.rsplit_once(':') {
        return h
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<IpAddr>()
            .ok();
    }
    None
}

/// Scan the model repo (<repo>/<model>/<version>/config.yaml, two levels, same
/// as reconcile) and load every model config; IO/parse failures are skipped
/// silently (the main path reports them again).
fn load_model_configs(cfg: &Config) -> Vec<(String, String, ModelConfig)> {
    let mut out = Vec::new();
    let repo = Path::new(&cfg.model_repository.path);
    let Ok(models) = std::fs::read_dir(repo) else {
        return out;
    };
    for model in models.flatten() {
        let Ok(versions) = std::fs::read_dir(model.path()) else {
            continue;
        };
        for version in versions.flatten() {
            let config_path = version.path().join("config.yaml");
            if !config_path.is_file() {
                continue;
            }
            if let Ok(mc) = crate::config::load_model_config(&config_path) {
                out.push((
                    model.file_name().to_string_lossy().into_owned(),
                    version.file_name().to_string_lossy().into_owned(),
                    mc,
                ));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::CorsPolicy;
    use std::fs;
    use std::path::Path;

    /// Unique per-run repo dir, removed on drop so parallel runs and panics
    /// never leave or reuse a shared `lite-server-preflight-*` path.
    struct TestRepo(std::path::PathBuf);

    impl TestRepo {
        fn new(tag: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "lite-server-preflight-{tag}-{}-{}",
                std::process::id(),
                uuid::Uuid::new_v4()
            ));
            fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }
    }

    impl std::ops::Deref for TestRepo {
        type Target = Path;

        fn deref(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TestRepo {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn write_model(repo: &Path, model: &str, version: &str, yaml: &str) {
        let dir = repo.join(model).join(version);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("config.yaml"), yaml).unwrap();
    }

    fn loopback_cfg(repo: &Path) -> Config {
        let mut cfg = Config::default();
        cfg.server.host = "127.0.0.1".to_string(); // loopback → 3 does not trigger
        cfg.model_repository.path = repo.to_string_lossy().into_owned();
        cfg
    }

    #[test]
    fn clean_config_has_no_warnings() {
        let repo = TestRepo::new("clean");
        let cfg = loopback_cfg(&repo);
        assert!(startup_preflight(&cfg).is_empty());
    }

    #[test]
    fn warns_multi_origin_cors_server_and_model() {
        let repo = TestRepo::new("cors");
        let mut cfg = loopback_cfg(&repo);
        cfg.server.cors = Some(CorsPolicy {
            allow_origins: vec!["https://a.example".into(), "https://b.example".into()],
            ..Default::default()
        });
        write_model(
            &repo,
            "m",
            "1",
            "name: m\npolicies:\n  cors:\n    allow_origins: [\"https://a.example\", \"https://b.example\"]\n",
        );
        let warnings = startup_preflight(&cfg);
        let m2: Vec<_> = warnings.iter().filter(|w| w.starts_with("M2:")).collect();
        assert_eq!(
            m2.len(),
            1,
            "全局+模型两处多 origin 应合并为一条 M2: {warnings:?}"
        );
        assert!(
            m2[0].contains("server.cors") && m2[0].contains("m/1"),
            "须点名命中位置: {m2:?}"
        );
    }

    #[test]
    fn single_origin_cors_does_not_warn() {
        let repo = TestRepo::new("cors-single");
        let mut cfg = loopback_cfg(&repo);
        cfg.server.cors = Some(CorsPolicy {
            allow_origins: vec!["https://a.example".into()],
            ..Default::default()
        });
        assert!(startup_preflight(&cfg)
            .iter()
            .all(|w| !w.starts_with("M2:")));
    }

    #[test]
    fn single_origin_model_cors_without_global_does_not_warn() {
        let repo = TestRepo::new("cors-model-single");
        let cfg = loopback_cfg(&repo); // no server.cors; only the model policy
        write_model(
            &repo,
            "m",
            "1",
            "name: m\npolicies:\n  cors:\n    allow_origins: [\"https://a.example\"]\n",
        );
        assert!(startup_preflight(&cfg)
            .iter()
            .all(|w| !w.starts_with("M2:")));
    }

    #[test]
    fn warns_ip_rate_limit_only_without_trusted_proxies() {
        let repo = TestRepo::new("rl");
        let mut cfg = loopback_cfg(&repo);
        write_model(
            &repo,
            "m",
            "1",
            "name: m\npolicies:\n  rate_limit:\n    requests_per_minute: 100\n    key: ip\n",
        );
        // Empty trusted_proxies → warning, naming the model
        let warnings = startup_preflight(&cfg);
        assert!(
            warnings
                .iter()
                .any(|w| w.starts_with("M1:") && w.contains("m/1")),
            "key=ip + 空 trusted_proxies 应告警: {warnings:?}"
        );
        // trusted_proxies configured → no warning
        cfg.server.trusted_proxies = vec!["10.0.0.0/8".to_string()];
        assert!(startup_preflight(&cfg)
            .iter()
            .all(|w| !w.starts_with("M1:")));
    }

    #[test]
    fn route_key_rate_limit_does_not_warn() {
        let repo = TestRepo::new("rl-route");
        let cfg = loopback_cfg(&repo);
        write_model(
            &repo,
            "m",
            "1",
            "name: m\npolicies:\n  rate_limit:\n    requests_per_minute: 100\n    key: route\n",
        );
        assert!(startup_preflight(&cfg)
            .iter()
            .all(|w| !w.starts_with("M1:")));
    }

    #[test]
    fn warns_remote_admin_bind_open() {
        let repo = TestRepo::new("admin");
        let mut cfg = Config::default(); // host defaults to 0.0.0.0 = remotely reachable
        cfg.model_repository.path = repo.to_string_lossy().into_owned();
        assert!(
            startup_preflight(&cfg).iter().any(|w| w.starts_with("M4:")),
            "远程绑定 + 未配置 access_control 应告警（旧「绑定即开放」失效）"
        );
        // loopback bind → no warning
        cfg.server.host = "127.0.0.1".to_string();
        assert!(startup_preflight(&cfg)
            .iter()
            .all(|w| !w.starts_with("M4:")));
    }

    #[test]
    fn warns_remote_admin_mixed_bind_http_loopback_grpc_remote() {
        // Each loopback bind alone would not warn; the remote gRPC bind must
        // still trigger the migration warning.
        let repo = TestRepo::new("admin-mixed-grpc-remote");
        let mut cfg = loopback_cfg(&repo);
        cfg.grpc.host = Some("0.0.0.0".to_string());
        assert!(
            startup_preflight(&cfg).iter().any(|w| w.starts_with("M4:")),
            "HTTP loopback + gRPC remote bind must warn"
        );
    }

    #[test]
    fn warns_remote_admin_mixed_bind_http_remote_grpc_loopback() {
        let repo = TestRepo::new("admin-mixed-http-remote");
        let mut cfg = Config::default();
        cfg.model_repository.path = repo.to_string_lossy().into_owned();
        cfg.server.host = "0.0.0.0".to_string();
        cfg.grpc.host = Some("127.0.0.1".to_string());
        assert!(
            startup_preflight(&cfg).iter().any(|w| w.starts_with("M4:")),
            "HTTP remote bind + gRPC loopback must warn"
        );
    }

    #[test]
    fn no_m4_when_admin_access_control_configured() {
        let repo = TestRepo::new("admin-ac");
        let mut cfg = Config::default(); // 0.0.0.0 remote
        cfg.model_repository.path = repo.to_string_lossy().into_owned();
        cfg.access_control.admin.http = Some(crate::config::EndpointControl::Public);
        cfg.access_control.admin.grpc = Some(crate::config::EndpointControl::Public);
        assert!(startup_preflight(&cfg)
            .iter()
            .all(|w| !w.starts_with("M4:")));
    }

    #[test]
    fn uds_bind_does_not_warn_m4() {
        let repo = TestRepo::new("admin-uds");
        let mut cfg = Config::default();
        cfg.server.host = "unix:/tmp/lite-server-preflight.sock".to_string();
        cfg.model_repository.path = repo.to_string_lossy().into_owned();
        assert!(startup_preflight(&cfg)
            .iter()
            .all(|w| !w.starts_with("M4:")));
    }

    /// The shared `warn_startup_preflight` entry point must emit exactly one
    /// WARN event per finding. Both the binary and the Python-embedded
    /// `run_server` call it, so a legacy config shape is reported there too.
    #[test]
    fn warn_helper_emits_one_warn_event_per_finding() {
        let repo = TestRepo::new("warn-helper");
        let mut cfg = Config::default(); // 0.0.0.0 + no admin access_control → M4
        cfg.model_repository.path = repo.to_string_lossy().into_owned();
        let warnings = startup_preflight(&cfg);
        assert!(
            !warnings.is_empty(),
            "the legacy shape must produce a warning"
        );

        let counts = testkit::test_tracing::event_counts(|| warn_startup_preflight(&cfg));
        assert_eq!(
            counts.warn as usize,
            warnings.len(),
            "one WARN event per preflight finding"
        );
    }
}
