use crate::admission::AdmissionCounter;
use crate::rate_limit::RateLimiter;
use crate::shutdown::ShutdownState;
use client_protocol::CodecRegistry;
use engine::application::InferenceDeps;
use engine::callback::CallbackRunner;
use engine::config::Config;
use engine::inference_queue::InferenceQueue;
use engine::metrics::aggregator::{AlertEngine, AlertThresholds};
use engine::registry::ModelRegistry;
use engine::worker::WorkerManager;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

/// Shared composition state handed to the HTTP and gRPC adapters.
///
/// Lives in `transport-common` so both transport crates depend on one shared
/// state base instead of either transport owning it. Domain and application
/// modules still do not reach through a transport module for dependencies;
/// the public `lite_server::app::state` path keeps a compatibility re-export.
#[derive(Clone)]
pub struct AppState {
    pub registry: Arc<ModelRegistry>,
    pub worker_manager: Arc<WorkerManager>,
    pub inference_queue: Arc<InferenceQueue>,
    /// Narrow dependency handle for inference/ensemble execution (H3).
    /// Consumers clone the `Arc` instead of importing the HTTP state type.
    pub(crate) inference: Arc<InferenceDeps>,
    pub config: Config,
    /// M5: CLI overrides captured at startup. Drives `/v2/server/config`
    /// source labels ("cli"); empty when constructed by tests or the embedded
    /// (non-CLI) entry point. Injected post-`new` like `shutdown_state`.
    pub cli_overrides: engine::config::CliOverrides,
    pub repo_path: PathBuf,
    pub alert_engine: Arc<AlertEngine>,
    pub shutdown_state: Arc<ShutdownState>,
    /// C3 (P4-2): set true at the start of graceful shutdown so /livez, /readyz
    /// fail (LB摘流) and new inference is rejected with 503 while in-flight work
    /// drains. Defaults false; overridden by start_http_server.
    pub draining: Arc<AtomicBool>,
    pub callback_runner: Arc<CallbackRunner>,
    pub has_hot_reload: Arc<AtomicBool>,
    pub rate_limiter: Arc<RateLimiter>,
    /// P-FLOW (§4.0.9): global in-flight admission cap for inference
    /// requests. Health/admin traffic is exempt (enforced by the HTTP
    /// middleware / gRPC handler which classify the endpoint).
    pub admission: AdmissionCounter,
    /// D27 审计的 key 指纹来源。默认全 Unconfigured（admin fail-closed），
    /// 启动路径以解析后的实例覆盖（http/mod.rs）——直构 AppState 的单测
    /// 无需注入也能用（指纹字段为 None）。
    pub access_control: Arc<engine::access_control::AccessControl>,
    /// openai-compact(/v1) 专属鉴权门。默认 None（不启用，/v1 现状公开）；
    /// 启动路径经 OpenaiAuthGate::build 解析后覆盖（http/mod.rs）——单测
    /// 直构 AppState 后自行注入。只被 /v1 路由 handler 入口的
    /// check_openai_gate 消费，其他路由不读。
    pub openai_auth: Option<Arc<engine::access_control::OpenaiAuthGate>>,
    /// The single client-protocol registry. Codecs are registered here by the
    /// composition root; handlers resolve detection, decoding, encoding, and
    /// stream framing through it instead of naming a codec directly.
    pub protocols: Arc<CodecRegistry>,
    /// Direct worker-stream use case. Transport adapters open streams through
    /// this seam instead of reaching for the worker manager.
    pub stream_use_case: engine::application::stream_use_case::StreamUseCase,
}

impl AppState {
    // allow: 构造器参数与字段一一对应(共享状态组装),收参数对象等于再定义
    // 一个同形 struct,无消歧收益。
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        registry: Arc<ModelRegistry>,
        worker_manager: Arc<WorkerManager>,
        inference_queue: Arc<InferenceQueue>,
        config: Config,
        repo_path: PathBuf,
        callback_runner: Arc<CallbackRunner>,
        has_hot_reload: Arc<AtomicBool>,
        rate_limiter: Arc<RateLimiter>,
    ) -> Self {
        // Canonicalized here, at the boundary where this path becomes an
        // identity: the H3 config-write suppression ledger keys on
        // `repo_path.join(model).join(version).join("config.yaml")` while the
        // watcher looks the entry back up under ITS canonicalized root. Taking
        // the configured path verbatim (a relative `./model_repo` by default)
        // made the two spellings differ, so the suppression never fired. See
        // `config::resolve_repo_path`.
        let repo_path = engine::config::resolve_repo_path(repo_path);
        let admission = AdmissionCounter::new(config.server.max_inflight);
        // Round2 B5: thresholds from config.alerts (defaults = legacy hardcoded).
        let alert_thresholds = AlertThresholds {
            queue_depth_warning: config.alerts.queue_depth_warning,
            queue_depth_critical: config.alerts.queue_depth_critical,
            p99_ms_warning: config.alerts.p99_ms_warning,
            p99_ms_critical: config.alerts.p99_ms_critical,
        };
        let inference = Arc::new(InferenceDeps::new(
            registry.clone(),
            worker_manager.clone(),
            inference_queue.clone(),
            config.clone(),
            repo_path.clone(),
        ));
        let protocols = Arc::new(crate::state::codec_registry());
        // Direct worker streams go through the application use case; the
        // worker adapter owns selection, permits, and the in-flight guard.
        // The registry handle backs the pre-dispatch model reads (policies,
        // readiness, capabilities, ensemble dispatch decision).
        let stream_use_case = engine::application::stream_use_case::StreamUseCase::new(
            Arc::new(engine::worker::stream_port::DirectWorkerStreamPort::new(
                engine::worker::stream_port::StreamDeps {
                    registry: registry.clone(),
                    worker_manager: worker_manager.clone(),
                    inference_queue: inference_queue.clone(),
                },
            )),
            registry.clone(),
        );
        Self {
            registry,
            worker_manager,
            inference_queue,
            inference,
            config,
            cli_overrides: engine::config::CliOverrides::default(),
            repo_path,
            alert_engine: Arc::new(AlertEngine::new(alert_thresholds)),
            shutdown_state: Arc::new(ShutdownState::new()),
            draining: Arc::new(AtomicBool::new(false)),
            callback_runner,
            has_hot_reload,
            rate_limiter,
            admission,
            access_control: Arc::new(engine::access_control::AccessControl::default()),
            openai_auth: None,
            protocols,
            stream_use_case,
        }
    }

    /// Narrow dependency handle for inference/ensemble execution.
    pub fn inference_deps(&self) -> Arc<InferenceDeps> {
        self.inference.clone()
    }

    /// Control-plane use-case handle over the current state.
    ///
    /// Built per call instead of stored so fields injected after
    /// construction (CLI overrides, access control) are always current.
    #[must_use]
    pub fn admin(&self) -> engine::application::admin::AdminUseCase {
        engine::application::admin::AdminUseCase::new(
            self.registry.clone(),
            self.worker_manager.clone(),
            self.config.clone(),
            self.repo_path.clone(),
            self.cli_overrides.clone(),
            self.has_hot_reload.clone(),
            self.callback_runner.clone(),
        )
    }
}

/// Build the app-owned client-protocol registry.
///
/// Registration order is detection precedence: a strong signal (KServe header
/// or envelope) wins; the native codec is the fallback for everything else.
#[must_use]
pub fn codec_registry() -> CodecRegistry {
    let mut registry = CodecRegistry::new();
    registry.register(Box::new(codec_kserve::KSERVE_CODEC));
    registry.register(Box::new(codec_openai::OPENAI_CODEC));
    registry.register(Box::new(codec_native::NATIVE_CODEC));
    registry
}
