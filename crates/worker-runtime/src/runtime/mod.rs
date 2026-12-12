//! ZMQ worker runtime: handshake, receive loop, dispatch, and lifecycle.
//!
//! The core binds the PAIR endpoint; the worker connects and speaks the
//! `liteserver` protobuf data plane. Requests are dispatched concurrently on
//! the tokio runtime; a dedicated thread owns the socket because libzmq's API
//! is blocking. A wake pair interrupts the socket poll so replies are written
//! immediately instead of waiting for the next backstop tick.

pub mod args;
mod config;
mod dispatch;
mod outbound;
mod pipeline;
mod startup;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use prost::Message;
use tracing::Instrument;
use tracing_subscriber::fmt::format::{FormatEvent, FormatFields, Writer};
use tracing_subscriber::fmt::FmtContext;
use tracing_subscriber::registry::LookupSpan;
use worker_protocol::{
    BackendKind, CapabilitySet, MetricSpec, RouteDecl, WorkerHandshakeV2, WorkerMetadata,
    WORKER_PROTOCOL_VERSION_V3,
};

use crate::pb::liteserver as pb;
use worker_backend::backend::Backend;
use worker_backend::callbacks::Callback;
use worker_sdk::context::{Cancellation, SetupContext, WorkerConfig};
use worker_sdk::metrics::MetricsHandle;
use worker_sdk::wire::Method;

use dispatch::{CbState, Outcome, RuntimeState};
pub(crate) use outbound::Outbound;

/// Errors that stop the worker process.
#[derive(Debug, thiserror::Error)]
pub enum WorkerError {
    #[error("launch arguments: {0}")]
    Args(#[from] args::ArgsError),
    #[error("worker setup failed: {0}")]
    Setup(String),
    #[error("worker transport error: {0}")]
    Transport(String),
    #[error("worker I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("worker protocol serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
}

/// Composition root for a worker process.
///
/// Owns the backend, the callback chain, the worker config, and the handshake.
pub struct WorkerBuilder<B: Backend> {
    backend: B,
    callbacks: Vec<Arc<dyn Callback<B>>>,
    metadata: Option<WorkerMetadata>,
    openai: Option<Arc<dyn worker_backend::chat::ChatBackend>>,
    /// Parent (core) identity captured before argument parsing / model setup,
    /// used by the parent-death watchpoint. `run` captures it before parsing
    /// argv; `run_with_args` falls back to capturing it at entry for
    /// embedders.
    parent: Option<startup::ParentIdentity>,
}

impl<B: Backend> WorkerBuilder<B> {
    pub fn new(backend: B) -> Self {
        Self {
            backend,
            callbacks: Vec::new(),
            metadata: None,
            openai: None,
            parent: None,
        }
    }

    /// Register the typed OpenAI surface.
    ///
    /// The adapter's declared capabilities are merged into the handshake, so
    /// the core only routes requests the adapter can actually serve.
    pub fn openai(mut self, backend: Arc<dyn worker_backend::chat::ChatBackend>) -> Self {
        self.openai = Some(backend);
        self
    }

    /// Register callbacks; they run in registration order.
    pub fn callbacks(mut self, callbacks: Vec<Arc<dyn Callback<B>>>) -> Self {
        self.callbacks = callbacks;
        self
    }

    /// Override the model metadata advertised in the handshake.
    pub fn metadata(mut self, metadata: WorkerMetadata) -> Self {
        self.metadata = Some(metadata);
        self
    }

    /// Parse the launch argv from the process environment and run.
    ///
    /// # Errors
    ///
    /// Returns `WorkerError::Args` when the launch argv violates the launch
    /// contract; otherwise the same errors as [`Self::run_with_args`].
    pub fn run(mut self) -> Result<(), WorkerError> {
        // Capture the parent identity before argument parsing so a core that
        // dies during argv handling or the (potentially slow) model setup is
        // still detected by the watchpoint.
        self.parent = startup::capture_parent();
        let args = args::WorkerArgs::parse(std::env::args_os())?;
        self.run_with_args(args)
    }

    /// Run with explicitly supplied launch arguments (tests, embedders).
    ///
    /// # Errors
    ///
    /// Returns `WorkerError::Setup` when backend setup fails,
    /// `WorkerError::Transport` when the tokio runtime or the socket thread
    /// cannot be built or the socket loop fails, `WorkerError::Io` on stdout
    /// or socket I/O failure, and `WorkerError::Serialization` when the
    /// handshake cannot be encoded.
    pub fn run_with_args(mut self, args: args::WorkerArgs) -> Result<(), WorkerError> {
        // Embedders calling `run_with_args` directly still get the watchpoint:
        // capture at entry if `run` did not already (before any model setup).
        let parent = self.parent.take().or_else(startup::capture_parent);
        init_logging(&args.config.log_level);
        let handshake_output = startup::HandshakeOutput::capture();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("lite-worker")
            .build()
            .map_err(|e| WorkerError::Transport(format!("tokio runtime: {e}")))?;
        let handle = runtime.handle().clone();

        let metrics = MetricsHandle::new();
        let mut config = args.config.clone();
        let callbacks = std::mem::take(&mut self.callbacks);

        // Lifecycle setup runs before the handshake: a backend that fails
        // setup never reports ready. stdout is redirected to stderr for the
        // duration so native-library init logs cannot corrupt the first stdout
        // line; the guard restores stdout on drop (success or failure). The
        // model config is parsed first, still inside the guarded window, so a
        // broken `--config` takes the same structured error path as a setup
        // failure instead of surfacing as an opaque crash.
        let setup_result = {
            let _stdout_guard = startup::StdoutGuard::new();
            match config::load_model_config(config.config_path.as_deref()) {
                Ok(settings) => {
                    config.settings = settings;
                    handle.block_on(setup_backend(
                        &mut self.backend,
                        &callbacks,
                        &config,
                        &metrics,
                    ))
                }
                Err(message) => Err(message),
            }
        };
        if let Err(message) = setup_result {
            // Emit one structured error handshake on the clean stdout so the
            // core can report an actionable cause, then fail nonzero.
            let handshake = build_error_handshake(args.worker_id, &message);
            handshake_output.write_line(&serde_json::to_string(&handshake)?)?;
            return Err(WorkerError::Setup(message));
        }

        // Parent-death watchpoint: exit now if the core died during setup,
        // else install the watcher (a 1 Hz ppid poll on Unix, a blocking wait
        // on the parent process handle on Windows). Runs before the ready
        // handshake so an orphaned worker never prints ready to a dead core.
        startup::install_parent_watchpoint(parent);

        let metadata = self.metadata.unwrap_or_else(B::metadata);
        let handshake = build_handshake(
            &self.backend,
            self.openai.as_deref(),
            args.worker_id,
            metadata,
            &metrics,
        );
        tracing::debug!(worker_id = args.worker_id, "emitting ready handshake");
        handshake_output.write_line(&serde_json::to_string(&handshake)?)?;

        let state = Arc::new(RuntimeState {
            backend: Arc::new(tokio::sync::RwLock::new(self.backend)),
            callbacks: Arc::new(callbacks),
            metrics: metrics.clone(),
            config: config.clone(),
            streams: std::sync::Mutex::new(std::collections::HashMap::new()),
            inflight: std::sync::Mutex::new(std::collections::HashMap::new()),
            cancel_tombstones: Default::default(),
            pending_commands: std::sync::Mutex::new(std::collections::HashMap::new()),
            opening: std::sync::Mutex::new(std::collections::HashMap::new()),
            grace_tasks: Default::default(),
            cb: tokio::sync::Mutex::new(config.continuous_batching.then(CbState::default)),
            openai: self.openai,
        });

        let endpoint = args.endpoint.clone();
        let worker_id = args.worker_id;
        let socket_state = state.clone();
        let socket_handle = handle.clone();
        let socket_thread = std::thread::Builder::new()
            .name("lite-worker-zmq".to_string())
            .spawn(move || socket_loop(socket_handle, socket_state, endpoint, worker_id))
            .map_err(|e| WorkerError::Transport(format!("spawn socket thread: {e}")))?;
        socket_thread
            .join()
            .map_err(|_| WorkerError::Transport("socket thread panicked".to_string()))??;

        // Teardown needs `&mut B`. The socket loop cancels and joins every
        // task that can hold a clone, so the unwrap normally succeeds. If a
        // task still lingers, run teardown through the shared backend write
        // lock with a bounded wait instead of silently skipping it: the
        // backend stays reachable by design, and process exit must not hang
        // on a wedged request.
        match Arc::try_unwrap(state) {
            Ok(owned) => {
                let RuntimeState {
                    backend,
                    callbacks,
                    config,
                    metrics,
                    ..
                } = owned;
                match Arc::try_unwrap(backend) {
                    Ok(backend) => {
                        let mut backend = backend.into_inner();
                        handle.block_on(dispatch::teardown(
                            &mut backend,
                            callbacks.as_slice(),
                            &config,
                            &metrics,
                        ));
                    }
                    Err(backend) => {
                        handle.block_on(teardown_through_lock(
                            &backend,
                            callbacks.as_slice(),
                            &config,
                            &metrics,
                        ));
                    }
                }
            }
            Err(shared) => {
                handle.block_on(teardown_through_lock(
                    &shared.backend,
                    shared.callbacks.as_slice(),
                    &shared.config,
                    &shared.metrics,
                ));
            }
        }
        runtime.shutdown_timeout(Duration::from_secs(5));
        Ok(())
    }
}

/// Run a backend with the process launch argv.
///
/// # Errors
///
/// Returns the same errors as [`WorkerBuilder::run`]: `WorkerError::Args`
/// for an invalid launch argv, otherwise setup/transport/I/O/serialization
/// failures from running the worker.
pub fn run<B: Backend>(backend: B) -> Result<(), WorkerError> {
    WorkerBuilder::new(backend).run()
}

/// How long the defense teardown path waits for the backend lock before
/// giving up, so a request task that ignores cancellation cannot hang exit.
const TEARDOWN_LOCK_TIMEOUT: Duration = Duration::from_secs(2);

/// Run backend teardown through the shared backend write lock.
///
/// The normal path unwraps the uniquely owned backend and calls teardown with
/// `&mut B`. When a task that outlived the receive loop still owns a handle,
/// the backend itself is still reachable through the lock, so teardown can
/// run without ownership. The bounded acquisition keeps a stuck read guard
/// from blocking process exit.
async fn teardown_through_lock<B: Backend>(
    backend: &tokio::sync::RwLock<B>,
    callbacks: &[Arc<dyn Callback<B>>],
    config: &WorkerConfig,
    metrics: &MetricsHandle,
) {
    match tokio::time::timeout(TEARDOWN_LOCK_TIMEOUT, backend.write()).await {
        Ok(mut backend) => dispatch::teardown(&mut *backend, callbacks, config, metrics).await,
        Err(_) => tracing::warn!(
            "backend lock still held after stop; skipping teardown to keep exit bounded"
        ),
    }
}

async fn setup_backend<B: Backend>(
    backend: &mut B,
    callbacks: &[Arc<dyn Callback<B>>],
    config: &WorkerConfig,
    metrics: &MetricsHandle,
) -> Result<(), String> {
    let cancellation = Cancellation::default();
    for callback in callbacks {
        callback
            .before_setup(&config.settings, &config.device)
            .await;
    }
    let mut ctx = SetupContext {
        config: &config.settings,
        worker: config,
        device: &config.device,
        metrics,
        cancellation: &cancellation,
    };
    backend
        .setup(&mut ctx)
        .await
        .map_err(|error| error.to_string())?;
    for callback in callbacks {
        callback.after_setup(backend, &ctx).await;
    }
    Ok(())
}

fn build_handshake<B: Backend>(
    backend: &B,
    openai: Option<&dyn worker_backend::chat::ChatBackend>,
    worker_id: u32,
    metadata: WorkerMetadata,
    metrics: &MetricsHandle,
) -> WorkerHandshakeV2 {
    let metric_specs: Vec<MetricSpec> = metrics
        .specs()
        .into_iter()
        .map(|(name, metric_type)| MetricSpec { name, metric_type })
        .collect();
    let custom_routes: Vec<RouteDecl> = backend
        .routes()
        .into_iter()
        .map(|route| RouteDecl {
            route: route.path.to_string(),
            methods: vec![route.method.as_str().to_string()],
        })
        .collect();
    let mut capabilities = B::CAPABILITIES.with_unary_fallbacks();
    // The legacy parser derives these flags from the declared lists, and the
    // core trusts the handshake: a backend that declares a route (or a metric)
    // without flipping the flag would register an endpoint that always 404s.
    // Preserve an explicit declaration and derive the rest from the lists.
    capabilities.custom_routes |= !custom_routes.is_empty();
    capabilities.custom_metrics |= !metric_specs.is_empty();
    if let Some(openai) = openai {
        capabilities.openai = openai.chat_capabilities();
    }
    WorkerHandshakeV2 {
        protocol_version: WORKER_PROTOCOL_VERSION_V3,
        backend_kind: BackendKind::Rust,
        status: "ready".to_string(),
        worker_id,
        message: None,
        capabilities,
        metadata,
        metric_specs: (!metric_specs.is_empty()).then_some(metric_specs),
        custom_routes,
    }
}

/// Failure handshake emitted on stdout when backend setup fails.
///
/// Mirrors the Python worker's error line: a v3 handshake with an `error`
/// status and an actionable message, so the core reports the setup cause
/// instead of an opaque crash. Capabilities/metadata are empty — the worker is
/// not serving.
fn build_error_handshake(worker_id: u32, message: &str) -> WorkerHandshakeV2 {
    WorkerHandshakeV2 {
        protocol_version: WORKER_PROTOCOL_VERSION_V3,
        backend_kind: BackendKind::Rust,
        status: "error".to_string(),
        worker_id,
        message: Some(message.to_string()),
        capabilities: CapabilitySet::none(),
        metadata: WorkerMetadata::default(),
        metric_specs: None,
        custom_routes: Vec::new(),
    }
}

// ===== Socket thread =====

const OUTBOUND_QUEUE_CAPACITY: usize = 1024;

/// The step loop has no shutdown path of its own while the worker is
/// serving, so a finished task is always abnormal: keeping the socket loop
/// alive would turn every queued CB sequence into a silent hang (health
/// probes keep answering 200 through the add path) — surface it as a
/// transport error so the process exits and the core's supervisor respawns
/// it.
fn cb_loop_unexpected_exit(task: Option<&tokio::task::JoinHandle<()>>) -> Option<WorkerError> {
    match task {
        Some(task) if task.is_finished() => Some(WorkerError::Transport(
            "continuous-batching step loop exited unexpectedly".to_string(),
        )),
        _ => None,
    }
}

fn socket_loop<B: Backend>(
    handle: tokio::runtime::Handle,
    state: Arc<RuntimeState<B>>,
    endpoint: String,
    worker_id: u32,
) -> Result<(), WorkerError> {
    let context = zmq::Context::new();
    let socket = context
        .socket(zmq::PAIR)
        .map_err(|e| WorkerError::Transport(format!("create ZMQ PAIR socket: {e}")))?;
    socket
        .set_linger(0)
        .map_err(|e| WorkerError::Transport(format!("set ZMQ linger: {e}")))?;
    socket
        .set_sndtimeo(1000)
        .map_err(|e| WorkerError::Transport(format!("set ZMQ send timeout: {e}")))?;
    if endpoint.starts_with("tcp://") {
        socket
            .set_tcp_keepalive(1)
            .and_then(|_| socket.set_tcp_keepalive_idle(60))
            .and_then(|_| socket.set_tcp_keepalive_intvl(10))
            .and_then(|_| socket.set_tcp_keepalive_cnt(3))
            .map_err(|e| WorkerError::Transport(format!("set ZMQ TCP keepalive: {e}")))?;
    }
    socket
        .connect(&endpoint)
        .map_err(|e| WorkerError::Transport(format!("connect ZMQ PAIR to {endpoint}: {e}")))?;
    tracing::info!(%endpoint, worker_id, "connected to core");

    // Wake pair: handlers interrupt the socket poll so replies are flushed
    // immediately (the poll timeout is only a backstop).
    let wake_endpoint = format!(
        "inproc://lite-worker-wake-{}-{}",
        std::process::id(),
        worker_id
    );
    let wake_rx = context
        .socket(zmq::PAIR)
        .map_err(|e| WorkerError::Transport(format!("create wake socket: {e}")))?;
    wake_rx
        .set_linger(0)
        .map_err(|e| WorkerError::Transport(format!("set wake linger: {e}")))?;
    wake_rx
        .bind(&wake_endpoint)
        .map_err(|e| WorkerError::Transport(format!("bind wake socket: {e}")))?;
    let wake_tx = context
        .socket(zmq::PAIR)
        .map_err(|e| WorkerError::Transport(format!("create wake sender: {e}")))?;
    wake_tx
        .set_linger(0)
        .map_err(|e| WorkerError::Transport(format!("set wake sender linger: {e}")))?;
    wake_tx
        .connect(&wake_endpoint)
        .map_err(|e| WorkerError::Transport(format!("connect wake sender: {e}")))?;

    // Bounded: a slow or wedged parent must not grow worker memory without
    // limit. A full queue blocks producers (backpressure) instead of shedding
    // frames; see the `outbound` module docs for the design tradeoff.
    let (outbound, outbound_rx) = outbound::channel(
        OUTBOUND_QUEUE_CAPACITY,
        Arc::new(std::sync::Mutex::new(wake_tx)),
    );

    let cb_task = if state.config.continuous_batching {
        let cb_state = state.clone();
        let cb_out = outbound.clone();
        Some(handle.spawn(dispatch::run_cb_loop(cb_state, cb_out)))
    } else {
        None
    };

    let mut pending: Vec<tokio::task::JoinHandle<()>> = Vec::new();
    let result = (|| -> Result<(), WorkerError> {
        loop {
            let socket_item = socket.as_poll_item(zmq::POLLIN);
            let wake_item = wake_rx.as_poll_item(zmq::POLLIN);
            let mut items = [socket_item, wake_item];
            zmq::poll(&mut items, 100)
                .map_err(|e| WorkerError::Transport(format!("ZMQ poll: {e}")))?;

            // The socket thread is the only place that observes the step
            // loop's JoinHandle; a dead loop must tear the worker down (see
            // `cb_loop_unexpected_exit`), and the 100 ms poll bounds how
            // long a dead loop goes unnoticed.
            if let Some(error) = cb_loop_unexpected_exit(cb_task.as_ref()) {
                return Err(error);
            }

            if items[1].is_readable() {
                while wake_rx.recv_bytes(zmq::DONTWAIT).is_ok() {}
            }
            while let Ok(bytes) = outbound_rx.try_recv() {
                socket
                    .send(&bytes, 0)
                    .map_err(|e| WorkerError::Transport(format!("ZMQ send: {e}")))?;
            }
            if !items[0].is_readable() {
                continue;
            }

            let bytes = match socket.recv_bytes(0) {
                Ok(bytes) => bytes,
                Err(zmq::Error::EAGAIN) => continue,
                Err(error) => {
                    return Err(WorkerError::Transport(format!("ZMQ recv: {error}")));
                }
            };
            let request = match dispatch::decode_frame(&bytes) {
                Ok(request) => request,
                Err(error) => {
                    tracing::warn!(%error, "dropping undecodable worker frame");
                    continue;
                }
            };
            if matches!(request.payload, Some(pb::request::Payload::Stop(_)) | None) {
                break;
            }

            // Chunk/close frames are queued here, on the socket thread, so
            // they keep receive order even though each frame runs in its own
            // task.
            state.enqueue_stream_action(&request);

            let state = state.clone();
            let outbound = outbound.clone();
            let uid = request.uid.clone();
            let stream_id = match &request.payload {
                Some(pb::request::Payload::Stream(stream)) => Some(stream.stream_id.clone()),
                _ => None,
            };
            pending.push(handle.spawn(async move {
                // Contain a backend panic at the request boundary: the client
                // gets an explicit internal error and the worker keeps serving
                // (the supervisor owns crash/respawn for process-level faults).
                use futures::FutureExt;
                // Correlate every log line emitted while handling this frame
                // with the originating request/trace (see LevelPrefix).
                let span = request_context_span(request.meta.as_ref());
                let outcome = std::panic::AssertUnwindSafe(state.handle(&outbound, request))
                    .catch_unwind()
                    .instrument(span)
                    .await;
                match outcome {
                    Ok(Outcome::Reply(response)) => outbound.send(response.encode_to_vec()),
                    Ok(_) => {}
                    Err(_) => {
                        let error = worker_sdk::error::BackendError::internal("backend panicked");
                        let response = match stream_id {
                            Some(stream_id) => dispatch::stream_error_response(stream_id, &error),
                            None => dispatch::error_response(uid, &error),
                        };
                        outbound.send(response.encode_to_vec());
                    }
                }
            }));
            pending.retain(|task| !task.is_finished());
        }
        Ok(())
    })();

    // Flush anything the handlers produced while stopping, then let in-flight
    // work finish briefly before the process exits.
    let deadline = Instant::now() + Duration::from_millis(500);
    while Instant::now() < deadline {
        while let Ok(bytes) = outbound_rx.try_recv() {
            let _ = socket.send(&bytes, 0);
        }
        zmq::poll(&mut [wake_rx.as_poll_item(zmq::POLLIN)], 10).ok();
        while wake_rx.recv_bytes(zmq::DONTWAIT).is_ok() {}
        if pending.iter().all(|task| task.is_finished()) {
            break;
        }
    }
    // Reclaim every task that can hold a `RuntimeState` clone before
    // `run_with_args` unwraps the state for teardown:
    // - abort and join the per-frame tasks (uni/typed/route streams and any
    //   request still running),
    // - cancel the detached decoupled/bidi sessions so their drivers run the
    //   cancellation tail,
    // - abort the grace-cancel sleeps, which hold a clone for their window,
    // - abort the continuous-batching step loop.
    for task in pending.drain(..) {
        task.abort();
        let _ = handle.block_on(task);
    }
    state.cancel_all_streams();
    state.abort_grace_tasks(&handle);
    if let Some(task) = cb_task {
        task.abort();
        let _ = handle.block_on(task);
    }

    // Detached session drivers unwind asynchronously after the token flips.
    // Wait a bounded time for them to drop their clones, flushing any
    // terminal frames meanwhile. Two strong references are the baseline for
    // this shutdown (`run_with_args` plus this thread).
    let session_deadline = Instant::now() + Duration::from_millis(1000);
    while Instant::now() < session_deadline && Arc::strong_count(&state) > 2 {
        while let Ok(bytes) = outbound_rx.try_recv() {
            let _ = socket.send(&bytes, 0);
        }
        zmq::poll(&mut [wake_rx.as_poll_item(zmq::POLLIN)], 10).ok();
        while wake_rx.recv_bytes(zmq::DONTWAIT).is_ok() {}
        std::thread::sleep(Duration::from_millis(2));
    }
    while let Ok(bytes) = outbound_rx.try_recv() {
        let _ = socket.send(&bytes, 0);
    }

    result
}

// ===== logging =====

/// Initialize a stderr subscriber whose lines carry the `[LEVEL]` prefix the
/// core's worker stderr forwarder classifies.
fn init_logging(level: &str) {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(format!("warn,{level}")));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .event_format(LevelPrefix)
        .try_init();
}

struct LevelPrefix;

impl<S, N> FormatEvent<S, N> for LevelPrefix
where
    S: tracing::Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &tracing::Event<'_>,
    ) -> std::fmt::Result {
        write!(writer, "[{}] ", event.metadata().level().as_str())?;
        ctx.field_format().format_fields(writer.by_ref(), event)?;
        // Request correlation: the dispatch entry wraps each request in a
        // `request_context` span. Append its non-empty fields so worker logs
        // join the originating request/trace without every call site passing
        // ids explicitly.
        if let Some(current) = ctx.lookup_current() {
            for span in current.scope() {
                if span.name() != "request_context" {
                    continue;
                }
                if let Some(fields) = span
                    .extensions()
                    .get::<tracing_subscriber::fmt::FormattedFields<N>>()
                {
                    let ids: Vec<&str> = fields
                        .as_str()
                        .split_whitespace()
                        .filter(|kv| !kv.ends_with('='))
                        .collect();
                    if !ids.is_empty() {
                        write!(writer, " {}", ids.join(" "))?;
                    }
                }
                break;
            }
        }
        writeln!(writer)
    }
}

/// Build the per-request correlation span from the wire metadata.
///
/// The trace id is the W3C `traceparent` trace segment; malformed or all-zero
/// values are dropped (the same W3C rule the core applies). An absent id
/// renders as an empty field, which the formatter filters out.
fn request_context_span(meta: Option<&pb::RequestMeta>) -> tracing::Span {
    let request_id = meta.map(|m| m.request_id.as_str()).unwrap_or("");
    let trace_id = meta
        .and_then(|m| m.headers.get("traceparent"))
        .and_then(|value| traceparent_trace_id(value))
        .unwrap_or("");
    tracing::info_span!(
        "request_context",
        request_id = %request_id,
        trace_id = %trace_id,
    )
}

/// Extract the 32-hex trace id from a valid W3C `traceparent`.
fn traceparent_trace_id(value: &str) -> Option<&str> {
    let mut parts = value.trim().split('-');
    let version = parts.next()?;
    let trace_id = parts.next()?;
    let parent_id = parts.next()?;
    let flags = parts.next()?;
    if parts.next().is_some()
        || version.len() != 2
        || trace_id.len() != 32
        || parent_id.len() != 16
        || flags.len() != 2
        || !version.chars().all(|c| c.is_ascii_hexdigit())
        || !trace_id.chars().all(|c| c.is_ascii_hexdigit())
        || !parent_id.chars().all(|c| c.is_ascii_hexdigit())
        || !flags.chars().all(|c| c.is_ascii_hexdigit())
        || trace_id.chars().all(|c| c == '0')
        || parent_id.chars().all(|c| c == '0')
    {
        return None;
    }
    Some(trace_id)
}

/// Convenience for the reference backend: translate a method string.
pub fn parse_method(value: &str) -> Option<Method> {
    Method::parse(value)
}

/// Convenience for tests and embedders: the capability set advertised by any
/// backend implementing the trait.
///
/// This is the declared set plus the unary fallbacks the runtime provides
/// (batch via per-item predict, streaming via predict-once), matching the
/// handshake — never the raw `B::CAPABILITIES` declaration.
pub fn capabilities<B: Backend>() -> CapabilitySet {
    B::CAPABILITIES.with_unary_fallbacks()
}

/// Path helper used by tests to build a model version directory.
pub fn model_version_dir(root: &std::path::Path, model: &str, version: &str) -> PathBuf {
    root.join(model).join(version)
}

#[cfg(test)]
mod tests {
    use super::*;
    use worker_backend::StageOutcome;
    use worker_sdk::error::BackendError;
    use worker_sdk::wire::{InboundRequest, WorkerResponse};

    /// Declares unary inference only; the runtime's fallbacks must still
    /// advertise batch and streaming on its behalf.
    struct UnaryOnly;

    impl Backend for UnaryOnly {
        type Input = ();
        type Output = ();
        type BatchedInput = ();
        type BatchedOutput = ();
        const CAPABILITIES: CapabilitySet = CapabilitySet {
            unary: true,
            ..CapabilitySet::none()
        };

        async fn decode_request(
            &self,
            _request: InboundRequest,
            _ctx: &worker_sdk::context::RequestContext,
        ) -> Result<StageOutcome<Self::Input>, BackendError> {
            Ok(StageOutcome::Value(()))
        }

        async fn predict(
            &self,
            _input: Self::Input,
            _ctx: &worker_sdk::context::RequestContext,
        ) -> Result<StageOutcome<Self::Output>, BackendError> {
            Ok(StageOutcome::Value(()))
        }

        async fn encode_response(
            &self,
            _output: Self::Output,
            _ctx: &worker_sdk::context::RequestContext,
        ) -> Result<WorkerResponse, BackendError> {
            WorkerResponse::json(&serde_json::json!({}))
                .map_err(|error| BackendError::internal(error.to_string()))
        }
    }

    #[test]
    fn handshake_advertises_protocol_v3() {
        let metrics = MetricsHandle::new();
        let handshake = build_handshake(&UnaryOnly, None, 0, WorkerMetadata::default(), &metrics);
        assert_eq!(handshake.protocol_version, WORKER_PROTOCOL_VERSION_V3);

        let error = build_error_handshake(0, "setup failed");
        assert_eq!(error.protocol_version, WORKER_PROTOCOL_VERSION_V3);
    }

    /// Declares a custom route while leaving the capability flags at their
    /// defaults; the handshake must derive the flag from the declaration.
    struct RouteOnly;

    impl Backend for RouteOnly {
        type Input = ();
        type Output = ();
        type BatchedInput = ();
        type BatchedOutput = ();
        const CAPABILITIES: CapabilitySet = CapabilitySet {
            unary: true,
            ..CapabilitySet::none()
        };

        async fn decode_request(
            &self,
            request: InboundRequest,
            ctx: &worker_sdk::context::RequestContext,
        ) -> Result<StageOutcome<Self::Input>, BackendError> {
            UnaryOnly.decode_request(request, ctx).await
        }

        async fn predict(
            &self,
            input: Self::Input,
            ctx: &worker_sdk::context::RequestContext,
        ) -> Result<StageOutcome<Self::Output>, BackendError> {
            UnaryOnly.predict(input, ctx).await
        }

        async fn encode_response(
            &self,
            output: Self::Output,
            ctx: &worker_sdk::context::RequestContext,
        ) -> Result<WorkerResponse, BackendError> {
            UnaryOnly.encode_response(output, ctx).await
        }

        fn routes(&self) -> Vec<worker_sdk::route::RouteDef> {
            vec![worker_sdk::route::RouteDef {
                method: Method::Get,
                path: "/probe",
            }]
        }
    }

    #[test]
    fn handshake_derives_custom_capabilities_from_declarations() {
        let metrics = MetricsHandle::new();
        let handshake = build_handshake(&RouteOnly, None, 0, WorkerMetadata::default(), &metrics);
        assert!(
            handshake.capabilities.custom_routes,
            "a declared route must set the capability the core gates registration on"
        );
        assert!(
            !handshake.capabilities.custom_metrics,
            "no registered metric means no custom-metrics capability"
        );
        assert_eq!(handshake.custom_routes.len(), 1);

        // A registered metric sets the custom-metrics flag the same way.
        let _ = metrics.register_metric("probe", worker_sdk::metrics::MetricKind::Counter);
        let handshake = build_handshake(&RouteOnly, None, 0, WorkerMetadata::default(), &metrics);
        assert!(handshake.capabilities.custom_metrics);
    }

    #[test]
    fn handshake_advertises_the_unary_fallbacks() {
        let metrics = MetricsHandle::new();
        let handshake = build_handshake(&UnaryOnly, None, 0, WorkerMetadata::default(), &metrics);
        assert!(handshake.capabilities.unary);
        assert!(
            handshake.capabilities.batch,
            "per-item predict serves batch requests"
        );
        assert!(
            handshake.capabilities.stream,
            "predict-once serves streaming requests"
        );
        assert!(!handshake.capabilities.bidi);
        assert!(!handshake.capabilities.decoupled);
        assert!(!handshake.capabilities.continuous_batching);
        assert!(!handshake.capabilities.custom_routes);

        assert_eq!(capabilities::<UnaryOnly>(), handshake.capabilities);
    }

    #[tokio::test]
    async fn cb_loop_exit_is_surfaced_as_a_transport_error() {
        // A step loop that finishes while the socket loop is serving is
        // always abnormal — nothing sets `cb` back to `None` at runtime —
        // so the socket loop must tear the worker down instead of serving
        // requests whose sequences would never complete.
        let finished = tokio::spawn(async {});
        // Let the empty task run to completion before observing it.
        tokio::task::yield_now().await;
        assert!(finished.is_finished());
        assert!(
            matches!(
                cb_loop_unexpected_exit(Some(&finished)),
                Some(WorkerError::Transport(_))
            ),
            "a finished step loop must fail the socket loop"
        );

        let serving = tokio::spawn(async { std::future::pending::<()>().await });
        assert!(
            cb_loop_unexpected_exit(Some(&serving)).is_none(),
            "a live step loop keeps the socket loop serving"
        );
        serving.abort();

        assert!(
            cb_loop_unexpected_exit(None).is_none(),
            "non-CB workers have no step loop to watch"
        );
    }
}

#[cfg(test)]
mod correlation_tests {
    use super::traceparent_trace_id;

    #[test]
    fn traceparent_trace_id_accepts_valid_header() {
        let trace = "4bf92f3577b34da6a3ce929d0e0e4736";
        let header = format!("00-{trace}-00f067aa0ba902b7-01");
        assert_eq!(traceparent_trace_id(&header), Some(trace));
    }

    #[test]
    fn traceparent_trace_id_rejects_invalid_headers() {
        assert!(traceparent_trace_id("").is_none());
        assert!(traceparent_trace_id("00-short-00f067aa0ba902b7-01").is_none());
        assert!(traceparent_trace_id(
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra"
        )
        .is_none());
        assert!(
            traceparent_trace_id("00-00000000000000000000000000000000-00f067aa0ba902b7-01")
                .is_none()
        );
        assert!(
            traceparent_trace_id("00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01")
                .is_none()
        );
    }
}
