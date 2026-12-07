//! Typed, borrowed contexts passed to backend methods.
//!
//! No task-local or ambient request state: everything a backend needs is in
//! these values. Mutation happens only through explicit `&mut` callback
//! contexts or senders.

use std::any::{Any, TypeId};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::metrics::MetricsHandle;
use crate::wire::RequestMeta;

/// Read-only view of the model version's parsed `config.yaml`.
///
/// Python parity: `LitAPI.config` — the whole YAML mapping with custom keys
/// preserved verbatim, so a backend reads its own settings the same way the
/// core does. The runtime parses the `--config` file once before setup;
/// backends only ever see this immutable, cheap-to-clone view.
#[derive(Clone, Debug)]
pub struct ModelConfig {
    values: Arc<serde_json::Value>,
}

impl Default for ModelConfig {
    fn default() -> Self {
        Self::new(serde_json::Value::Object(serde_json::Map::new()))
    }
}

impl ModelConfig {
    /// Wrap an already-parsed config document.
    pub fn new(values: serde_json::Value) -> Self {
        Self {
            values: Arc::new(values),
        }
    }

    /// The whole parsed document.
    pub fn as_value(&self) -> &serde_json::Value {
        &self.values
    }

    /// A top-level key lookup; `None` unless the document is a mapping and
    /// carries `key`. Nested access stays on `serde_json::Value` (`get`,
    /// `pointer`), keeping every custom key reachable.
    pub fn get(&self, key: &str) -> Option<&serde_json::Value> {
        self.values.get(key)
    }

    /// Number of top-level keys; `0` unless the document is a mapping.
    pub fn len(&self) -> usize {
        self.values.as_object().map_or(0, serde_json::Map::len)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Worker-level configuration parsed from the launch argv.
#[derive(Clone, Debug, Default)]
pub struct WorkerConfig {
    pub model: String,
    pub version: Option<String>,
    pub device: String,
    pub config_path: Option<PathBuf>,
    /// Parsed contents of `config_path`, filled by the runtime before setup
    /// (Python parity: `LitAPI.config`). Empty when no `--config` was given.
    pub settings: ModelConfig,
    pub manifest_path: Option<PathBuf>,
    pub continuous_batching: bool,
    pub server_http_base: Option<String>,
    pub log_level: String,
}

/// Cancellation shared between the runtime and the backend.
#[derive(Clone, Debug, Default)]
pub struct Cancellation(Arc<CancelState>);

#[derive(Debug, Default)]
struct CancelState {
    flag: AtomicBool,
    notify: tokio::sync::Notify,
}

impl Cancellation {
    pub fn cancel(&self) {
        self.0.flag.store(true, Ordering::SeqCst);
        self.0.notify.notify_waiters();
        // `notify_waiters` does not store a permit; the one-slot permit covers
        // the race where a waiter checks the flag just before the flip.
        self.0.notify.notify_one();
    }

    pub fn is_cancelled(&self) -> bool {
        self.0.flag.load(Ordering::SeqCst)
    }

    /// Resolve once the token flips; returns immediately when already
    /// cancelled. Model-controlled streams select on this so a cancel reclaims
    /// an idle session without waiting for the next pushed chunk.
    ///
    /// # Cancel Safety
    ///
    /// Dropping the returned future is safe: no permit is consumed unless the
    /// token already flipped, and a later call observes the same state.
    pub async fn cancelled(&self) {
        loop {
            let notified = self.0.notify.notified();
            if self.is_cancelled() {
                return;
            }
            notified.await;
            if self.is_cancelled() {
                return;
            }
        }
    }
}

/// Context for `Backend::setup`.
///
/// `config` is the parsed model YAML (Python `self.config`); launch metadata
/// such as the model name, version, or config path stays on `worker`.
pub struct SetupContext<'a> {
    pub config: &'a ModelConfig,
    pub worker: &'a WorkerConfig,
    pub device: &'a str,
    pub metrics: &'a MetricsHandle,
    pub cancellation: &'a Cancellation,
}

/// Context for `Backend::teardown`.
///
/// `config` is the parsed model YAML (Python `self.config`); launch metadata
/// stays on `worker`.
pub struct TeardownContext<'a> {
    pub config: &'a ModelConfig,
    pub worker: &'a WorkerConfig,
    pub metrics: &'a MetricsHandle,
}

/// Per-request typed state shared by every clone of a [`RequestContext`].
///
/// Python parity: `ctx.state` is one dict per request that hooks and backend
/// stages read and write to pass data along the pipeline. Here the bag is
/// keyed by value type instead of string: `insert`/`get` are monomorphic, so
/// a lookup can never fail a runtime downcast — an absent type is `None`.
/// The bag lives behind an `Arc`, so the stream snapshot the backend holds
/// and the live context the callback chain mutates see the same entries; a
/// fresh request starts with a fresh bag, so nothing leaks between requests.
#[derive(Clone, Default)]
pub struct RequestState {
    entries: Arc<Mutex<HashMap<TypeId, Arc<dyn Any + Send + Sync>>>>,
}

impl RequestState {
    /// Store `value`, replacing any previous entry of the same type, and
    /// return the shared handle.
    pub fn insert<T: Send + Sync + 'static>(&self, value: T) -> Arc<T> {
        let value = Arc::new(value);
        self.lock().insert(
            TypeId::of::<T>(),
            value.clone() as Arc<dyn Any + Send + Sync>,
        );
        value
    }

    /// The entry stored for `T`, or `None` when no value of that type was
    /// inserted.
    pub fn get<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        let entry = self.lock().get(&TypeId::of::<T>())?.clone();
        // The map key is the entry's own TypeId, so the downcast cannot
        // fail; `ok` keeps that invariant from ever becoming a panic.
        entry.downcast::<T>().ok()
    }

    pub fn len(&self) -> usize {
        self.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<TypeId, Arc<dyn Any + Send + Sync>>> {
        self.entries.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl std::fmt::Debug for RequestState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Values are type-erased; report the shape, not the payloads.
        f.debug_struct("RequestState")
            .field("entries", &self.len())
            .finish()
    }
}

/// Dispatch scenario of one request (Python `ctx.mode` parity).
///
/// The runtime tags every context with the pipeline shape that drives it so
/// a callback can branch on it — e.g. a response validator skips streaming
/// chunks (partial payloads) while validating complete unary/batch/route
/// responses, exactly like the Python `JsonSchemaValidator` reads `ctx.mode`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum RequestMode {
    /// Single-request pipeline (Python `"unary"`).
    #[default]
    Unary,
    /// One item of a server-side batch (Python `"batch"`).
    Batch,
    /// Model- or runtime-streamed chunks (Python `"stream"`).
    Stream,
    /// Bidirectional session (Python `"bidi"`).
    Bidi,
    /// Model-controlled decoupled push (Python `"decoupled"`).
    Decoupled,
    /// Continuous-batching sequence (Python `"cb"`).
    ContinuousBatching,
    /// Custom route handler (Python `mode=None` on `@route` contexts).
    Route,
}

impl RequestMode {
    /// The Python `ctx.mode` string, or `None` for a custom route (Python
    /// leaves `ctx.mode` unset on `@route` contexts).
    pub fn as_str(self) -> Option<&'static str> {
        match self {
            Self::Unary => Some("unary"),
            Self::Batch => Some("batch"),
            Self::Stream => Some("stream"),
            Self::Bidi => Some("bidi"),
            Self::Decoupled => Some("decoupled"),
            Self::ContinuousBatching => Some("cb"),
            Self::Route => None,
        }
    }
}

/// Pipeline stage currently driving a request (Python `ctx.stage` parity).
///
/// The runtime tags the context before each stage runs, so `on_error` /
/// `on_error` observe which stage raised, exactly like the Python pipeline
/// (`preprocess` → `DecodeRequest`, `predict_value` → `Predict`,
/// `batch_predict` → `BatchPredict`, `postprocess` → `EncodeResponse`).
/// Python defines no hook-level stage values, so neither does this enum.
/// `None` before the first stage runs and on custom routes (Python leaves
/// `ctx.stage` unset there too).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PipelineStage {
    /// `before_decode_request` hooks → `decode_request` →
    /// `after_decode_request` hooks (Python `"decode_request"`).
    DecodeRequest,
    /// Single-item `predict`, including the per-item batch fallback
    /// (Python `"predict"`).
    Predict,
    /// The declared-batch stage: `batch` → `predict_batch` → `unbatch`
    /// (Python `"batch_predict"`).
    BatchPredict,
    /// `after_predict` hooks → `encode_response` → `after_encode_response`
    /// hooks, per response or per streamed chunk (Python
    /// `"encode_response"`).
    EncodeResponse,
}

impl PipelineStage {
    /// The Python `ctx.stage` string, so logs and probes compare directly.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DecodeRequest => "decode_request",
            Self::Predict => "predict",
            Self::BatchPredict => "batch_predict",
            Self::EncodeResponse => "encode_response",
        }
    }
}

impl std::fmt::Display for PipelineStage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Chunk/byte totals of one uni-stream run (Python `ctx.stream_stats`
/// parity).
///
/// The runtime installs a fresh handle on the context when a model-streamed
/// run starts consuming and records every emitted chunk; `on_stream_close`
/// reads the totals through the same context on every terminal path (done,
/// error, cancel, deadline). Only successfully emitted chunks count: an
/// early frame and an `on_error` replacement ship outside the stats,
/// matching Python's `_process_stream_chunk` / `_handle_stream_error`. The
/// counters sit behind an `Arc`, so the stream snapshot the backend holds
/// and the live context the close hooks observe never diverge.
#[derive(Clone, Debug, Default)]
pub struct StreamStats {
    chunks: Arc<AtomicU64>,
    bytes: Arc<AtomicU64>,
}

impl StreamStats {
    /// Record one emitted chunk with a `len`-byte serialized payload.
    pub fn record_chunk(&self, len: u64) {
        // The runtime joins production before the close hook reads a snapshot;
        // the counters do not need cross-request total ordering.
        self.chunks.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(len, Ordering::Relaxed);
    }

    /// Emitted chunk count so far.
    pub fn chunks(&self) -> u64 {
        self.chunks.load(Ordering::Relaxed)
    }

    /// Total serialized payload bytes of the emitted chunks so far.
    pub fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    /// A consistent-enough `{chunks, bytes}` copy for reporting (Python
    /// reads the dict at close, after the last update).
    pub fn snapshot(&self) -> StreamStatsSnapshot {
        StreamStatsSnapshot {
            chunks: self.chunks(),
            bytes: self.bytes(),
        }
    }
}

/// Point-in-time copy of [`StreamStats`] (Python `ctx.stream_stats` dict
/// parity: `{"chunks": ..., "bytes": ...}`).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StreamStatsSnapshot {
    pub chunks: u64,
    pub bytes: u64,
}

/// Per-request context.
#[derive(Clone, Debug, Default)]
pub struct RequestContext {
    pub meta: RequestMeta,
    /// Which pipeline shape drives this request; the runtime sets it at
    /// every dispatch entry point (Python `ctx.mode` parity).
    pub mode: RequestMode,
    /// The stage currently driving this request, set before the stage runs
    /// so error hooks see which stage raised (Python `ctx.stage` parity).
    /// `None` before the first stage and on custom routes.
    pub stage: Option<PipelineStage>,
    /// Uni-stream chunk/byte totals, installed by the runtime when a
    /// model-streamed run starts consuming and read at `on_stream_close`
    /// (Python `ctx.stream_stats` parity). `None` for every other shape.
    pub stream_stats: Option<StreamStats>,
    pub path: String,
    pub query: BTreeMap<String, String>,
    pub metrics: MetricsHandle,
    pub cancellation: Cancellation,
    /// Response headers accumulated by callbacks; merged into the response.
    pub response_headers: BTreeMap<String, String>,
    /// Typed state shared by clones, for passing data between hooks and
    /// backend stages (Python `ctx.state` parity).
    pub state: RequestState,
}

impl RequestContext {
    pub fn new(meta: RequestMeta) -> Self {
        Self {
            meta,
            ..Self::default()
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }

    /// Milliseconds until the per-request deadline; `None` when unbounded.
    ///
    /// Negative once the deadline has passed. Derived from
    /// `meta.deadline_unix_ns` (absolute UNIX ns), matching Python's
    /// `RequestContext.deadline_remaining_ms`; a callback checks this
    /// cooperatively (e.g. per chunk) to stop work before the server
    /// hard-closes the stream.
    pub fn deadline_remaining_ms(&self) -> Option<f64> {
        let deadline = self.meta.deadline_unix_ns?;
        Some((deadline - now_unix_ns()) as f64 / 1_000_000.0)
    }

    /// Milliseconds since the request started (`meta.timestamp_ns`),
    /// matching Python's `RequestContext.elapsed_ms`. Clones share `meta`,
    /// so a mid-request snapshot keeps measuring from the original start.
    pub fn elapsed_ms(&self) -> f64 {
        (now_unix_ns() - self.meta.timestamp_ns) as f64 / 1_000_000.0
    }
}

fn now_unix_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos() as i64)
        .unwrap_or_default()
}

/// Context for batching methods; per-item contexts keep request order.
pub struct BatchContext<'a> {
    pub requests: &'a [RequestContext],
    pub metrics: &'a MetricsHandle,
    pub cancellation: &'a Cancellation,
}

/// Context for `Backend::on_file_changed`.
pub struct ChangeContext<'a> {
    pub changed_files: &'a [PathBuf],
    pub metrics: &'a MetricsHandle,
    pub cancellation: &'a Cancellation,
}

/// Result of a file-change hook.
///
/// `RestartRequired` is the 0.9.0 behavior for source changes; weight/config
/// hot-swap may return `Reloaded`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChangeOutcome {
    RestartRequired,
    Reloaded,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancellation_is_shared_across_clones() {
        let cancellation = Cancellation::default();
        let clone = cancellation.clone();
        assert!(!clone.is_cancelled());
        cancellation.cancel();
        assert!(clone.is_cancelled());
    }

    #[test]
    fn model_config_exposes_nested_values_and_custom_keys() {
        let config = ModelConfig::new(serde_json::json!({
            "max_batch_size": 1,
            "custom": {
                "label": "parity",
                "nested": {"threshold": 7, "enabled": true},
                "tags": ["alpha", "beta"],
            },
        }));

        assert_eq!(config.len(), 2);
        assert!(!config.is_empty());
        assert_eq!(config.get("max_batch_size"), Some(&serde_json::json!(1)));
        let custom = config.get("custom").expect("custom key is preserved");
        assert_eq!(custom["label"], "parity");
        assert_eq!(custom["nested"]["threshold"], 7);
        assert_eq!(custom["nested"]["enabled"], true);
        assert_eq!(custom["tags"], serde_json::json!(["alpha", "beta"]));
        assert!(config.get("absent").is_none());
        assert_eq!(
            config.as_value().pointer("/custom/nested/threshold"),
            Some(&serde_json::json!(7)),
            "the whole document stays reachable"
        );
    }

    #[test]
    fn model_config_default_is_an_empty_view() {
        let config = ModelConfig::default();
        assert!(config.is_empty());
        assert_eq!(config.len(), 0);
        assert!(config.get("anything").is_none());
        assert_eq!(config.as_value(), &serde_json::json!({}));
    }

    #[test]
    fn model_config_non_mapping_views_have_no_keys() {
        let config = ModelConfig::new(serde_json::json!(["a", "b"]));
        assert!(config.is_empty());
        assert!(config.get("0").is_none());
        assert_eq!(config.as_value(), &serde_json::json!(["a", "b"]));
    }

    #[test]
    fn model_config_clones_share_the_parsed_document() {
        let config = ModelConfig::new(serde_json::json!({"custom": {"n": 1}}));
        let clone = config.clone();
        assert!(
            std::sync::Arc::ptr_eq(&config.values, &clone.values),
            "clones share the Arc instead of re-parsing"
        );
        assert_eq!(clone.get("custom"), Some(&serde_json::json!({"n": 1})));
    }

    #[test]
    fn stage_defaults_to_none_and_uses_the_python_strings() {
        let ctx = RequestContext::new(RequestMeta::default());
        assert_eq!(ctx.stage, None, "no stage before the pipeline starts");
        assert_eq!(PipelineStage::DecodeRequest.as_str(), "decode_request");
        assert_eq!(PipelineStage::Predict.as_str(), "predict");
        assert_eq!(PipelineStage::BatchPredict.as_str(), "batch_predict");
        assert_eq!(PipelineStage::EncodeResponse.as_str(), "encode_response");
        assert_eq!(
            PipelineStage::Predict.to_string(),
            "predict",
            "Display matches the Python ctx.stage string"
        );
    }

    #[test]
    fn stream_stats_default_to_none_and_accumulate_across_clones() {
        let mut ctx = RequestContext::new(RequestMeta::default());
        assert!(
            ctx.stream_stats.is_none(),
            "only a uni-stream run installs stats (Python parity)"
        );

        let stats = StreamStats::default();
        ctx.stream_stats = Some(stats.clone());
        let clone = ctx.clone();
        clone
            .stream_stats
            .as_ref()
            .expect("stats installed")
            .record_chunk(11);
        stats.record_chunk(7);
        let snapshot = ctx
            .stream_stats
            .as_ref()
            .expect("stats installed")
            .snapshot();
        assert_eq!(
            snapshot,
            StreamStatsSnapshot {
                chunks: 2,
                bytes: 18
            },
            "the handle is shared, so every clone sees the same totals"
        );
    }

    #[test]
    fn stream_stats_snapshot_is_a_plain_copy() {
        let stats = StreamStats::default();
        assert_eq!(stats.snapshot(), StreamStatsSnapshot::default());
        stats.record_chunk(3);
        let snapshot = stats.snapshot();
        stats.record_chunk(4);
        assert_eq!(snapshot.chunks, 1, "a snapshot does not track later chunks");
        assert_eq!(
            stats.snapshot(),
            StreamStatsSnapshot {
                chunks: 2,
                bytes: 7
            }
        );
    }

    #[test]
    fn request_mode_defaults_to_unary_and_survives_clones() {
        let ctx = RequestContext::new(RequestMeta::default());
        assert_eq!(ctx.mode, RequestMode::Unary);
        let mut clone = ctx.clone();
        clone.mode = RequestMode::Stream;
        assert_eq!(clone.mode, RequestMode::Stream);
        assert_eq!(
            ctx.mode,
            RequestMode::Unary,
            "the mode is a per-context value, not shared state"
        );
    }

    #[test]
    fn request_mode_projects_the_python_mode_strings() {
        assert_eq!(RequestMode::Unary.as_str(), Some("unary"));
        assert_eq!(RequestMode::Batch.as_str(), Some("batch"));
        assert_eq!(RequestMode::Stream.as_str(), Some("stream"));
        assert_eq!(RequestMode::Bidi.as_str(), Some("bidi"));
        assert_eq!(RequestMode::Decoupled.as_str(), Some("decoupled"));
        assert_eq!(RequestMode::ContinuousBatching.as_str(), Some("cb"));
        assert_eq!(
            RequestMode::Route.as_str(),
            None,
            "Python leaves ctx.mode unset on @route contexts"
        );
    }

    #[test]
    fn change_context_exposes_changed_files() {
        let paths = vec![PathBuf::from("weights.bin"), PathBuf::from("config.yaml")];
        let metrics = MetricsHandle::default();
        let cancellation = Cancellation::default();
        let ctx = ChangeContext {
            changed_files: &paths,
            metrics: &metrics,
            cancellation: &cancellation,
        };
        assert_eq!(ctx.changed_files.len(), 2);
        assert_eq!(ctx.changed_files[0], PathBuf::from("weights.bin"));
    }

    #[test]
    fn request_context_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<RequestContext>();
        assert_send_sync::<RequestState>();
    }

    #[test]
    fn state_is_shared_across_clones() {
        let ctx = RequestContext::new(RequestMeta::default());
        let clone = ctx.clone();
        clone.state.insert(String::from("from-clone"));
        assert_eq!(
            ctx.state.get::<String>().map(|value| (*value).clone()),
            Some("from-clone".to_string()),
            "a clone writes into the same per-request bag"
        );
        ctx.state.insert(7u32);
        assert_eq!(clone.state.get::<u32>().map(|value| *value), Some(7));
    }

    #[test]
    fn state_lookup_is_typed_and_never_a_downcast_error() {
        let ctx = RequestContext::new(RequestMeta::default());
        ctx.state.insert(42u32);
        ctx.state.insert(String::from("label"));
        assert_eq!(ctx.state.get::<u32>().map(|value| *value), Some(42));
        assert_eq!(
            ctx.state.get::<String>().map(|value| (*value).clone()),
            Some("label".to_string())
        );
        assert!(
            ctx.state.get::<Vec<u8>>().is_none(),
            "an absent type yields None, not a runtime downcast failure"
        );

        // Re-inserting the same type replaces the value.
        ctx.state.insert(7u32);
        assert_eq!(ctx.state.get::<u32>().map(|value| *value), Some(7));
        assert_eq!(ctx.state.len(), 2);
    }

    #[test]
    fn state_does_not_leak_between_requests() {
        let first = RequestContext::new(RequestMeta::default());
        let second = RequestContext::new(RequestMeta::default());
        first.state.insert(String::from("first"));
        assert!(second.state.get::<String>().is_none());
        assert!(second.state.is_empty());
    }

    #[test]
    fn state_debug_reports_the_entry_count_not_the_values() {
        let ctx = RequestContext::new(RequestMeta::default());
        ctx.state.insert(String::from("secret-payload"));
        let rendered = format!("{:?}", ctx.state);
        assert!(rendered.contains('1'), "{rendered}");
        assert!(
            !rendered.contains("secret-payload"),
            "type-erased values stay out of Debug output: {rendered}"
        );
        // The owning context keeps its derived Debug.
        let _ = format!("{ctx:?}");
    }

    fn meta_with(timestamp_ns: i64, deadline_unix_ns: Option<i64>) -> RequestMeta {
        RequestMeta {
            timestamp_ns,
            deadline_unix_ns,
            ..RequestMeta::default()
        }
    }

    fn now_unix_ns() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos() as i64)
            .unwrap_or_default()
    }

    #[test]
    fn elapsed_ms_is_nonnegative_right_after_construction() {
        let ctx = RequestContext::new(meta_with(now_unix_ns(), None));
        assert!(ctx.elapsed_ms() >= 0.0, "{}", ctx.elapsed_ms());
    }

    #[test]
    fn elapsed_ms_increases_with_time() {
        let ctx = RequestContext::new(meta_with(now_unix_ns(), None));
        let first = ctx.elapsed_ms();
        std::thread::sleep(std::time::Duration::from_millis(5));
        assert!(ctx.elapsed_ms() > first);
    }

    #[test]
    fn clones_keep_measuring_from_the_original_request_start() {
        // The stream pipeline hands the backend a clone mid-request; timing
        // must not restart at the clone (Python parity: the clone shares
        // `meta`, including `timestamp_ns`).
        let started_ns = now_unix_ns() - 50_000_000;
        let ctx = RequestContext::new(meta_with(started_ns, None));
        let snapshot = ctx.clone();
        assert!(snapshot.elapsed_ms() >= 50.0, "{}", snapshot.elapsed_ms());
    }

    #[test]
    fn deadline_remaining_ms_is_none_without_a_deadline() {
        let ctx = RequestContext::new(meta_with(now_unix_ns(), None));
        assert_eq!(ctx.deadline_remaining_ms(), None);
        assert_eq!(
            RequestContext::default().deadline_remaining_ms(),
            None,
            "the default context is unbounded"
        );
    }

    #[test]
    fn deadline_remaining_ms_is_positive_before_the_deadline() {
        let ctx = RequestContext::new(meta_with(1, Some(now_unix_ns() + 1_000_000_000)));
        let remaining = ctx.deadline_remaining_ms().expect("deadline is set");
        assert!(remaining > 0.0 && remaining <= 1000.0, "{remaining}");
    }

    #[test]
    fn deadline_remaining_ms_is_negative_after_the_deadline() {
        let ctx = RequestContext::new(meta_with(1, Some(now_unix_ns() - 1_000_000_000)));
        let remaining = ctx.deadline_remaining_ms().expect("deadline is set");
        assert!(remaining < 0.0, "{remaining}");
    }
}
