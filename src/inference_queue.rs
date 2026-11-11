use crate::config::ModelConfig;
use crate::error::AppError;
use crate::metrics::prometheus;
use crate::proto::liteserver as pb;
use crate::registry::types::WorkerInfo;
use crate::sequence::SequenceRegistry;
use crate::transport::zmq::WorkerZmqClient;
use bytes::Bytes;
use dashmap::DashMap;
use std::collections::BinaryHeap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, Notify};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

/// Pre-sized key for model_version lookups — single allocation, no reallocation.
/// Uses null-byte separator (\x00) which cannot appear in validated model names or versions.
/// Used on the hot path (try_submit / has_queue) to avoid repeated format! overhead.
#[inline]
pub fn model_version_key(model: &str, version: &str) -> String {
    let mut key = String::with_capacity(model.len() + 1 + version.len());
    key.push_str(model);
    key.push('\x00');
    key.push_str(version);
    key
}

/// Parse a model_version key back into (model_name, version).
/// The separator is \x00 which cannot appear in validated identifiers.
#[inline]
pub fn parse_model_version_key(key: &str) -> (&str, &str) {
    let mut parts = key.splitn(2, '\x00');
    (parts.next().unwrap_or(""), parts.next().unwrap_or(""))
}

/// Compute jittered max_requests to prevent thundering herd on worker recycle.
/// When jitter > 0, the actual threshold is `max_requests ± random(0, jitter)`.
/// When max_requests is 0 (disabled) or jitter is 0, returns the original value.
pub fn compute_jittered_max_requests(max_requests: usize, jitter: usize) -> usize {
    if max_requests == 0 || jitter == 0 {
        return max_requests;
    }
    use rand::Rng;
    let offset = rand::thread_rng().gen_range(-(jitter as i64)..=(jitter as i64));
    (max_requests as i64 + offset).max(1) as usize
}

/// A single item waiting in the inference queue.
pub struct QueueItem {
    pub uid: String,
    pub data: Bytes, // Request body bytes (JSON or raw; zero-copy shared buffer)
    pub meta: Option<Arc<pb::RequestMeta>>, // shared via Arc (refcount-cloned)
    pub response_tx: oneshot::Sender<pb::Response>,
    /// RAII decrement for the per-version in-flight counter, attached by
    /// [`InferenceQueue::try_submit`] on acceptance. Drops with the item —
    /// after its response is sent, or when the item is discarded — so no
    /// completion path can leak the count (§4.2 graceful drain).
    pub inflight_guard: Option<InflightGuard>,
    /// Enqueue time (P2-1 scaling metric): sampled for queue_wait_seconds at
    /// first dispatch.
    pub enqueued_at: Instant,
    /// G6: synthetic warmup traffic (P-WARM). Batch-level dispatch metrics
    /// (latency histogram / batch size / per-worker inference totals) skip
    /// all-warmup batches so cold-start dummy inferences never pollute the
    /// series that exist to expose first-request spikes on real traffic.
    /// Process-internal bookkeeping — never crosses the wire.
    pub is_warmup: bool,
    /// Collector-side queue-depth count, created when the collector takes
    /// the item off the channel. Dropped (→ dec) at dispatch start, or with
    /// the item on any early exit — including the collector's `batch` Vec
    /// being dropped by an abort, which used to leak the gauge.
    pub queue_depth_guard: Option<QueueDepthGuard>,
    /// Request span captured at submit. The dispatcher records the chosen
    /// worker and attempt on it once selection is final, so the request's one
    /// span carries observability fields the transport cannot know. Internal
    /// and test traffic leaves it `None`.
    pub request_span: Option<tracing::Span>,
    /// Attempt cancellation token. A cancelled or dropped waiter must not
    /// consume worker compute, so the collector prunes these items exactly as
    /// it prunes closed response channels. Internal and test traffic leaves it
    /// `None`.
    pub cancellation: Option<CancellationToken>,
}

impl QueueItem {
    /// True once nobody can receive this item's response: the waiter dropped
    /// the channel or the request's cancellation token fired.
    fn is_abandoned(&self) -> bool {
        self.response_tx.is_closed()
            || self
                .cancellation
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
    }
}

/// RAII pair for the collector's dequeue-side queue-depth count
/// (`liteserver_queue_depth`): construction increments, drop decrements.
/// Every exit shape — dispatch (taken at send_batch start), queue-timeout
/// reject, waiter-gone drop, collector abort with buffered items — releases
/// the count with no call-site bookkeeping ([`InflightGuard`] parity).
pub struct QueueDepthGuard {
    model: String,
    version: String,
}

impl QueueDepthGuard {
    fn new(model: &str, version: &str) -> Self {
        prometheus::inc_queue_depth(model, version);
        Self {
            model: model.to_string(),
            version: version.to_string(),
        }
    }
}

impl Drop for QueueDepthGuard {
    fn drop(&mut self) {
        prometheus::dec_queue_depth(&self.model, &self.version);
    }
}

/// Decrements the per-version in-flight counter and the
/// `liteserver_in_flight_requests` gauge on drop (§4.2 + P2-1 扩缩指标).
pub struct InflightGuard {
    counter: Arc<AtomicUsize>,
    model: String,
    version: String,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::Relaxed);
        prometheus::dec_in_flight(&self.model, &self.version);
    }
}

/// Error types for queue operations.
#[derive(Debug)]
pub enum QueueError {
    Closed,
    NotFound,
    Full,
    /// B3 direct-mode: `x-lite-worker-id` named a worker that does not exist or
    /// is currently ejected. Rejected at submit so a bad pin fails fast with a
    /// clear error (HTTP 400 / gRPC InvalidArgument) instead of silently
    /// rerouting deep in the collector.
    InvalidWorker(String),
    /// Every worker process of the version has exited (crash monitor
    /// observed; no live peer can ever reply). Rejected at submit so the
    /// request fails fast (HTTP 503 / gRPC Unavailable) instead of hanging
    /// until request_timeout on a dead PAIR socket.
    NoLiveWorkers(String),
}

impl std::fmt::Display for QueueError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            QueueError::Closed => write!(f, "queue closed"),
            QueueError::NotFound => write!(f, "queue not found for model"),
            QueueError::Full => write!(f, "queue full"),
            QueueError::InvalidWorker(msg) => write!(f, "invalid direct worker pin: {msg}"),
            QueueError::NoLiveWorkers(msg) => write!(f, "{msg}"),
        }
    }
}

// ===== Outlier Detection (inspired by Envoy) =====

/// Per-worker ejection state.
struct EjectedWorker {
    ejected_at: Instant,
    /// false = Open（熔断中，不可选）；true = HalfOpen（退避期满，试探放行——
    /// 一次失败立即以更久退避重熔断，一次成功即闭合并清零退避级数）。
    half_open: bool,
}

/// Per-worker outlier detection tracking.
struct WorkerOutlier {
    consecutive_errors: AtomicUsize,
    /// 连续熔断级数：无成功闭合的累计熔断次数。退避时长 =
    /// `min(base × 2^(series−1), max_timeout)`（sgl-router 清单：指数退避）。
    ejection_series: AtomicUsize,
    ejected: Mutex<Option<EjectedWorker>>,
    /// RN-7 (D11): consecutive health-kill escalations without an intervening
    /// successful probe. Deliberately NOT cleared by `reset` (respawn) — the
    /// whole point is bounding kill+respawn loops across replacements; only a
    /// demonstrated-healthy worker (record_success) ends the streak.
    consecutive_kills: AtomicUsize,
    /// Process liveness (set by the worker monitor on Crash/Killed). Unlike
    /// ejection this NEVER time-recovers: a dead process stays unroutable
    /// until `reset` (its replacement has spawned). Kept separate from the
    /// circuit breaker so health probing / kill escalation keep their
    /// existing semantics for dead workers.
    dead: AtomicBool,
    /// Rolling-recycle claim (max_requests budget crossed): the slot is
    /// draining/stopping for a planned replacement. Deliberately separate
    /// from the ejection circuit — no backoff, never half-open, and the
    /// status coordinator (which reads `is_ejected` only) keeps the version
    /// Ready while the sibling slots serve. Routing avoids the slot
    /// explicitly via `is_recycling`. Cleared by `reset` (replacement up)
    /// or `release_recycle` (recycle failed → falls back to a plain
    /// ejection so the impairment stays visible).
    recycling: AtomicBool,
    /// In-flight streams on this slot (SSE/WS/gRPC/bidi/decoupled/ensemble —
    /// everything that bypasses the queue and is therefore invisible to the
    /// batch inflight counters). The recycle drain waits on this reaching
    /// zero (bounded by the drain timeout) so a rolling recycle does not
    /// kill streams mid-flight. Paired inc/dec via
    /// [`crate::streaming::StreamInflightGuard`]; `dec` saturates at 0 so an
    /// unpaired call can never wrap the counter and block the drain forever.
    stream_inflight: AtomicUsize,
}

/// Configurable outlier-ejection parameters (§3). `Default` preserves the prior
/// hardcoded behavior, so existing `OutlierState::new` callers are unaffected.
#[derive(Clone)]
pub struct EjectionConfig {
    /// Consecutive errors before a worker is ejected. 0 = never eject.
    pub error_threshold: usize,
    /// Base ejection duration before the first half-open probe. Subsequent
    /// ejections without a successful close back off exponentially:
    /// `min(timeout × 2^(series−1), max_timeout)`.
    pub timeout: Duration,
    /// Max % of workers ejectable at once (1-100).
    pub max_percent: usize,
    /// Cap for the exponential ejection backoff (per-worker 熔断器, B1).
    pub max_timeout: Duration,
    /// Max % of workers that may roll-recycle at once (1-100); the concurrent
    /// claim cap is `(workers × percent / 100).max(1)`, mirroring
    /// `max_percent`. Not ejection-driven, but carried here because this is
    /// the single config bag [`OutlierState::with_config`] receives.
    pub recycle_max_percent: usize,
}

impl Default for EjectionConfig {
    fn default() -> Self {
        Self {
            error_threshold: 3,
            timeout: Duration::from_secs(30),
            max_percent: 50,
            max_timeout: Duration::from_secs(300),
            recycle_max_percent: 10,
        }
    }
}

/// Shared outlier detection state for a model version's workers.
pub struct OutlierState {
    workers: Vec<WorkerOutlier>,
    /// Rolling-recycle concurrency ticket: how many slots are currently
    /// claimed for recycle. Bounded by `max_recycling` — without the bound,
    /// uniform load crosses every slot's max_requests budget together
    /// (jitter=0), all slots get claimed, routing finds no active worker and
    /// falls back to a slot whose process is mid-respawn: the send out-waits
    /// its sndtimeo and the client sees EAGAIN (model_not_ready). A refused
    /// claim keeps the crossed budget, so the next completion retries and
    /// recycles self-pace instead of herding.
    recycling_claims: AtomicUsize,
    /// Max concurrent recycle claims: `(workers × recycle_max_percent /
    /// 100).max(1)` — the ejection_max_percent formula, so a tiny fleet
    /// still recycles one slot at a time.
    max_recycling: usize,
    // Precomputed thresholds (read-only after construction)
    consecutive_threshold: usize,
    base_ejection_time: Duration,
    max_ejection_percent: usize,
    max_ejection_time: Duration,
}

impl OutlierState {
    /// Default ejection parameters (threshold 3, 30s, 50%) — prior behavior.
    pub fn new(num_workers: usize) -> Self {
        Self::with_config(num_workers, &EjectionConfig::default())
    }

    /// Configurable ejection parameters (§3). `error_threshold == 0` disables ejection.
    pub fn with_config(num_workers: usize, config: &EjectionConfig) -> Self {
        Self {
            workers: (0..num_workers)
                .map(|_| WorkerOutlier {
                    consecutive_errors: AtomicUsize::new(0),
                    ejection_series: AtomicUsize::new(0),
                    ejected: Mutex::new(None),
                    consecutive_kills: AtomicUsize::new(0),
                    dead: AtomicBool::new(false),
                    recycling: AtomicBool::new(false),
                    stream_inflight: AtomicUsize::new(0),
                })
                .collect(),
            recycling_claims: AtomicUsize::new(0),
            max_recycling: (num_workers * config.recycle_max_percent / 100).max(1),
            consecutive_threshold: config.error_threshold,
            base_ejection_time: config.timeout,
            max_ejection_percent: config.max_percent,
            // 防御：上限不得小于 base（配置失误时退化为固定退避）。
            max_ejection_time: config.max_timeout.max(config.timeout),
        }
    }

    /// 第 `series` 次连续熔断的退避时长：`base × 2^(series−1)`，封顶 max。
    /// 指数封顶 2^20——再高也被 max 截断，且避免 Duration::mul_f64 溢出 panic。
    fn backoff(&self, series: usize) -> Duration {
        let shift = series.saturating_sub(1).min(20) as i32;
        self.base_ejection_time
            .mul_f64(2f64.powi(shift))
            .min(self.max_ejection_time)
    }

    /// Record a successful request — reset consecutive error count. A success
    /// while half-open closes the circuit: ejection cleared AND the backoff
    /// series reset, so the next ejection starts from the base timeout again.
    pub fn record_success(&self, worker_idx: usize) {
        if let Some(w) = self.workers.get(worker_idx) {
            w.consecutive_errors.store(0, Ordering::Relaxed);
            // RN-7: a healthy probe ends the kill streak.
            w.consecutive_kills.store(0, Ordering::Relaxed);
            let mut guard = w.ejected.lock().unwrap_or_else(|e| e.into_inner());
            if matches!(*guard, Some(ref e) if e.half_open) {
                *guard = None;
                w.ejection_series.store(0, Ordering::Relaxed);
                info!("Worker {worker_idx} circuit closed after a successful half-open probe");
            }
        }
    }

    /// Current consecutive error count for a worker (0 for unknown index).
    pub fn consecutive_errors(&self, worker_idx: usize) -> usize {
        self.workers
            .get(worker_idx)
            .map(|w| w.consecutive_errors.load(Ordering::Relaxed))
            .unwrap_or(0)
    }

    /// RN-7 (D11): consecutive health-kill escalations without an intervening
    /// successful probe.
    pub fn consecutive_kills(&self, worker_idx: usize) -> usize {
        self.workers
            .get(worker_idx)
            .map(|w| w.consecutive_kills.load(Ordering::Relaxed))
            .unwrap_or(0)
    }

    /// RN-7: count a kill escalation (see consecutive_kills for the reset rule).
    pub fn record_kill(&self, worker_idx: usize) {
        if let Some(w) = self.workers.get(worker_idx) {
            w.consecutive_kills.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Zero the consecutive error count without touching ejection state.
    /// Used after escalating to kill+respawn so the kill signal is not    /// re-sent every probe interval while the replacement starts.
    pub fn reset_error_count(&self, worker_idx: usize) {
        if let Some(w) = self.workers.get(worker_idx) {
            w.consecutive_errors.store(0, Ordering::Relaxed);
        }
    }

    /// Clear error count AND ejection state — used when the worker's process
    /// has been replaced (respawn), so the new process starts clean.
    pub fn reset(&self, worker_idx: usize) {
        if let Some(w) = self.workers.get(worker_idx) {
            w.consecutive_errors.store(0, Ordering::Relaxed);
            w.ejection_series.store(0, Ordering::Relaxed);
            // The replacement process is alive: clear liveness too.
            w.dead.store(false, Ordering::Relaxed);
            // A completed rolling recycle ends here as well — return the
            // concurrency ticket so a crossed sibling may claim next.
            if w.recycling.swap(false, Ordering::Relaxed) {
                self.recycling_claims.fetch_sub(1, Ordering::SeqCst);
            }
            let mut guard = w.ejected.lock().unwrap_or_else(|e| e.into_inner());
            *guard = None;
        }
    }

    /// Claim a slot for rolling recycle (max_requests budget crossed). One-shot:
    /// returns false when the slot is already recycling, ejected, or dead —
    /// those already have a recovery path, a second claim would only
    /// double-signal. Also returns false when `max_recycling` tickets are
    /// already taken: the caller keeps the crossed budget and retries on the
    /// next completion, so recycles self-pace instead of herding every slot
    /// out of rotation at once.
    /// The claim is NOT an ejection: routing avoids the slot
    /// explicitly via `is_recycling`, while the circuit breaker (and with it
    /// the status coordinator's Degraded derivation and the half-open probe)
    /// is untouched.
    pub fn claim_recycle(&self, worker_idx: usize) -> bool {
        let Some(w) = self.workers.get(worker_idx) else {
            return false;
        };
        if w.dead.load(Ordering::Relaxed) {
            return false;
        }
        // Hold the ejection guard while claiming so a concurrent record_error
        // cannot open the circuit on a slot that is about to drain anyway.
        let guard = w.ejected.lock().unwrap_or_else(|e| e.into_inner());
        if guard.is_some() {
            return false;
        }
        if w.recycling.swap(true, Ordering::Relaxed) {
            return false;
        }
        // Cross-slot gate AFTER the per-slot flag, rolled back on refusal: the
        // fetch_update is the single atomic decision point, so concurrent
        // claims on different slots cannot both win the ticket.
        let ticket = self
            .recycling_claims
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |c| {
                (c < self.max_recycling).then_some(c + 1)
            });
        if ticket.is_err() {
            w.recycling.store(false, Ordering::Relaxed);
            return false;
        }
        info!("Worker {worker_idx} claimed for rolling recycle");
        true
    }

    /// Is a rolling recycle in flight for the slot? (false for unknown index)
    /// Routing must avoid the slot (its process is draining/stopped); the
    /// status coordinator must NOT — it reads `is_ejected`, which a recycle
    /// never sets.
    pub fn is_recycling(&self, worker_idx: usize) -> bool {
        self.workers
            .get(worker_idx)
            .map(|w| w.recycling.load(Ordering::Relaxed))
            .unwrap_or(false)
    }

    /// In-flight stream count for the slot (0 for unknown index). Read by the
    /// recycle drain: a slot is fully drained only when its batches AND its
    /// streams are done.
    pub fn stream_inflight(&self, worker_idx: usize) -> usize {
        self.workers
            .get(worker_idx)
            .map(|w| w.stream_inflight.load(Ordering::Relaxed))
            .unwrap_or(0)
    }

    /// A stream opened on the slot. Unknown index is a no-op (stale pick
    /// after a fleet shrink) — the stream proceeds uncounted rather than
    /// panicking the request path.
    pub fn stream_inflight_inc(&self, worker_idx: usize) {
        if let Some(w) = self.workers.get(worker_idx) {
            w.stream_inflight.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// A stream on the slot ended (any exit: terminal frame, disconnect,
    /// timeout, panic, worker EOF). Saturates at 0 — an unpaired dec must
    /// never wrap the counter (that would block the recycle drain forever).
    pub fn stream_inflight_dec(&self, worker_idx: usize) {
        if let Some(w) = self.workers.get(worker_idx) {
            let _ = w
                .stream_inflight
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |c| {
                    Some(c.saturating_sub(1))
                });
        }
    }

    /// Is the rolling-recycle concurrency ticket fully taken? Diagnostics
    /// for a refused [`Self::claim_recycle`] (the one-shot "waiting for a
    /// recycle ticket" log in `check_worker_budget`).
    pub fn recycle_ticket_taken(&self) -> bool {
        self.recycling_claims.load(Ordering::Relaxed) >= self.max_recycling
    }

    /// Recycle failed (the replacement did not start): drop the claim and fall
    /// back to a plain force-ejection so the impairment stays visible to the
    /// status coordinator and the circuit's half-open probe keeps a recovery
    /// path.
    pub fn release_recycle(&self, worker_idx: usize) {
        if let Some(w) = self.workers.get(worker_idx) {
            if w.recycling.swap(false, Ordering::Relaxed) {
                self.recycling_claims.fetch_sub(1, Ordering::SeqCst);
            }
        }
        self.force_eject(worker_idx);
    }

    /// Mark the worker's process as dead (crash monitor observed a non-clean
    /// exit). Routing must skip dead workers; unlike ejection there is no
    /// time-based recovery — only `reset` (a spawned replacement) revives the
    /// slot. Deliberately does NOT eject: the health checker's kill+respawn
    /// escalation must keep observing the dead worker.
    pub fn mark_dead(&self, worker_idx: usize) {
        if let Some(w) = self.workers.get(worker_idx) {
            if !w.dead.swap(true, Ordering::Relaxed) {
                info!("Worker {worker_idx} marked dead (process exited); excluded from routing");
            }
        }
    }

    /// Force-eject a worker, bypassing the error-count threshold (G2): used
    /// when a respawned replacement fails its re-warm, and by rolling recycle
    /// to stop routing to a slot being drained. Chosen over
    /// `mark_dead` deliberately — the status coordinator derives Degraded
    /// from ejection only, and the circuit's half-open probe keeps a natural
    /// recovery path (a later real request re-warms the slot lazily), while
    /// `mark_dead` would show a misleading Ready and never recover without
    /// operator action. Not outlier-driven, so neither the threshold nor the
    /// max-ejection-percent cap applies. Returns `true` when this call
    /// performed the ejection (mirrors `record_error` for metric pairing).
    pub fn force_eject(&self, worker_idx: usize) -> bool {
        let Some(w) = self.workers.get(worker_idx) else {
            return false;
        };
        let mut guard = w.ejected.lock().unwrap_or_else(|e| e.into_inner());
        if guard.is_some() {
            return false;
        }
        let series = w.ejection_series.fetch_add(1, Ordering::Relaxed) + 1;
        *guard = Some(EjectedWorker {
            ejected_at: Instant::now(),
            half_open: false,
        });
        info!(
            "Worker {worker_idx} force-ejected (series {series}, backoff {:?})",
            self.backoff(series)
        );
        true
    }

    /// Can this slot take traffic right now — neither ejected (circuit open)
    /// nor dead (process exited)?
    ///
    /// The single predicate behind "how many workers are left", which drives
    /// the version's serving state (`reconcile_version_status`): `Ready` when
    /// every slot is usable, `Impaired` when some are, `Degraded` when none
    /// are. `is_ejected` alone is not enough — the crash monitor marks a slot
    /// dead without ejecting it (`mark_dead` deliberately leaves the circuit
    /// alone so the health checker can keep observing it), so counting only
    /// ejections reports a version as fully healthy while every request to it
    /// fails on the dead slot.
    pub fn is_usable(&self, worker_idx: usize) -> bool {
        !self.is_ejected(worker_idx) && !self.is_dead(worker_idx)
    }

    /// Is the worker's process known to be dead? (false for unknown index)
    pub fn is_dead(&self, worker_idx: usize) -> bool {
        self.workers
            .get(worker_idx)
            .map(|w| w.dead.load(Ordering::Relaxed))
            .unwrap_or(false)
    }

    /// Every worker's process is dead — submissions must fail fast instead
    /// of routing to a peer that can never reply. False when the model has
    /// no workers (that case has its own "no workers available" path).
    pub fn all_dead(&self) -> bool {
        !self.workers.is_empty() && self.workers.iter().all(|w| w.dead.load(Ordering::Relaxed))
    }

    /// Record an error — increment the consecutive error count, ejecting the
    /// worker at the threshold. Returns `true` only when this call newly
    /// ejects the worker, so callers can record the per-(model, version)
    /// ejection metric exactly once (§4.6).
    ///
    /// 半开特例（熔断器）：半开态的试探请求失败 → 立即重熔断（不等阈值），
    /// 退避级数 +1（指数退避拉长），同样返回 `true`（新熔断事件）。
    pub fn record_error(&self, worker_idx: usize) -> bool {
        let w = match self.workers.get(worker_idx) {
            Some(w) => w,
            None => return false,
        };
        {
            let mut guard = w.ejected.lock().unwrap_or_else(|e| e.into_inner());
            if matches!(*guard, Some(ref e) if e.half_open) {
                let series = w.ejection_series.fetch_add(1, Ordering::Relaxed) + 1;
                *guard = Some(EjectedWorker {
                    ejected_at: Instant::now(),
                    half_open: false,
                });
                w.consecutive_errors.store(0, Ordering::Relaxed);
                info!(
                    "Worker {worker_idx} circuit re-opened after a failed half-open probe \
                     (series {series}, backoff {:?})",
                    self.backoff(series)
                );
                return true;
            }
            // Open 中的 worker 不经正常挑选（仅 all-ejected 兜底路径可达）——
            // 失败只计数，不改变既有熔断。
            if guard.is_some() {
                w.consecutive_errors.fetch_add(1, Ordering::Relaxed);
                return false;
            }
        }
        let count = w.consecutive_errors.fetch_add(1, Ordering::Relaxed) + 1;
        // threshold == 0 ⇒ outlier ejection disabled (§3).
        self.consecutive_threshold > 0
            && count >= self.consecutive_threshold
            && self.maybe_eject(worker_idx)
    }

    /// Eject a worker if not already ejected and below max ejection percent.
    /// Returns `true` when this call performed the ejection.
    fn maybe_eject(&self, worker_idx: usize) -> bool {
        let w = &self.workers[worker_idx];
        let mut guard = w.ejected.lock().unwrap_or_else(|e| e.into_inner());
        if guard.is_some() {
            return false; // already ejected
        }
        // Count currently ejected workers (non-blocking, approximate is fine)
        let mut ejected_count = 0;
        for (i, other) in self.workers.iter().enumerate() {
            if i == worker_idx {
                continue;
            }
            let is_ej = match other.ejected.try_lock() {
                Ok(g) => g.is_some(),
                Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner().is_some(),
                Err(std::sync::TryLockError::WouldBlock) => false,
            };
            if is_ej {
                ejected_count += 1;
            }
        }
        let max_ejected = (self.workers.len() * self.max_ejection_percent / 100).max(1);
        if ejected_count < max_ejected {
            let series = w.ejection_series.fetch_add(1, Ordering::Relaxed) + 1;
            *guard = Some(EjectedWorker {
                ejected_at: Instant::now(),
                half_open: false,
            });
            info!(
                "Worker {worker_idx} ejected after {} consecutive errors (series {series}, backoff {:?})",
                self.consecutive_threshold,
                self.backoff(series)
            );
            return true;
        }
        false
    }

    /// Check if a worker is currently ejected, recovering if ejection time has passed.
    ///
    /// 熔断语义：Open 退避期满 → 转 HalfOpen（返回 false = 可试探，错误计数清零
    /// 让试探独立计）；HalfOpen 返回 false（试探放行中）；Open 未期满 → true。
    /// 注意 HalfOpen 不等于恢复——试探结果由 record_success/record_error 收口。
    pub fn is_ejected(&self, worker_idx: usize) -> bool {
        let w = match self.workers.get(worker_idx) {
            Some(w) => w,
            None => return false,
        };
        let mut guard = w.ejected.lock().unwrap_or_else(|e| e.into_inner());
        match *guard {
            None => false,
            Some(ref e) if e.half_open => false,
            Some(ref e) => {
                let series = w.ejection_series.load(Ordering::Relaxed);
                if e.ejected_at.elapsed() >= self.backoff(series) {
                    *guard = Some(EjectedWorker {
                        ejected_at: e.ejected_at,
                        half_open: true,
                    });
                    w.consecutive_errors.store(0, Ordering::Relaxed);
                    false
                } else {
                    true
                }
            }
        }
    }

    /// Count currently active (non-ejected) workers.
    pub fn active_count(&self) -> usize {
        let mut count = 0;
        for w in &self.workers {
            let guard = w.ejected.lock().unwrap_or_else(|e| e.into_inner());
            if guard.is_none() {
                count += 1;
            }
        }
        count
    }
}

/// Signal to kill + respawn a single worker (health-check kill escalation,
/// or rolling recycle when `graceful` is set).
#[derive(Debug)]
pub struct RespawnSignal {
    pub model_name: String,
    pub version: String,
    pub worker_id: u32,
    /// Metric/log label identifying the trigger (e.g. "health_check").
    pub reason: &'static str,
    /// Teardown mode. true (rolling recycle of a healthy, drained worker):
    /// send the ZMQ stop message and wait out kill_timeout. false
    /// (health-check kill escalation against a possibly-hung worker):
    /// kill-only — a stop sent to a hung peer would be replayed to the
    /// replacement on the reused bound socket.
    pub graceful: bool,
}

// ===== P-FLOW B1 (§4.0.9): priority-aware bounded channel =====
//
// A multi-producer, single-consumer channel that dispatches the HIGHEST-priority
// pending item first (ties broken FIFO by insertion sequence). It is a faithful
// drop-in for the previous `mpsc::channel<QueueItem>`: same `try_send`/`recv`/
// `len`/close surface, so the batch collector is unchanged except for the
// `rx.recv()`/`rx.len()` call sites. With all items at the default priority 0
// (no `x-lite-priority` header) the heap degenerates to plain FIFO, so existing
// behaviour is preserved.

/// A queue item tagged with its scheduling priority and insertion sequence.
struct OrdItem {
    /// Higher value = dispatched first (Triton `priority_levels` semantics;
    /// parsed from the `x-lite-priority` request header, default 0).
    priority: i32,
    /// Monotonic insertion counter — FIFO tiebreak within a priority.
    seq: u64,
    item: QueueItem,
}

impl Ord for OrdItem {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Higher priority first; equal priority → lower seq (older) first.
        self.priority
            .cmp(&other.priority)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}
impl PartialOrd for OrdItem {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for OrdItem {
    fn eq(&self, other: &Self) -> bool {
        self.priority == other.priority && self.seq == other.seq
    }
}
impl Eq for OrdItem {}

struct PriorityInner {
    heap: Mutex<BinaryHeap<OrdItem>>,
    cap: usize,
    seq: AtomicU64,
    /// Live sender count; reaching 0 signals close (recv returns `None` once
    /// drained), mirroring `mpsc` so the batch collector self-exits on drain.
    senders: AtomicUsize,
    notify: Notify,
}

/// Producer handle (cloned per `try_submit`, like `mpsc::Sender`).
pub(crate) struct PrioritySender {
    inner: Arc<PriorityInner>,
}

/// Consumer handle held by the batch-collector task.
pub(crate) struct PriorityReceiver {
    inner: Arc<PriorityInner>,
}

/// Create a bounded priority channel with the given capacity (min 1).
pub(crate) fn priority_channel(cap: usize) -> (PrioritySender, PriorityReceiver) {
    let inner = Arc::new(PriorityInner {
        heap: Mutex::new(BinaryHeap::new()),
        cap: cap.max(1),
        seq: AtomicU64::new(0),
        senders: AtomicUsize::new(1),
        notify: Notify::new(),
    });
    (
        PrioritySender {
            inner: inner.clone(),
        },
        PriorityReceiver { inner },
    )
}

impl PrioritySender {
    /// Push `item` at `priority`. Returns `Full` at capacity, mirroring
    /// `mpsc::Sender::try_send`.
    fn try_send(&self, item: QueueItem, priority: i32) -> Result<(), QueueError> {
        let mut heap = self.inner.heap.lock().unwrap_or_else(|e| e.into_inner());
        if heap.len() >= self.inner.cap {
            return Err(QueueError::Full);
        }
        let seq = self.inner.seq.fetch_add(1, Ordering::Relaxed);
        heap.push(OrdItem {
            priority,
            seq,
            item,
        });
        drop(heap);
        self.inner.notify.notify_one();
        Ok(())
    }
}

impl Clone for PrioritySender {
    fn clone(&self) -> Self {
        self.inner.senders.fetch_add(1, Ordering::Relaxed);
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl Drop for PrioritySender {
    fn drop(&mut self) {
        if self.inner.senders.fetch_sub(1, Ordering::Relaxed) == 1 {
            // Last sender gone → wake a parked consumer so it observes close.
            self.inner.notify.notify_one();
        }
    }
}

impl PriorityReceiver {
    /// Pop the highest-priority pending item, or `None` once all senders have
    /// dropped and the queue is drained.
    async fn recv(&self) -> Option<QueueItem> {
        loop {
            // Register interest BEFORE checking state so a push or close that
            // happens between the heap check and the await is not lost.
            let notified = self.inner.notify.notified();
            if let Some(ord) = self
                .inner
                .heap
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pop()
            {
                return Some(ord.item);
            }
            if self.inner.senders.load(Ordering::Relaxed) == 0 {
                return None;
            }
            notified.await;
        }
    }

    fn len(&self) -> usize {
        self.inner
            .heap
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }
}

/// Parse the request's scheduling priority from its `x-lite-priority` header
/// (default 0). Consumed here in B1; P8-1 only defined the field.
///
/// The header is client-controlled, so positive values are clamped to 0: a
/// client may only *de*prioritize itself, never preempt default-priority
/// traffic (an unbounded range would be a deterministic starvation
/// primitive). Positive slots stay reserved for server-internal scheduling.
fn item_priority(item: &QueueItem) -> i32 {
    item.meta
        .as_ref()
        .and_then(|m| m.headers.get("x-lite-priority"))
        .and_then(|v| v.parse::<i32>().ok())
        .map(|p| p.min(0))
        .unwrap_or(0)
}

/// B3 direct-mode: parse the `x-lite-worker-id` pin off one item's meta headers
/// (malformed values drop to `None` = no pin, hints are best-effort).
fn direct_pin(item: &QueueItem) -> Option<usize> {
    item.meta
        .as_ref()
        .and_then(|m| m.headers.get("x-lite-worker-id"))
        .and_then(|v| v.parse::<u32>().ok())
        .map(|v| v as usize)
}

/// Batch-level direct pin: `Some(w)` when every pin-carrying item agrees on
/// worker `w` (items without a pin don't vote). Conflicting pins → `None`
/// (fall back to normal selection — batches are not split for pins).
fn batch_direct_pin(batch: &[QueueItem]) -> Option<usize> {
    let mut pins = batch.iter().filter_map(direct_pin);
    let first = pins.next()?;
    if pins.all(|p| p == first) {
        Some(first)
    } else {
        warn!("conflicting x-lite-worker-id pins within one batch — falling back to normal worker selection");
        None
    }
}

/// P-FLOW B1 (§4.0.9): reject a request that waited past `queue_timeout` by
/// replying 503 (numeric `status.message` maps to HTTP 503 / gRPC Unavailable
/// in both handlers) and dropping it. The item's `InflightGuard` decrements the
/// in-flight counter on drop.
fn reject_queue_timeout(item: QueueItem) {
    debug!(
        uid = %item.uid,
        waited_secs = item.enqueued_at.elapsed().as_secs_f64(),
        "queue timeout REJECT"
    );
    let _ = item.response_tx.send(pb::Response {
        uid: item.uid.clone(),
        payload: Some(pb::response::Payload::Single(pb::SingleResponse {
            status: Some(pb::Status {
                code: "Error".to_string(),
                message: "503".to_string(),
            }),
            ..Default::default()
        })),
        metrics: None,
    });
}

/// If queue-timeout REJECT is armed and `item` has waited past the deadline,
/// reject it and return `None`; otherwise return `Some(item)`.
/// M4: the reject path releases the item's [`QueueDepthGuard`] with it (the
/// item never reaches the dispatch point, the only other release).
fn check_queue_timeout(
    item: QueueItem,
    queue_timeout: Duration,
    action: crate::config::QueueTimeoutAction,
) -> Option<QueueItem> {
    if queue_timeout > Duration::ZERO
        && action == crate::config::QueueTimeoutAction::Reject
        && item.enqueued_at.elapsed() > queue_timeout
    {
        reject_queue_timeout(item);
        None
    } else {
        Some(item)
    }
}

/// A8 (leak-gap-audit-0821): drop an item whose waiter is already gone —
/// the gateway's per-request deadline fired first and dropped `response_rx`
/// (or the client disconnected). Dispatching it would burn worker compute
/// and a batch slot for a result nobody can receive: the same
/// "no compute for dead clients" contract the B2 CbRemove sweep enforces on
/// the ZMQ side. `queue_timeout=Reject` measures enqueue AGE, so any client
/// deadline shorter than it is only caught here. Dropping the item releases
/// its [`QueueDepthGuard`], same as check_queue_timeout.
fn drop_if_waiter_gone(item: QueueItem) -> Option<QueueItem> {
    if item.is_abandoned() {
        debug!(uid = %item.uid, "dropping queued item: waiter already gone");
        None
    } else {
        Some(item)
    }
}

/// Per-(model, version) queue state held in [`InferenceQueue::queues`].
/// Factored out of an anonymous tuple so the field types are self-documenting.
struct VersionQueue {
    tx: PrioritySender,
    collector: std::sync::Arc<tokio::task::JoinHandle<()>>,
    outlier: Arc<OutlierState>,
    /// Health-checker task handle (abortable); `None` if health checks disabled.
    health_checker: Option<std::sync::Arc<tokio::task::JoinHandle<()>>>,
    /// Requests accepted but not yet completed (§4.2 graceful drain).
    inflight_requests: Arc<AtomicUsize>,
    /// Worker count at registration — bounds-checks B3 direct pins at submit.
    worker_count: usize,
    /// G3: dispatch handle + per-slot batch inflight counters, retained so
    /// the streaming direct path (which bypasses this queue) can still count
    /// its opens toward the max_requests budget via
    /// [`InferenceQueue::record_stream_served`].
    dispatch: Arc<BatchDispatch>,
    worker_inflight: Vec<Arc<AtomicUsize>>,
    /// G3 escape hatch: when false, streams never touch the budget (legacy).
    count_streams_budget: bool,
    /// G4: per-version stream concurrency cap (limit 0 = unlimited).
    stream_concurrency: Arc<StreamConcurrency>,
}

/// Handle to a draining queue (§4.2). The collector stays alive so
/// already-accepted items finish; call [`DrainHandle::wait_idle`] to await
/// completion, then [`DrainHandle::abort`] to stop the collector + health
/// checker for good.
pub struct DrainHandle {
    inflight_requests: Arc<AtomicUsize>,
    collector: std::sync::Arc<tokio::task::JoinHandle<()>>,
    health_checker: Option<std::sync::Arc<tokio::task::JoinHandle<()>>>,
}

impl DrainHandle {
    /// Wait until every accepted request has completed. No timeout of its
    /// own — callers wrap with `tokio::time::timeout` to enforce a grace
    /// period.
    pub async fn wait_idle(&self) {
        while self.inflight_requests.load(Ordering::Relaxed) > 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Stop the collector and health checker.
    pub fn abort(self) {
        self.collector.abort();
        if let Some(h) = self.health_checker {
            h.abort();
        }
    }
}

/// Per-model-version inference queue with batch aggregation.
pub struct InferenceQueue {
    queues: DashMap<String, VersionQueue>,
    /// P8-1: shared sequence→worker affinity map. The batch collector records
    /// and consults it here; the streaming direct path shares the same `Arc`
    /// (threaded out via [`Self::sequence_registry`]).
    sequence_registry: Arc<SequenceRegistry>,
    /// P8-1 (B2): affinity load-balance thresholds.
    balance: BalanceConfig,
}

impl Default for InferenceQueue {
    fn default() -> Self {
        Self::new()
    }
}

impl InferenceQueue {
    pub fn new() -> Self {
        Self::with_sequence(
            Arc::new(SequenceRegistry::new(Duration::from_secs(3600), 65536)),
            BalanceConfig::default(),
        )
    }

    /// Construct with an explicit shared [`SequenceRegistry`] and balance
    /// thresholds so the queue path and the streaming direct path share one
    /// affinity map. [`Self::new`] delegates here with defaults.
    pub(crate) fn with_sequence(
        sequence_registry: Arc<SequenceRegistry>,
        balance: BalanceConfig,
    ) -> Self {
        Self {
            queues: DashMap::new(),
            sequence_registry,
            balance,
        }
    }

    /// Borrow the shared sequence registry (used by the streaming direct path).
    pub fn sequence_registry(&self) -> &Arc<SequenceRegistry> {
        &self.sequence_registry
    }

    /// Register a model version and start its batch collector task.
    // allow: 生命周期注册入口,参数为 worker/clients/通道等异构运行时部件,
    // 由 worker lifecycle 单点组装;批发送链路已收 BatchTunables/BatchDispatch。
    #[allow(clippy::too_many_arguments)]
    pub fn register_model(
        &self,
        model_name: &str,
        version: &str,
        config: &ModelConfig,
        workers: Vec<WorkerInfo>,
        zmq_clients: Vec<Arc<WorkerZmqClient>>,
        outlier: Arc<OutlierState>,
        respawn_tx: Option<mpsc::Sender<RespawnSignal>>,
    ) {
        let key = model_version_key(model_name, version);

        // Abort and remove stale collector + health checker if exists
        if let Some((_, v)) = self.queues.remove(&key) {
            v.collector.abort();
            if let Some(h) = v.health_checker {
                h.abort();
            }
        }

        let max_queue_size = config.max_queue_size.max(1);
        let (tx, rx) = priority_channel(max_queue_size);

        let max_batch = config.max_batch_size;
        let batch_timeout = Duration::from_secs_f64(config.batch_timeout as f64);
        let adaptive = config.adaptive_batching;
        let min_timeout = Duration::from_secs_f64(config.min_batch_timeout as f64);
        let queue_threshold = config.adaptive_queue_threshold;
        let request_timeout = Duration::from_secs_f64(config.request_timeout as f64);
        let max_retries = config.max_retries;
        let queue_timeout = Duration::from_secs_f64(config.queue_timeout_secs.max(0.0) as f64);
        let queue_timeout_action = config.queue_timeout_action;
        let health_interval = Duration::from_secs_f64(config.health_check_interval as f64);
        let health_probe_timeout = Duration::from_secs_f64(config.health_check_timeout as f64);
        let health_kill_threshold = config.health_check_kill_threshold;
        if health_kill_threshold > 0 && health_interval <= Duration::ZERO {
            warn!(
                model = %model_name, version = %version,
                "health_check_kill_threshold is set but health_check_interval is 0 — kill escalation will never run"
            );
        }

        let worker_count = workers.len();
        // B3 direct-pin 边界检查口径：dispatch 索引空间是 zmq_clients（生产上
        // 与 worker_infos 等长；单测常传空 worker_infos + 真实 clients）。
        let dispatch_workers = zmq_clients.len();
        // G3: per-slot batch inflight counters live here (not inside the
        // collector) so the streaming direct path can reuse them for its own
        // budget accounting via the retained VersionQueue handle.
        let worker_inflight: Vec<Arc<AtomicUsize>> = (0..dispatch_workers)
            .map(|_| Arc::new(AtomicUsize::new(0)))
            .collect();
        let dispatch = Arc::new(BatchDispatch {
            zmq_clients: zmq_clients.clone(),
            outlier: outlier.clone(),
            model_name: model_name.to_string(),
            version: version.to_string(),
            respawn_tx: respawn_tx.clone(),
            budgets: build_worker_budgets(
                dispatch_workers,
                config.max_requests,
                config.max_requests_jitter,
            ),
            // In-flight batches on a slot are each bounded by
            // request_timeout; when that is disabled, the graceful-stop
            // budget bounds the wait instead.
            recycle_drain_timeout: if config.request_timeout > 0.0 {
                Duration::from_secs_f32(config.request_timeout)
            } else {
                Duration::from_secs_f32(config.worker_kill_timeout)
            },
            recycle_stream_drain_timeout: Duration::from_secs_f32(
                config.recycle_stream_drain_timeout_secs,
            ),
            recycle_stream_grace: Duration::from_millis(config.recycle_stream_grace_ms as u64),
            sequence_registry: self.sequence_registry.clone(),
            balance: self.balance,
        });
        let handle = tokio::spawn(batch_collector(
            rx,
            BatchTunables {
                max_batch_size: max_batch,
                base_timeout: batch_timeout,
                adaptive,
                min_timeout,
                queue_threshold,
                request_timeout,
                max_retries,
                queue_timeout,
                queue_timeout_action,
            },
            dispatch.clone(),
            worker_inflight.clone(),
        ));

        // Spawn health checker if interval > 0
        let health_handle = if health_interval > Duration::ZERO {
            Some(std::sync::Arc::new(tokio::spawn(health_checker(
                health_interval,
                health_probe_timeout,
                zmq_clients,
                outlier.clone(),
                model_name.to_string(),
                version.to_string(),
                health_kill_threshold,
                respawn_tx,
            ))))
        } else {
            None
        };

        self.queues.insert(
            key,
            VersionQueue {
                tx,
                collector: std::sync::Arc::new(handle),
                outlier,
                health_checker: health_handle,
                inflight_requests: Arc::new(AtomicUsize::new(0)),
                worker_count: dispatch_workers,
                dispatch,
                worker_inflight,
                count_streams_budget: config.count_streams_toward_max_requests,
                stream_concurrency: Arc::new(StreamConcurrency::new(config.max_concurrent_streams)),
            },
        );
        info!(
            model = %model_name,
            version = %version,
            workers = worker_count,
            max_batch = max_batch,
            "model registered"
        );
    }

    /// Begin a graceful drain (§4.2): remove the queue from the registry so
    /// new submissions fail with [`QueueError::NotFound`], but keep the
    /// collector alive to finish already-accepted items. The returned handle
    /// reports in-flight completion and owns the final abort.
    pub fn begin_drain(&self, model_name: &str, version: &str) -> Option<DrainHandle> {
        let key = model_version_key(model_name, version);
        self.queues.remove(&key).map(|(_, v)| {
            info!(model = %model_name, version = %version, "model queue draining");
            DrainHandle {
                inflight_requests: v.inflight_requests,
                collector: v.collector,
                health_checker: v.health_checker,
            }
        })
    }

    /// Submit a single request to the queue (non-blocking).
    /// Returns QueueError::Full immediately if the queue is at capacity.
    pub fn try_submit(
        &self,
        model_name: &str,
        version: &str,
        mut item: QueueItem,
    ) -> Result<(), QueueError> {
        let key = model_version_key(model_name, version);
        let (sender, counter) = {
            let entry = self.queues.get(&key).ok_or(QueueError::NotFound)?;
            // B3 direct-mode (x-lite-worker-id): 提交即校验 pin——worker 不存在
            // 或已剔除 → fail-fast（HTTP 400 / gRPC InvalidArgument），不让坏 pin
            // 潜入 collector 静默改路由。校验在计数前，拒绝不占容量/指标。
            if let Some(w) = direct_pin(&item) {
                if w >= entry.worker_count {
                    return Err(QueueError::InvalidWorker(format!(
                        "x-lite-worker-id {w} out of range for {model_name} {version} (workers: {})",
                        entry.worker_count
                    )));
                }
                if entry.outlier.is_ejected(w)
                    || entry.outlier.is_dead(w)
                    || entry.outlier.is_recycling(w)
                {
                    return Err(QueueError::InvalidWorker(format!(
                        "x-lite-worker-id {w} is ejected, dead or recycling for {model_name} {version}"
                    )));
                }
            }
            // Crash-death gate: with every worker process dead, a submission
            // could only ever hang until request_timeout on a silent PAIR
            // socket — reject BEFORE counting so the rejection consumes no
            // capacity (same rule as the pin check above).
            if entry.outlier.all_dead() {
                return Err(QueueError::NoLiveWorkers(format!(
                    "all workers for {model_name} {version} have exited"
                )));
            }
            (entry.tx.clone(), entry.inflight_requests.clone())
        };
        // Count from acceptance (not dispatch) so a drain starting right after
        // try_submit returns still observes this request.
        counter.fetch_add(1, Ordering::Relaxed);
        prometheus::inc_in_flight(model_name, version);
        item.inflight_guard = Some(InflightGuard {
            counter,
            model: model_name.to_string(),
            version: version.to_string(),
        });
        let priority = item_priority(&item);
        match sender.try_send(item, priority) {
            Ok(()) => Ok(()),
            Err(QueueError::Full) => {
                debug!(model = %model_name, version = %version, "queue full");
                Err(QueueError::Full)
            }
            // PrioritySender never returns Closed (it has no receiver-drop signal);
            // kept for exhaustiveness with the shared error type.
            Err(other) => Err(other),
        }
    }

    /// Check if a queue exists for the model version.
    pub fn has_queue(&self, model_name: &str, version: &str) -> bool {
        let key = model_version_key(model_name, version);
        self.queues.contains_key(&key)
    }

    /// Get outlier detection state for a model version.
    pub fn get_outlier_state(&self, model_name: &str, version: &str) -> Option<Arc<OutlierState>> {
        let key = model_version_key(model_name, version);
        self.queues.get(&key).map(|entry| entry.outlier.clone())
    }

    /// G3: count one streaming request toward the slot's max_requests budget.
    /// Called at stream open by the direct streaming paths (SSE/WS/gRPC/bidi/
    /// decoupled, custom routes, per ensemble DAG node) — they bypass this
    /// queue, so without this hook a pure-streaming worker would never
    /// roll-recycle. No-op when the version is unknown, the slot is stale
    /// (check_worker_budget bounds-checks), or the
    /// `count_streams_toward_max_requests` escape hatch is off.
    pub fn record_stream_served(&self, model_name: &str, version: &str, worker_idx: usize) {
        let key = model_version_key(model_name, version);
        let Some(entry) = self.queues.get(&key) else {
            return;
        };
        if !entry.count_streams_budget {
            return;
        }
        check_worker_budget(&entry.dispatch, &entry.worker_inflight, worker_idx, 1);
    }

    /// Total in-flight streams across every registered version and slot
    /// (shutdown observability: streams bypass the queue, so the pending
    /// request count never sees them).
    pub fn total_stream_inflight(&self) -> usize {
        self.queues
            .iter()
            .map(|entry| {
                let dispatch = &entry.dispatch;
                (0..dispatch.zmq_clients.len())
                    .map(|slot| dispatch.outlier.stream_inflight(slot))
                    .sum::<usize>()
            })
            .sum()
    }

    /// Q2-at-shutdown: grace-cancel every in-flight stream across all
    /// versions (`reason` + `grace_ms`, same protocol as the rolling-recycle
    /// negotiated close). Returns per-version `(model, version, asked)`
    /// counts of streams asked to wrap up.
    pub fn graceful_cancel_all_streams(
        &self,
        reason: &str,
        grace_ms: u32,
    ) -> Vec<(String, String, usize)> {
        let mut asked = Vec::new();
        for entry in self.queues.iter() {
            let dispatch = &entry.dispatch;
            let mut version_asked = 0;
            for (slot, client) in dispatch.zmq_clients.iter().enumerate() {
                let n = dispatch.outlier.stream_inflight(slot);
                if n > 0 {
                    client.graceful_cancel_all(reason, grace_ms);
                    version_asked += n;
                }
            }
            if version_asked > 0 {
                asked.push((
                    dispatch.model_name.clone(),
                    dispatch.version.clone(),
                    version_asked,
                ));
            }
        }
        asked
    }

    /// Evict every in-flight stream across all versions with a client-visible
    /// terminal error. Returns per-version `(model, version, evicted)` counts.
    pub fn fail_all_streams(&self, reason: &str) -> Vec<(String, String, usize)> {
        let mut evicted = Vec::new();
        for entry in self.queues.iter() {
            let dispatch = &entry.dispatch;
            let mut version_evicted = 0;
            for (slot, client) in dispatch.zmq_clients.iter().enumerate() {
                let n = dispatch.outlier.stream_inflight(slot);
                if n > 0 {
                    client.fail_all(reason);
                    version_evicted += n;
                }
            }
            if version_evicted > 0 {
                evicted.push((
                    dispatch.model_name.clone(),
                    dispatch.version.clone(),
                    version_evicted,
                ));
            }
        }
        evicted
    }

    /// G4: take one stream-concurrency slot for the version
    /// (`max_concurrent_streams`). The returned permit releases on drop —
    /// callers fold it into the stream's RAII guard so every exit shape
    /// returns the slot. Errors with `StreamingCapacityExceeded` (429 /
    /// ResourceExhausted, retryable) when the cap is reached; `Ok(None)`
    /// for an unregistered version (the open fails downstream anyway) and
    /// `Ok(Some(_))` otherwise, including limit 0 (unlimited).
    pub(crate) fn try_acquire_stream_permit(
        &self,
        model_name: &str,
        version: &str,
    ) -> Result<Option<StreamPermit>, AppError> {
        let key = model_version_key(model_name, version);
        let Some(entry) = self.queues.get(&key) else {
            return Ok(None);
        };
        entry
            .stream_concurrency
            .try_acquire()
            .map(Some)
            .ok_or_else(|| {
                AppError::StreamingCapacityExceeded(format!(
                    "max_concurrent_streams reached for {model_name} {version}"
                ))
            })
    }
}

/// Pick the worker with the lowest inflight count (least-loaded), skipping ejected workers.
fn pick_worker_least_loaded(
    inflight: &[Arc<AtomicUsize>],
    outlier: &OutlierState,
    exclude: &[usize],
) -> usize {
    if inflight.len() == 1 {
        return 0;
    }

    let mut best_active: Option<(usize, usize)> = None;
    let mut best_ejected: Option<(usize, usize)> = None;
    let mut best_excluded: Option<(usize, usize)> = None;

    for (i, counter) in inflight.iter().enumerate() {
        // A dead process can never reply — it is not a fallback candidate at
        // all (unlike ejected, which half-open recovers). all-dead batches
        // never reach pick: do_send_batch gates on all_dead first.
        if outlier.is_dead(i) {
            continue;
        }
        let load = counter.load(Ordering::Relaxed);
        // `exclude` holds workers that already failed this retry cycle —
        // soft-avoid them so a retry lands on a different worker, but keep
        // them as last-resort fallback when every worker was tried.
        let slot = if exclude.contains(&i) {
            &mut best_excluded
        } else if outlier.is_ejected(i) || outlier.is_recycling(i) {
            // Recycling slots share the ejected fallback tier: a request queued
            // behind the replacement beats retrying a just-failed worker, but
            // any active slot wins.
            &mut best_ejected
        } else {
            &mut best_active
        };
        let replace = match *slot {
            None => true,
            Some((_, best_load)) => load < best_load,
        };
        if replace {
            *slot = Some((i, load));
        }
    }

    // Prefer active worker; then ejected; finally an excluded (just-failed) one
    best_active
        .or(best_ejected)
        .or(best_excluded)
        .map(|(idx, _)| idx)
        .unwrap_or(0)
}

/// P8-1 (B2) load-balance thresholds for affinity fallback, mirroring SGLang
/// `--balance-abs/rel-threshold`: an affinity worker is abandoned for
/// power-of-two selection when its in-flight count exceeds the least-loaded
/// worker's by more than the absolute or relative threshold. `0` disables that
/// axis. `Copy` so it threads through the collector cheaply.
#[derive(Debug, Clone, Copy)]
pub(crate) struct BalanceConfig {
    pub abs_threshold: u32,
    pub rel_threshold: f32,
}

impl Default for BalanceConfig {
    fn default() -> Self {
        Self {
            abs_threshold: 2,
            rel_threshold: 1.5,
        }
    }
}

/// Resolved affinity hint for one dispatch, derived from the batch's sequenced
/// items. `preferred` is `Some(w)` only when every sequenced item that has a
/// live registry hit agrees on the same worker. Owns `seq` so it does not
/// borrow `batch` (the batch is mutated later in dispatch).
struct Affinity {
    seq: String,
    preferred: Option<usize>,
}

/// Compute the batch's affinity hint from the `sequence_id` each item carries
/// on its `RequestMeta`. Returns `None` when no item carries a sequence_id —
/// non-affinity dispatch, which the picker then routes exactly as before.
///
/// B3 内容亲和：无 `sequence_id` 的项回落 `x-lite-affinity-key`——作为纯
/// rendezvous 哈希 key（无注册表跟踪，preferred=None，无状态确定性路由）；
/// 两类 key 同时存在时 `sequence_id` 优先（它是 affinity_key 的特例）。
fn batch_affinity(
    batch: &[QueueItem],
    reg: &SequenceRegistry,
    model: &str,
    version: &str,
) -> Option<Affinity> {
    let mut first_seq: Option<String> = None;
    let mut agreed: Option<usize> = None;
    let mut disagree = false;
    for item in batch {
        let meta = item.meta.as_ref();
        // P8-1 审计 B1：空串零值归一化为未携带（见 sequence::normalize_sequence_id）。
        let seq =
            crate::sequence::normalize_sequence_id(meta.and_then(|m| m.sequence_id.as_deref()));
        let key = seq.or_else(|| {
            meta.and_then(|m| m.headers.get("x-lite-affinity-key"))
                .map(|s| s.as_str())
                .filter(|s| !s.is_empty())
        });
        let Some(key) = key else { continue };
        if first_seq.is_none() {
            first_seq = Some(key.to_string());
        }
        // 注册表粘性只跟 sequence_id（affinity_key 本身已是确定性哈希路由）。
        if let Some(seq) = seq {
            if let Some(w) = reg.lookup(seq, model, version) {
                match agreed {
                    None => agreed = Some(w),
                    Some(cur) if cur != w => disagree = true,
                    _ => {}
                }
            }
        }
    }
    Some(Affinity {
        seq: first_seq?,
        preferred: if disagree { None } else { agreed },
    })
}

/// P8-1 worker selection. Non-affinity (`affinity == None`) is **identical** to
/// [`pick_worker_least_loaded`] (acceptance: requests without `sequence_id`
/// route exactly as before). Affinity dispatch honors the preferred worker when
/// it is healthy and within the load thresholds; otherwise it falls back to
/// power-of-two selection (overload, B2) or rendezvous hashing (preferred gone
/// or ejected — smooth rehash, B2) over the live workers.
fn pick_worker(
    inflight: &[Arc<AtomicUsize>],
    outlier: &OutlierState,
    exclude: &[usize],
    affinity: Option<Affinity>,
    balance: BalanceConfig,
) -> usize {
    let (seq, preferred) = match affinity {
        None => return pick_worker_least_loaded(inflight, outlier, exclude),
        Some(a) => (a.seq, a.preferred),
    };
    if inflight.len() <= 1 {
        return 0;
    }
    match preferred {
        Some(w)
            if w < inflight.len()
                && !outlier.is_ejected(w)
                && !outlier.is_dead(w)
                && !outlier.is_recycling(w)
                && !exclude.contains(&w) =>
        {
            if affinity_overloaded(inflight, outlier, exclude, w, balance) {
                power_of_two_pick(inflight, outlier, exclude)
            } else {
                w
            }
        }
        _ => rendezvous_pick(&seq, inflight.len(), outlier, exclude)
            .unwrap_or_else(|| pick_worker_least_loaded(inflight, outlier, exclude)),
    }
}

/// Is affinity worker `w` loaded enough beyond the least-loaded live worker to
/// justify abandoning stickiness? (B2 absolute + relative thresholds.)
fn affinity_overloaded(
    inflight: &[Arc<AtomicUsize>],
    outlier: &OutlierState,
    exclude: &[usize],
    w: usize,
    balance: BalanceConfig,
) -> bool {
    let mut min = usize::MAX;
    for (i, c) in inflight.iter().enumerate() {
        if i == w
            || outlier.is_ejected(i)
            || outlier.is_dead(i)
            || outlier.is_recycling(i)
            || exclude.contains(&i)
        {
            continue;
        }
        let l = c.load(Ordering::Relaxed);
        if l < min {
            min = l;
        }
    }
    if min == usize::MAX {
        return false; // no alternative live worker
    }
    let wload = inflight[w].load(Ordering::Relaxed);
    if balance.abs_threshold > 0 && wload > min.saturating_add(balance.abs_threshold as usize) {
        return true;
    }
    if balance.rel_threshold > 0.0 && min > 0 {
        let limit = (min as f64) * (balance.rel_threshold as f64);
        if (wload as f64) > limit {
            return true;
        }
    }
    false
}

/// Power-of-two selection (B2): sample two distinct live workers, keep the
/// less-loaded. Falls back to least-loaded if fewer than two are live.
fn power_of_two_pick(
    inflight: &[Arc<AtomicUsize>],
    outlier: &OutlierState,
    exclude: &[usize],
) -> usize {
    let live: Vec<usize> = (0..inflight.len())
        .filter(|&i| {
            !outlier.is_ejected(i)
                && !outlier.is_dead(i)
                && !outlier.is_recycling(i)
                && !exclude.contains(&i)
        })
        .collect();
    if live.len() < 2 {
        return pick_worker_least_loaded(inflight, outlier, exclude);
    }
    use rand::Rng;
    let mut rng = rand::thread_rng();
    let a = live[rng.gen_range(0..live.len())];
    let b = loop {
        let c = live[rng.gen_range(0..live.len())];
        if c != a {
            break c;
        }
    };
    if inflight[a].load(Ordering::Relaxed) <= inflight[b].load(Ordering::Relaxed) {
        a
    } else {
        b
    }
}

/// Rendezvous hashing (HRW) over live workers — consistent hashing's bounded
/// redistribution with no ring data structure: only the sequences whose
/// preferred worker died move, and they spread deterministically across the
/// survivors. Returns `None` if no worker is live.
pub(crate) fn rendezvous_pick(
    seq: &str,
    num_workers: usize,
    outlier: &OutlierState,
    exclude: &[usize],
) -> Option<usize> {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut best: Option<(u64, usize)> = None;
    for i in 0..num_workers {
        if outlier.is_ejected(i)
            || outlier.is_dead(i)
            || outlier.is_recycling(i)
            || exclude.contains(&i)
        {
            continue;
        }
        let mut h = DefaultHasher::new();
        seq.hash(&mut h);
        i.hash(&mut h);
        let hv = h.finish();
        match best {
            None => best = Some((hv, i)),
            Some((bh, _)) if hv > bh => best = Some((hv, i)),
            _ => {}
        }
    }
    best.map(|(_, i)| i)
}

/// Map one item of a worker BatchResponse to the pb::Response delivered to
/// its caller.  `resp_item` of None means the worker omitted this uid.
/// Per-item status / status_code / media_type / headers propagate so each
/// caller of an aggregated batch sees its own response metadata.
fn batch_item_to_single_response(
    uid: String,
    resp_item: Option<&pb::BatchItemResponse>,
    metrics: Option<pb::Metrics>,
) -> pb::Response {
    match resp_item {
        Some(item) => pb::Response {
            uid,
            payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                data: item.data.clone(),
                headers: item.headers.clone(),
                status: item.status.clone(),
                status_code: item.status_code,
                media_type: item.media_type.clone(),
            })),
            metrics,
        },
        None => pb::Response {
            uid,
            payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                status: Some(pb::Status {
                    code: "Error".to_string(),
                    message: "missing in batch response".to_string(),
                }),
                ..Default::default()
            })),
            metrics: None,
        },
    }
}

/// Failure of one dispatch attempt against a specific worker. The failed
/// items are left in the batch so the caller can retry them elsewhere.
struct BatchError {
    worker_idx: usize,
    code: String,
    message: String,
    /// The worker's original error response, forwarded verbatim when retries
    /// are exhausted so status_code / headers / metrics survive to the caller.
    /// Present only for Single-response worker errors.
    single: Option<(pb::SingleResponse, Option<pb::Metrics>)>,
}

/// Send an error response to every remaining item in `batch` and drain it.
fn fail_batch_items(batch: &mut Vec<QueueItem>, err: &BatchError) {
    for queue_item in batch.drain(..) {
        let (single, metrics) = match &err.single {
            Some((s, m)) => (s.clone(), m.clone()),
            None => (
                pb::SingleResponse {
                    data: Default::default(),
                    headers: Default::default(),
                    status: Some(pb::Status {
                        code: err.code.clone(),
                        message: err.message.clone(),
                    }),
                    ..Default::default()
                },
                None,
            ),
        };
        let _ = queue_item.response_tx.send(pb::Response {
            uid: queue_item.uid,
            payload: Some(pb::response::Payload::Single(single)),
            metrics,
        });
    }
}

/// Send a batch to a single worker. Returns Err on transport/worker failure.
/// On success, all items are drained and responses sent to callers.
/// On worker-level failure (timeout, transport error, 5xx/no-status Error,
/// malformed response), the items are LEFT in the batch for the caller to
/// retry; the returned [`BatchError`] carries what to report if retries are
/// exhausted. Errors that retrying cannot fix are NOT retried: a Single Error
/// with a 4xx status_code (request-level) is forwarded verbatim, and a Batch
/// response with per-item errors delivers each item's own response — both
/// drain the batch.
/// P2-1 扩缩指标：worker 饱和度 = 最热 worker 的并发 in-flight batch 数
/// （label 白名单不含 worker_id，故以聚合 gauge 呈现，§6.5 约束 10）。
/// 在 inflight 计数每次增/减后调用。
fn update_worker_saturation(model_name: &str, version: &str, inflight: &[Arc<AtomicUsize>]) {
    let max = inflight
        .iter()
        .map(|c| c.load(Ordering::Relaxed))
        .max()
        .unwrap_or(0);
    prometheus::set_worker_saturation(model_name, version, max as f64);
}

/// Per-slot rolling-recycle budget (max_requests): requests served by this
/// worker since its last recycle, plus the jittered crossing threshold
/// (`compute_jittered_max_requests` per slot at registration, so workers
/// recycle at staggered times instead of in one herd).
struct WorkerBudget {
    count: AtomicUsize,
    threshold: usize, // 0 = disabled
    /// One-shot guard for the "waiting for a recycle ticket" log: set on the
    /// first ticket-exhausted claim refusal of a crossed episode, re-armed
    /// when the claim finally lands (the budget resets).
    waiting_logged: AtomicBool,
}

/// G4: per-version stream concurrency cap. Streaming bypasses the queue, so
/// without this a flood of concurrent streams (each = a ZMQ route + mpsc +
/// worker-side generator/thread) has no memory bound — the ensemble DAG
/// semaphore (max_concurrent_streaming_dags) never covered plain streams.
/// limit 0 = unlimited (default, backward compatible).
pub(crate) struct StreamConcurrency {
    limit: usize,
    in_use: AtomicUsize,
}

impl StreamConcurrency {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            in_use: AtomicUsize::new(0),
        }
    }

    /// Take one slot. The fetch_add is the single atomic decision point: at
    /// most `limit` callers ever observe prev < limit, so concurrent
    /// acquires cannot overshoot; losers roll back and get None.
    fn try_acquire(self: &Arc<Self>) -> Option<StreamPermit> {
        if self.limit > 0 {
            let prev = self.in_use.fetch_add(1, Ordering::Relaxed);
            if prev >= self.limit {
                self.in_use.fetch_sub(1, Ordering::Relaxed);
                return None;
            }
        }
        Some(StreamPermit {
            owner: self.clone(),
        })
    }
}

/// RAII stream-concurrency slot: dropping returns it. Held by
/// [`crate::streaming::StreamInflightGuard`] so every stream-exit shape
/// releases the slot with no call-site bookkeeping.
pub(crate) struct StreamPermit {
    owner: Arc<StreamConcurrency>,
}

impl Drop for StreamPermit {
    fn drop(&mut self) {
        self.owner.in_use.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Build the per-slot budget table: one independently jittered threshold per
/// worker slot.
fn build_worker_budgets(
    num_workers: usize,
    max_requests: usize,
    max_requests_jitter: usize,
) -> Vec<WorkerBudget> {
    (0..num_workers)
        .map(|_| WorkerBudget {
            count: AtomicUsize::new(0),
            threshold: compute_jittered_max_requests(max_requests, max_requests_jitter),
            waiting_logged: AtomicBool::new(false),
        })
        .collect()
}

/// Dispatch-side context for the batch send path (`do_send_batch` /
/// `send_batch_with_retry`): worker pool + routing identity. Grouped so the
/// collector's per-dispatch spawns share one `Arc` clone instead of cloning
/// seven fields (the `Vec<Arc<_>>` client list included) for every batch.
struct BatchDispatch {
    zmq_clients: Vec<Arc<WorkerZmqClient>>,
    outlier: Arc<OutlierState>,
    model_name: String,
    version: String,
    /// Recycle + health-kill escalation channel. None (tests) disables
    /// triggering — never eject a slot no one can respawn.
    respawn_tx: Option<mpsc::Sender<RespawnSignal>>,
    budgets: Vec<WorkerBudget>,
    /// Bound for the recycle drain-wait: request_timeout when set (each
    /// in-flight batch is bounded by it), else worker_kill_timeout. Not a
    /// correctness bound — the stop message is FIFO-ordered behind in-flight
    /// batches on the reused PAIR socket.
    recycle_drain_timeout: Duration,
    /// Bound for the STREAM drain-wait (G1): how long the recycle waits for
    /// in-flight streams on the slot before force-evicting them (client-
    /// visible terminal error frame via `fail_all`) and stopping the worker.
    /// Long streams get a grace window without slowing the batch drain.
    recycle_stream_drain_timeout: Duration,
    /// Q2: negotiated-close window after the stream drain times out — the
    /// slot's streams get a grace cancel asking the model to wrap up and
    /// close itself (client sees a normal Done); survivors are evicted.
    /// ZERO = evict immediately.
    recycle_stream_grace: Duration,
    sequence_registry: Arc<SequenceRegistry>,
    balance: BalanceConfig,
}

/// Batching/timeout knobs resolved from [`ModelConfig`] at register time —
/// value types only, passed to `batch_collector` by value.
struct BatchTunables {
    max_batch_size: usize,
    base_timeout: Duration,
    adaptive: bool,
    min_timeout: Duration,
    queue_threshold: usize,
    request_timeout: Duration,
    max_retries: usize,
    queue_timeout: Duration,
    queue_timeout_action: crate::config::QueueTimeoutAction,
}

async fn do_send_batch(
    batch: &mut Vec<QueueItem>,
    dispatch: &BatchDispatch,
    inflight: &[Arc<AtomicUsize>],
    request_timeout: Duration,
    exclude: &[usize],
    attempt: u32,
) -> Result<usize, BatchError> {
    let BatchDispatch {
        zmq_clients,
        outlier,
        model_name,
        version,
        sequence_registry,
        balance,
        ..
    } = dispatch;
    let balance = *balance;
    if batch.is_empty() {
        // Unreachable from send_batch_with_retry (guards on is_empty), but
        // keep the guard total: no worker served anything, attribute to 0.
        return Ok(0);
    }
    // Audit 2026-08-14 (F-18 adjacent): a 0-worker model can still deliver a
    // batch here (queue registered with no workers, or the pool drained
    // between collect and dispatch) — an empty inflight must fail the batch,
    // never index-panic the collector. The structured 503 single rides the
    // numeric-status convention so HTTP renders 503 and gRPC Unavailable
    // (upstream unavailable, retryable) instead of a dropped response
    // channel.
    if inflight.is_empty() {
        return Err(BatchError {
            worker_idx: 0,
            code: "Error".to_string(),
            message: "no workers available".to_string(),
            single: Some((
                pb::SingleResponse {
                    status: Some(pb::Status {
                        code: "Error".to_string(),
                        message: "503".to_string(),
                    }),
                    status_code: 503,
                    ..Default::default()
                },
                None,
            )),
        });
    }
    // Crash-death gate: items accepted before the last worker died must not
    // dispatch to a dead peer (the send would hang until request_timeout).
    // Same structured-503 convention as the 0-worker guard above.
    if outlier.all_dead() {
        return Err(BatchError {
            worker_idx: 0,
            code: "Error".to_string(),
            message: "all workers have exited".to_string(),
            single: Some((
                pb::SingleResponse {
                    status: Some(pb::Status {
                        code: "Error".to_string(),
                        message: "503".to_string(),
                    }),
                    status_code: 503,
                    ..Default::default()
                },
                None,
            )),
        });
    }

    let batch_size = batch.len();
    // G6: a batch made entirely of synthetic warmup items must not touch the
    // queue-level inference metrics — cold-start dummy inferences are exactly
    // the slow outliers these series exist to expose on real traffic. The
    // collector never mixes warmup with live traffic (F5), so batches are
    // homogeneous and this check is exact.
    let all_warmup = batch.iter().all(|i| i.is_warmup);
    // B3 direct-mode pin (x-lite-worker-id) outranks every other choice. The
    // pin was validated at submit (missing/ejected -> 400); only a post-submit
    // race remains (worker ejected, or excluded by a retry). Warn and fall back
    // to normal selection: availability outranks the hint.
    let pin = batch_direct_pin(batch.as_slice());
    let worker_idx = match pin {
        Some(w)
            if w < inflight.len()
                && !outlier.is_ejected(w)
                && !outlier.is_dead(w)
                && !outlier.is_recycling(w)
                && !exclude.contains(&w) =>
        {
            w
        }
        Some(w) => {
            warn!(
                worker_idx = w,
                "direct pin became invalid after submit (ejected/excluded) — falling back to normal worker selection"
            );
            // P8-1: bias worker selection toward the affinity worker when the batch
            // carries sequence_ids, falling back to least-loaded (no sequence_id ⇒
            // `batch_affinity` returns None ⇒ `pick_worker` behaves exactly as before).
            let affinity = batch_affinity(batch.as_slice(), sequence_registry, model_name, version);
            pick_worker(inflight, outlier, exclude, affinity, balance)
        }
        None => {
            // P8-1: bias worker selection toward the affinity worker when the batch
            // carries sequence_ids, falling back to least-loaded (no sequence_id ⇒
            // `batch_affinity` returns None ⇒ `pick_worker` behaves exactly as before).
            let affinity = batch_affinity(batch.as_slice(), sequence_registry, model_name, version);
            pick_worker(inflight, outlier, exclude, affinity, balance)
        }
    };
    debug!(
        model = %model_name,
        version = %version,
        batch_size = batch_size,
        worker_idx = worker_idx,
        "sending batch"
    );
    for item in batch.iter() {
        record_dispatch_fields(item, worker_idx, attempt);
    }
    inflight[worker_idx].fetch_add(1, Ordering::Relaxed);
    update_worker_saturation(model_name, version, inflight);
    let zmq_client = &zmq_clients[worker_idx];
    if !all_warmup {
        prometheus::observe_batch_size(model_name, version, batch_size);
        // P6 GetModelStats: count logical inferences per worker (batch size here;
        // per-attempt like observe_inference_duration above, so retries count too).
        prometheus::record_worker_inference(model_name, version, worker_idx, batch_size);
    }
    // P8-1: record sequence_id → chosen worker for every sequenced item so the
    // next same-sequence request biases here (last-writer-wins; a retry to a
    // different worker updates the mapping to the actual handler).
    for item in batch.iter() {
        if let Some(seq) = crate::sequence::normalize_sequence_id(
            item.meta.as_ref().and_then(|m| m.sequence_id.as_deref()),
        ) {
            sequence_registry.record(seq, model_name, version, worker_idx);
        }
    }

    // Build protobuf request (Single if batch.len() == 1, else Batch)
    let request = if batch.len() == 1 {
        let item = &batch[0];
        pb::Request {
            uid: item.uid.clone(),
            meta: item.meta.as_deref().cloned(),
            payload: Some(pb::request::Payload::Single(pb::SingleRequest {
                data: item.data.clone(),
            })),
        }
    } else {
        let items: Vec<pb::BatchItem> = batch
            .iter()
            .map(|item| pb::BatchItem {
                uid: item.uid.clone(),
                data: item.data.clone(),
            })
            .collect();
        pb::Request {
            uid: format!("batch-{}", uuid::Uuid::new_v4()),
            meta: batch.first().and_then(|i| i.meta.as_deref().cloned()),
            payload: Some(pb::request::Payload::Batch(pb::BatchRequest { items })),
        }
    };

    let send_start = Instant::now();
    // Single timeout layer: the configured request_timeout is passed down to
    // the ZMQ wait itself, so it is the real effective bound (previously the
    // outer wrapper raced a hardcoded inner timeout and the shorter one won).
    let result = if request_timeout > Duration::ZERO {
        zmq_client.send_with_timeout(request, request_timeout).await
    } else {
        zmq_client.send(request).await
    };
    if !all_warmup {
        prometheus::observe_inference_duration(
            model_name,
            version,
            send_start.elapsed().as_secs_f64(),
        );
    }

    match result {
        Ok(resp) => {
            // Worker metrics are recorded once per logical request by the HTTP
            // handler (handlers.rs infer_handler / stream Done frames) — do NOT
            // record here, or every metric would be double-counted.
            match resp.payload {
                Some(pb::response::Payload::Batch(batch_resp)) => {
                    let resp_map: std::collections::HashMap<String, pb::BatchItemResponse> =
                        batch_resp
                            .items
                            .into_iter()
                            .map(|item| (item.uid.clone(), item))
                            .collect();

                    let mut all_ok = true;
                    for queue_item in batch.drain(..) {
                        let resp_item = resp_map.get(&queue_item.uid);
                        let item_failed = resp_item.is_none()
                            || crate::worker::protocol::status_is_error(
                                resp_item.and_then(|item| item.status.as_ref()),
                            );
                        if item_failed {
                            all_ok = false;
                        }
                        let single_resp = batch_item_to_single_response(
                            queue_item.uid,
                            resp_item,
                            resp.metrics.clone(),
                        );
                        let _ = queue_item.response_tx.send(single_resp);
                    }

                    inflight[worker_idx].fetch_sub(1, Ordering::Relaxed);
                    update_worker_saturation(model_name, version, inflight);
                    if all_ok {
                        outlier.record_success(worker_idx);
                        debug!(model = %model_name, version = %version, worker_idx = worker_idx, "batch ok");
                        Ok(worker_idx)
                    } else {
                        if outlier.record_error(worker_idx) {
                            prometheus::inc_worker_ejection(model_name, version);
                        }
                        // Per-item responses (real errors included) were
                        // already delivered above — nothing left to retry.
                        Err(BatchError {
                            worker_idx,
                            code: "Error".to_string(),
                            message: "one or more batch items failed".to_string(),
                            single: None,
                        })
                    }
                }
                Some(pb::response::Payload::Single(single_resp)) => {
                    let is_error =
                        crate::worker::protocol::status_is_error(single_resp.status.as_ref());
                    if is_error && (400..500).contains(&single_resp.status_code) {
                        // Request-level error (e.g. BadRequestError) — deterministic,
                        // retrying on another worker can't help. Forward the
                        // worker's response verbatim (status_code/headers intact).
                        // Deliberately NOT scored against the worker: the client
                        // input alone caused this, and counting it would let a
                        // replayed malformed request eject healthy workers.
                        if let Some(queue_item) = batch.pop() {
                            let _ = queue_item.response_tx.send(pb::Response {
                                uid: queue_item.uid,
                                payload: Some(pb::response::Payload::Single(single_resp)),
                                metrics: resp.metrics,
                            });
                        }
                        inflight[worker_idx].fetch_sub(1, Ordering::Relaxed);
                        update_worker_saturation(model_name, version, inflight);
                        Err(BatchError {
                            worker_idx,
                            code: "Error".to_string(),
                            message: "request-level error".to_string(),
                            single: None,
                        })
                    } else if is_error {
                        // Worker-level failure: keep the item for retry on
                        // another worker, carrying the worker's real response
                        // for verbatim delivery if retries are exhausted.
                        let st = single_resp.status.clone().unwrap_or_default();
                        inflight[worker_idx].fetch_sub(1, Ordering::Relaxed);
                        update_worker_saturation(model_name, version, inflight);
                        if outlier.record_error(worker_idx) {
                            prometheus::inc_worker_ejection(model_name, version);
                        }
                        Err(BatchError {
                            worker_idx,
                            code: st.code,
                            message: st.message,
                            single: Some((single_resp, resp.metrics)),
                        })
                    } else {
                        if let Some(queue_item) = batch.pop() {
                            let _ = queue_item.response_tx.send(pb::Response {
                                uid: queue_item.uid,
                                payload: Some(pb::response::Payload::Single(single_resp)),
                                metrics: resp.metrics,
                            });
                        }
                        inflight[worker_idx].fetch_sub(1, Ordering::Relaxed);
                        update_worker_saturation(model_name, version, inflight);
                        outlier.record_success(worker_idx);
                        debug!(model = %model_name, version = %version, worker_idx = worker_idx, "batch ok");
                        Ok(worker_idx)
                    }
                }
                _ => {
                    warn!(
                        "Unexpected response type from worker for {} {}",
                        model_name, version
                    );
                    inflight[worker_idx].fetch_sub(1, Ordering::Relaxed);
                    update_worker_saturation(model_name, version, inflight);
                    if outlier.record_error(worker_idx) {
                        prometheus::inc_worker_ejection(model_name, version);
                    }
                    Err(BatchError {
                        worker_idx,
                        code: "Error".to_string(),
                        message: "unexpected response type".to_string(),
                        single: None,
                    })
                }
            }
        }
        Err(e) => {
            error!("Batch request failed for {} {}: {}", model_name, version, e);
            let (code, message) = if matches!(e, AppError::InferenceTimeout(_)) {
                ("Timeout".to_string(), "request timeout".to_string())
            } else {
                ("Error".to_string(), e.to_string())
            };
            inflight[worker_idx].fetch_sub(1, Ordering::Relaxed);
            update_worker_saturation(model_name, version, inflight);
            if outlier.record_error(worker_idx) {
                prometheus::inc_worker_ejection(model_name, version);
            }
            Err(BatchError {
                worker_idx,
                code,
                message,
                single: None,
            })
        }
    }
}

/// Send a batch with retry on failure. Retries on a different worker (if available).
async fn send_batch_with_retry(
    mut batch: Vec<QueueItem>,
    dispatch: &Arc<BatchDispatch>,
    inflight: &[Arc<AtomicUsize>],
    request_timeout: Duration,
    max_retries: usize,
) {
    let BatchDispatch {
        zmq_clients,
        model_name,
        version,
        ..
    } = &**dispatch;
    // Prune anything abandoned between the collector's check and dispatch:
    // a cancelled token or a closed response channel means no one can receive
    // the result, so spending a worker slot on it is pure waste.
    batch.retain(|item| !item.is_abandoned());
    if batch.is_empty() {
        return;
    }

    // G6/F2/F3 (warmup-gaps audit): an all-warmup batch is synthetic load —
    // it must not touch real-traffic series (queue wait, retries) nor
    // consume the per-slot max_requests recycle budget (worker-scope warmup
    // multiplies the unit count by the worker count; counting it could cross
    // the threshold during load and recycle a slot immediately after every
    // load — a recycle loop, since the respawn re-warms against a fresh
    // budget). The collector never mixes warmup with live items (F5), so a
    // batch is homogeneous and this check is exact.
    let all_warmup = batch.iter().all(|i| i.is_warmup);

    // Decrement queue depth once per item at dispatch start — retries must
    // not decrement again (the guard is taken, so a later drop is a no-op).
    for item in &mut batch {
        item.queue_depth_guard.take();
    }
    // P2-1 扩缩指标：提交 → 首次派发（含攒批等待）采样一次；重试不重复采样。
    if !all_warmup {
        for item in &batch {
            prometheus::observe_queue_wait(
                model_name,
                version,
                item.enqueued_at.elapsed().as_secs_f64(),
            );
        }
    }

    let batch_size = batch.len();

    // Fast path: single worker, or retries disabled (max_retries == 0)
    if zmq_clients.len() <= 1 || max_retries == 0 {
        let result = do_send_batch(&mut batch, dispatch, inflight, request_timeout, &[], 0).await;
        match result {
            Ok(worker_idx) => {
                if !all_warmup {
                    check_worker_budget(dispatch, inflight, worker_idx, batch_size);
                }
            }
            Err(e) => fail_batch_items(&mut batch, &e),
        }
        return;
    }

    let mut excluded: Vec<usize> = Vec::new();
    let mut last_err: Option<BatchError> = None;
    for attempt in 0..max_retries {
        if attempt > 0 {
            // No caller is waiting any more: retrying only burns a worker on
            // a response nobody can receive.
            if batch.iter().all(QueueItem::is_abandoned) {
                return;
            }
            if !all_warmup {
                prometheus::inc_retry(model_name, version);
            }
            // Exponential backoff with jitter, capped so a retry cannot stall
            // a healthy queue behind a flapping worker.
            let backoff_ms = 50u64.saturating_mul(1u64 << (attempt as u32 - 1).min(4));
            let jitter = rand::random::<u64>() % (backoff_ms / 2 + 1);
            tokio::time::sleep(Duration::from_millis(backoff_ms + jitter)).await;
        }
        match do_send_batch(
            &mut batch,
            dispatch,
            inflight,
            request_timeout,
            &excluded,
            attempt as u32,
        )
        .await
        {
            Ok(worker_idx) => {
                if !all_warmup {
                    check_worker_budget(dispatch, inflight, worker_idx, batch_size);
                }
                return;
            }
            Err(e) => {
                if batch.is_empty() {
                    return; // per-item responses already delivered — nothing to retry
                }
                warn!(
                    model = %model_name,
                    version = %version,
                    attempt = attempt + 1,
                    worker_idx = e.worker_idx,
                    "batch failed, retrying on another worker"
                );
                excluded.push(e.worker_idx);
                last_err = Some(e);
            }
        }
    }
    // All retries exhausted — report the last failure to remaining items.
    if let Some(e) = last_err {
        fail_batch_items(&mut batch, &e);
    }
}

/// Record the final worker selection and attempt index on the item's request
/// span. The transport creates the span with these fields `Empty`; the queue
/// is the only place that knows them.
fn record_dispatch_fields(item: &QueueItem, worker_idx: usize, attempt: u32) {
    if let Some(span) = &item.request_span {
        span.record("worker_id", worker_idx as i64);
        span.record("attempt", attempt);
    }
}

/// Attribute a served batch to the slot's rolling-recycle budget; on crossing
/// the slot's jittered threshold, claim the recycle via `claim_recycle` (a
/// dedicated flag — deliberately NOT an ejection, so the status coordinator
/// keeps the version Ready and no half-open probe races the respawn) and
/// spawn the drain+respawn. No-ops when the budget is disabled (threshold 0)
/// or no respawn channel is wired (tests). The counter re-arms only after
/// the claim is won: a refused claim (slot already recycling/ejected/dead)
/// keeps the crossed budget so the next completion retries instead of the
/// cycle being silently discarded.
fn check_worker_budget(
    dispatch: &Arc<BatchDispatch>,
    inflight: &[Arc<AtomicUsize>],
    worker_idx: usize,
    batch_size: usize,
) {
    let Some(budget) = dispatch.budgets.get(worker_idx) else {
        return;
    };
    if budget.threshold == 0 {
        return;
    }
    let prev = budget.count.fetch_add(batch_size, Ordering::Relaxed);
    if prev + batch_size < budget.threshold {
        return;
    }
    if dispatch.respawn_tx.is_none() {
        return;
    }
    if !dispatch.outlier.claim_recycle(worker_idx) {
        // Refused because a sibling holds the recycle ticket: log once per
        // crossed episode (the swap makes the first refusal the winner;
        // re-armed when the claim finally lands below) — the per-completion
        // retry would otherwise flood the log. Refusals with their own
        // recovery path (already recycling / ejected / dead) stay silent.
        if !dispatch.outlier.is_recycling(worker_idx)
            && !dispatch.outlier.is_ejected(worker_idx)
            && !dispatch.outlier.is_dead(worker_idx)
            && dispatch.outlier.recycle_ticket_taken()
            && !budget.waiting_logged.swap(true, Ordering::Relaxed)
        {
            info!(
                model = %dispatch.model_name, version = %dispatch.version, worker_idx,
                "Worker crossed max_requests; waiting for a recycle ticket \
                 (recycle_max_percent cap reached)"
            );
        }
        return;
    }
    budget.count.store(0, Ordering::Relaxed);
    budget.waiting_logged.store(false, Ordering::Relaxed);
    info!(
        model = %dispatch.model_name, version = %dispatch.version, worker_idx,
        threshold = budget.threshold,
        "Worker hit max_requests; rolling recycle"
    );
    crate::task_scope::spawn_observed(
        "queue-recycle",
        recycle_worker(dispatch.clone(), inflight[worker_idx].clone(), worker_idx),
    );
}

/// Rolling recycle of one worker slot (max_requests budget crossed): the slot
/// is already claimed for recycle by the caller; wait for its in-flight
/// batches to finish (bounded — late batches are still served before the stop
/// message, which is FIFO-ordered behind them on the reused PAIR socket),
/// then ask the worker manager for a graceful respawn.
async fn recycle_worker(
    dispatch: Arc<BatchDispatch>,
    slot_inflight: Arc<AtomicUsize>,
    worker_idx: usize,
) {
    let wait = async {
        while slot_inflight.load(Ordering::Relaxed) > 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    if tokio::time::timeout(dispatch.recycle_drain_timeout, wait)
        .await
        .is_err()
    {
        warn!(
            model = %dispatch.model_name, version = %dispatch.version, worker_idx,
            "Recycle drain timed out; stopping worker with batches in flight"
        );
    }
    // G1: streams bypass the queue, so the batch inflight counter above never
    // sees them — wait for the slot's streams separately (G2 already keeps
    // NEW streams off the recycling slot, so this only drains the ones open
    // at claim time).
    let wait_streams = async {
        while dispatch.outlier.stream_inflight(worker_idx) > 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    if tokio::time::timeout(dispatch.recycle_stream_drain_timeout, wait_streams)
        .await
        .is_err()
    {
        // Q2: negotiated close — before evicting, give the slot's streams a
        // grace window to wrap up and end themselves (client sees a normal
        // Done; the routes stay open so wrap-up output still forwards).
        if dispatch.outlier.stream_inflight(worker_idx) > 0
            && dispatch.recycle_stream_grace > Duration::ZERO
        {
            dispatch.zmq_clients[worker_idx]
                .graceful_cancel_all("recycle", dispatch.recycle_stream_grace.as_millis() as u32);
            let grace_wait = async {
                while dispatch.outlier.stream_inflight(worker_idx) > 0 {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            };
            let _ = tokio::time::timeout(dispatch.recycle_stream_grace, grace_wait).await;
        }
        let evicted = dispatch.outlier.stream_inflight(worker_idx);
        if evicted > 0 {
            warn!(
                model = %dispatch.model_name, version = %dispatch.version, worker_idx, evicted,
                "Recycle stream drain timed out; evicting in-flight streams"
            );
            crate::metrics::prometheus::record_recycle_streams_evicted(
                &dispatch.model_name,
                &dispatch.version,
                evicted as u64,
            );
            // Client-visible eviction: every in-flight stream on the slot gets a
            // bounded terminal Error frame (worker-side generators die with the
            // graceful stop that follows). Idempotent when the worker already
            // died (routes are gone).
            dispatch.zmq_clients[worker_idx]
                .fail_all("worker recycling: evicting in-flight streams");
        }
    }
    let Some(tx) = &dispatch.respawn_tx else {
        return; // unreachable: the trigger checked the channel exists
    };
    let _ = tx
        .send(RespawnSignal {
            model_name: dispatch.model_name.clone(),
            version: dispatch.version.clone(),
            worker_id: worker_idx as u32,
            reason: "rolling_recycle",
            graceful: true,
        })
        .await;
}

/// Compute adaptive batch timeout based on current batch size, queue depth, and config.
///
/// Algorithm:
/// - If batch is already full -> return zero (dispatch immediately)
/// - If batch is >50% full -> aggressively reduce timeout
/// - Scale timeout by queue pressure: more pending requests = shorter timeout
/// - Never go below min_timeout
pub fn compute_adaptive_timeout(
    batch_len: usize,
    queue_depth: usize,
    max_batch_size: usize,
    base_timeout: Duration,
    min_timeout: Duration,
    queue_threshold: usize,
) -> Duration {
    if batch_len >= max_batch_size {
        return Duration::ZERO;
    }

    // Fill ratio: how full is the current batch?
    let fill_ratio = batch_len as f32 / max_batch_size.max(1) as f32;

    // Queue pressure: how many items are waiting behind us?
    let queue_pressure = if queue_threshold > 0 {
        (queue_depth as f32 / queue_threshold as f32).min(1.0)
    } else {
        0.0
    };

    // Combined pressure: use the max of fill ratio and queue pressure
    let pressure = fill_ratio.max(queue_pressure);

    // Scale timeout inversely with pressure:
    // pressure 0.0 -> full timeout
    // pressure 0.5 -> half timeout
    // pressure 1.0 -> min timeout
    let scale = 1.0 - pressure * 0.99; // never go fully to 0, keep at least 1% for fairness
    let scaled = base_timeout.mul_f32(scale.max(0.0));

    scaled.max(min_timeout)
}

/// Background task that collects requests into batches and dispatches them.
async fn batch_collector(
    rx: PriorityReceiver,
    tunables: BatchTunables,
    dispatch: Arc<BatchDispatch>,
    worker_inflight: Vec<Arc<AtomicUsize>>,
) {
    let BatchTunables {
        max_batch_size,
        base_timeout,
        adaptive,
        min_timeout,
        queue_threshold,
        request_timeout,
        max_retries,
        queue_timeout,
        queue_timeout_action,
    } = tunables;

    if max_batch_size <= 1 {
        // Fast path: no batching, send immediately and concurrently
        while let Some(mut item) = rx.recv().await {
            item.queue_depth_guard = Some(QueueDepthGuard::new(
                &dispatch.model_name,
                &dispatch.version,
            ));
            let Some(item) = check_queue_timeout(item, queue_timeout, queue_timeout_action) else {
                continue;
            };
            let Some(item) = drop_if_waiter_gone(item) else {
                continue;
            };
            let batch = vec![item];
            let dispatch = dispatch.clone();
            let worker_inflight = worker_inflight.clone();
            crate::task_scope::spawn_observed("queue-dispatch", async move {
                send_batch_with_retry(
                    batch,
                    &dispatch,
                    &worker_inflight,
                    request_timeout,
                    max_retries,
                )
                .await;
            });
        }
        return;
    }

    let mut batch: Vec<QueueItem> = Vec::with_capacity(max_batch_size);
    let mut deadline: Option<tokio::time::Instant> = None;

    loop {
        tokio::select! {
            biased;
            Some(mut item) = rx.recv() => {
                item.queue_depth_guard =
                    Some(QueueDepthGuard::new(&dispatch.model_name, &dispatch.version));
                let Some(item) = check_queue_timeout(
                    item,
                    queue_timeout,
                    queue_timeout_action,
                ) else {
                    continue;
                };
                let Some(item) =
                    drop_if_waiter_gone(item)
                else {
                    continue;
                };
                // F5 (warmup-gaps audit): never batch warmup items with live
                // traffic. A mixed batch can carry conflicting
                // x-lite-worker-id pins — the conflict fallback then drops
                // BOTH pins (the re-warm lands on a random worker while
                // reporting success), and unpinned live items get dragged
                // onto the warmup pin. Flush the open batch on a
                // warmup/live boundary instead; warmup items still batch
                // among themselves (G5 groups are pin-unanimous), and
                // live+live behavior is unchanged.
                if !batch.is_empty() && batch[0].is_warmup != item.is_warmup {
                    let current_batch = std::mem::take(&mut batch);
                    let dispatch = dispatch.clone();
                    let worker_inflight = worker_inflight.clone();
                    crate::task_scope::spawn_observed("queue-dispatch", async move {
                        send_batch_with_retry(current_batch, &dispatch, &worker_inflight, request_timeout, max_retries).await;
                    });
                    deadline = None;
                }
                batch.push(item);
                if batch.len() >= max_batch_size {
                    let current_batch = std::mem::take(&mut batch);
                    let dispatch = dispatch.clone();
                    let worker_inflight = worker_inflight.clone();
                    crate::task_scope::spawn_observed("queue-dispatch", async move {
                        send_batch_with_retry(current_batch, &dispatch, &worker_inflight, request_timeout, max_retries).await;
                    });
                    deadline = None;
                } else if deadline.is_none() {
                    let timeout = if adaptive {
                        let queue_depth = rx.len();
                        compute_adaptive_timeout(
                            batch.len(),
                            queue_depth,
                            max_batch_size,
                            base_timeout,
                            min_timeout,
                            queue_threshold,
                        )
                    } else {
                        base_timeout
                    };
                    deadline = Some(tokio::time::Instant::now() + timeout);
                }
            }
            _ = async {
                if let Some(d) = deadline {
                    tokio::time::sleep_until(d).await;
                } else {
                    std::future::pending::<()>().await;
                }
            }, if deadline.is_some() => {
                if !batch.is_empty() {
                    debug!(model = %dispatch.model_name, version = %dispatch.version, batch_size = batch.len(), "batch timeout");
                    let current_batch = std::mem::take(&mut batch);
                    let dispatch = dispatch.clone();
                    let worker_inflight = worker_inflight.clone();
                    crate::task_scope::spawn_observed("queue-dispatch", async move {
                        send_batch_with_retry(current_batch, &dispatch, &worker_inflight, request_timeout, max_retries).await;
                    });
                }
                deadline = None;
            }
            else => break,
        }
    }

    // Drain remaining items
    if !batch.is_empty() {
        let current_batch = std::mem::take(&mut batch);
        let dispatch = dispatch.clone();
        let worker_inflight = worker_inflight.clone();
        crate::task_scope::spawn_observed("queue-dispatch", async move {
            send_batch_with_retry(
                current_batch,
                &dispatch,
                &worker_inflight,
                request_timeout,
                max_retries,
            )
            .await;
        });
    }
}

/// Background task that periodically probes workers for health.
/// Probes ALL workers concurrently (including ejected ones) for early recovery.
///
/// Failure handling is a two-level escalation on the shared consecutive-error
/// count: reaching the ejection threshold stops routing to the worker
/// ([`OutlierState`]); reaching `kill_threshold` (0 = never) kills + respawns
/// the process via `respawn_tx`.
/// Health-check probe: a Single with empty data (pre-marker workers
/// short-circuit on empty data) AND an explicit `x-lite-probe` meta header
/// (N5) so post-marker workers identify probes by marker — an empty-body
/// real request then runs the pipeline instead of getting a fake 200.
fn health_probe_request(uid: String) -> pb::Request {
    let mut headers = std::collections::HashMap::new();
    headers.insert("x-lite-probe".to_string(), "health-check".to_string());
    pb::Request {
        uid,
        meta: Some(pb::RequestMeta {
            headers,
            ..Default::default()
        }),
        payload: Some(pb::request::Payload::Single(pb::SingleRequest {
            data: Default::default(),
        })),
    }
}

// allow: register_model 单点 spawn 的健康探针管道,参数为探针间隔/超时/
// 阈值等异构部件,无共享上下文可收。
#[allow(clippy::too_many_arguments)]
async fn health_checker(
    interval: Duration,
    probe_timeout: Duration,
    zmq_clients: Vec<Arc<WorkerZmqClient>>,
    outlier: Arc<OutlierState>,
    model_name: String,
    version: String,
    kill_threshold: usize,
    respawn_tx: Option<mpsc::Sender<RespawnSignal>>,
) {
    let uid_prefix = format!("health-{}-{}", model_name, version);
    loop {
        tokio::time::sleep(interval).await;
        // Probe all workers concurrently to avoid O(N * timeout) sequential delay
        let futs: Vec<_> = zmq_clients.iter().enumerate().map(|(idx, client)| {
            let client = client.clone();
            let outlier = outlier.clone();
            let model_name = model_name.clone();
            let version = version.clone();
            let respawn_tx = respawn_tx.clone();
            let uid = format!("{}-{}", uid_prefix, idx);
            async move {
                // A slot mid-rolling-recycle is about to die on purpose —
                // probing its dead window would only accumulate phantom
                // errors and risk a spurious kill escalation against the
                // fresh replacement.
                if outlier.is_recycling(idx) {
                    return;
                }
                let was_ejected = outlier.is_ejected(idx);
                let request = health_probe_request(uid);
                let result = tokio::time::timeout(probe_timeout, client.send(request)).await;
                match result {
                    Ok(Ok(resp)) => {
                        let is_error = crate::worker::protocol::is_error_response(&resp);
                        if is_error {
                            if outlier.record_error(idx) {
                                prometheus::inc_worker_ejection(&model_name, &version);
                            }
                            prometheus::inc_health_check(&model_name, &version, "error");
                            escalate_to_kill(&outlier, idx, kill_threshold, &respawn_tx, &model_name, &version).await;
                        } else {
                            outlier.record_success(idx);
                            prometheus::inc_health_check(&model_name, &version, "ok");
                            if was_ejected {
                                info!(
                                    "Worker {} for {} {} recovered via active health check",
                                    idx, model_name, version
                                );
                            }
                        }
                    }
                    Ok(Err(_)) | Err(_) => {
                        if outlier.record_error(idx) {
                            prometheus::inc_worker_ejection(&model_name, &version);
                        }
                        prometheus::inc_health_check(&model_name, &version, "error");
                        escalate_to_kill(&outlier, idx, kill_threshold, &respawn_tx, &model_name, &version).await;
                        if !was_ejected && outlier.is_ejected(idx) {
                            warn!(model = %model_name, version = %version, worker_idx = idx, "worker ejected");
                        }
                    }
                }
                prometheus::set_worker_health(
                    &model_name,
                    &version,
                    idx,
                    !outlier.is_ejected(idx),
                );
            }
        }).collect();
        futures::future::join_all(futs).await;
    }
}

/// RN-7 (D11): cap on consecutive health-kill escalations per worker slot.
/// A slow-starting worker (startup > threshold × probe interval) used to be
/// killed + respawned forever: each respawn queued the next kill behind the
/// serial listener, and reset_error_count only throttled the loop. After
/// this many kills without an intervening successful probe, escalation stops
/// and the slot stays ejected (traffic keeps avoiding it) — the error log is
/// the operator's cue. A successful probe (record_success) ends the streak.
const MAX_CONSECUTIVE_KILLS: usize = 3;

/// Kill escalation after a failed probe: once the shared consecutive-error
/// count reaches `kill_threshold`, ask the worker manager to kill + respawn
/// the process. `kill_threshold == 0` disables killing (ejection-only).
async fn escalate_to_kill(
    outlier: &OutlierState,
    idx: usize,
    kill_threshold: usize,
    respawn_tx: &Option<mpsc::Sender<RespawnSignal>>,
    model_name: &str,
    version: &str,
) {
    if kill_threshold == 0 || outlier.consecutive_errors(idx) < kill_threshold {
        return;
    }
    // Defense in depth: never hard-kill a slot a rolling recycle is already
    // replacing (probes skip recycling slots, but keep the guard for any
    // future error source reaching this path).
    if outlier.is_recycling(idx) {
        return;
    }
    let Some(tx) = respawn_tx.as_ref() else {
        return;
    };
    if outlier.consecutive_kills(idx) >= MAX_CONSECUTIVE_KILLS {
        error!(
            model = %model_name, version = %version, worker_idx = idx,
            consecutive_kills = outlier.consecutive_kills(idx),
            "Health-kill escalation cap reached; worker stays ejected, not respawning again"
        );
        return;
    }
    error!(
        model = %model_name, version = %version, worker_idx = idx,
        consecutive_failures = outlier.consecutive_errors(idx),
        kill_threshold,
        "Health probe failures reached kill threshold, respawning worker"
    );
    let _ = tx
        .send(RespawnSignal {
            model_name: model_name.to_string(),
            version: version.to_string(),
            worker_id: idx as u32,
            reason: "health_check",
            graceful: false,
        })
        .await;
    outlier.record_kill(idx);
    // Throttle re-sends while the respawn is in flight: the replacement must
    // accumulate kill_threshold fresh failures before the next escalation.
    // Ejection state is left intact so traffic keeps avoiding the dead slot.
    outlier.reset_error_count(idx);
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    mod extra;

    // ===== P8-1 picker tests =====

    fn mk_inflight(loads: &[usize]) -> Vec<Arc<AtomicUsize>> {
        loads
            .iter()
            .map(|&l| Arc::new(AtomicUsize::new(l)))
            .collect()
    }

    fn eject(outlier: &OutlierState, idx: usize) {
        for _ in 0..EjectionConfig::default().error_threshold {
            outlier.record_error(idx);
        }
        assert!(
            outlier.is_ejected(idx),
            "test setup: worker {idx} should be ejected"
        );
    }

    /// Acceptance #1: with no `sequence_id`, `pick_worker` is byte-identical to
    /// the pre-existing `pick_worker_least_loaded` across load / exclude / eject
    /// states — stickiness never pertains the non-affinity path.
    #[test]
    fn pick_worker_non_affinity_matches_least_loaded() {
        let bal = BalanceConfig::default();
        let outlier = OutlierState::new(4);
        let inflight = mk_inflight(&[3, 1, 2, 0]);
        for exclude in [vec![], vec![3usize], vec![1usize, 2]] {
            let got = pick_worker(&inflight, &outlier, &exclude, None, bal);
            let want = pick_worker_least_loaded(&inflight, &outlier, &exclude);
            assert_eq!(
                got, want,
                "non-affinity must match least-loaded (exclude={exclude:?})"
            );
        }
        // with one ejected worker too
        let outlier2 = OutlierState::new(4);
        eject(&outlier2, 0);
        let inflight2 = mk_inflight(&[0, 5, 5, 5]);
        let got = pick_worker(&inflight2, &outlier2, &[], None, bal);
        let want = pick_worker_least_loaded(&inflight2, &outlier2, &[]);
        assert_eq!(got, want);
    }

    #[test]
    fn pick_worker_affinity_honors_healthy_preferred() {
        let bal = BalanceConfig::default();
        let outlier = OutlierState::new(3);
        let inflight = mk_inflight(&[0, 0, 0]); // balanced → preferred not overloaded
        let aff = Some(Affinity {
            seq: "s1".to_string(),
            preferred: Some(2),
        });
        assert_eq!(pick_worker(&inflight, &outlier, &[], aff, bal), 2);
    }

    #[test]
    fn pick_worker_affinity_falls_back_when_preferred_ejected() {
        let bal = BalanceConfig::default();
        let outlier = OutlierState::new(3);
        eject(&outlier, 1); // preferred worker ejected
        let inflight = mk_inflight(&[0, 0, 0]);
        let chosen = pick_worker(
            &inflight,
            &outlier,
            &[],
            Some(Affinity {
                seq: "s1".to_string(),
                preferred: Some(1),
            }),
            bal,
        );
        assert_ne!(chosen, 1, "must not route to an ejected preferred worker");
        // HRW fallback is deterministic for the same sequence
        let chosen2 = pick_worker(
            &inflight,
            &outlier,
            &[],
            Some(Affinity {
                seq: "s1".to_string(),
                preferred: Some(1),
            }),
            bal,
        );
        assert_eq!(chosen, chosen2);
    }

    #[test]
    fn pick_worker_affinity_power_of_two_when_overloaded() {
        // preferred=0 at load 10, others idle → far beyond abs threshold (2)
        let bal = BalanceConfig {
            abs_threshold: 2,
            rel_threshold: 1.5,
        };
        let outlier = OutlierState::new(3);
        let inflight = mk_inflight(&[10, 0, 0]);
        let chosen = pick_worker(
            &inflight,
            &outlier,
            &[],
            Some(Affinity {
                seq: "s1".to_string(),
                preferred: Some(0),
            }),
            bal,
        );
        assert_ne!(
            chosen, 0,
            "an overloaded preferred worker must be abandoned"
        );
        assert!(chosen == 1 || chosen == 2);
    }

    #[test]
    fn rendezvous_is_deterministic_and_skips_ejected() {
        let outlier = OutlierState::new(4);
        eject(&outlier, 0);
        let inflight = mk_inflight(&[0; 4]);
        let a = rendezvous_pick("seq-a", inflight.len(), &outlier, &[]).unwrap();
        let b = rendezvous_pick("seq-a", inflight.len(), &outlier, &[]).unwrap();
        assert_eq!(a, b, "same sequence → same worker (deterministic)");
        assert_ne!(a, 0, "an ejected worker is never chosen");
    }

    // ===== B3 hint 消费：affinity_key 内容亲和 + direct_worker_id 直连钉住 =====

    fn meta_with_headers(headers: &[(&str, &str)]) -> Arc<pb::RequestMeta> {
        Arc::new(pb::RequestMeta {
            headers: headers
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            ..Default::default()
        })
    }

    fn hint_item_rx(
        uid: &str,
        meta: Arc<pb::RequestMeta>,
    ) -> (QueueItem, oneshot::Receiver<pb::Response>) {
        let (tx, rx) = oneshot::channel();
        let item = QueueItem {
            uid: uid.to_string(),
            data: Bytes::new(),
            meta: Some(meta),
            response_tx: tx,
            inflight_guard: None,
            enqueued_at: Instant::now(),
            is_warmup: false,
            queue_depth_guard: None,
            request_span: None,
            cancellation: None,
        };
        (item, rx)
    }

    fn hint_item(uid: &str, meta: Arc<pb::RequestMeta>) -> QueueItem {
        hint_item_rx(uid, meta).0
    }

    #[test]
    fn batch_affinity_uses_affinity_key_when_no_sequence_id() {
        let reg = SequenceRegistry::new(Duration::from_secs(60), 16);
        let batch = vec![hint_item(
            "a",
            meta_with_headers(&[("x-lite-affinity-key", "tenant-42")]),
        )];
        let aff = batch_affinity(&batch, &reg, "m", "1").expect("affinity from header key");
        assert_eq!(aff.seq, "tenant-42");
        assert_eq!(
            aff.preferred, None,
            "affinity_key 无注册表跟踪 → 纯内容哈希路由"
        );
    }

    #[test]
    fn batch_affinity_sequence_id_wins_over_affinity_key() {
        let reg = SequenceRegistry::new(Duration::from_secs(60), 16);
        reg.record("seq-1", "m", "1", 2);
        let meta = pb::RequestMeta {
            sequence_id: Some("seq-1".to_string()),
            headers: [("x-lite-affinity-key".to_string(), "k".to_string())]
                .into_iter()
                .collect(),
            ..Default::default()
        };
        let batch = vec![hint_item("a", Arc::new(meta))];
        let aff = batch_affinity(&batch, &reg, "m", "1").unwrap();
        assert_eq!(aff.seq, "seq-1", "sequence_id 是 affinity_key 的特例，优先");
        assert_eq!(aff.preferred, Some(2), "sequence_id 保留注册表粘性");
    }

    #[test]
    fn affinity_key_routes_deterministically_via_rendezvous() {
        let outlier = OutlierState::new(4);
        let inflight = mk_inflight(&[0; 4]);
        let reg = SequenceRegistry::new(Duration::from_secs(60), 16);
        let pick = |uid: &str| {
            let batch = vec![hint_item(
                uid,
                meta_with_headers(&[("x-lite-affinity-key", "tenant-42")]),
            )];
            let aff = batch_affinity(&batch, &reg, "m", "1");
            pick_worker(&inflight, &outlier, &[], aff, BalanceConfig::default())
        };
        assert_eq!(
            pick("a"),
            pick("b"),
            "同一 affinity_key → 同一 worker（无状态确定性）"
        );
    }

    #[test]
    fn batch_direct_pin_requires_unanimous() {
        let single = vec![hint_item(
            "a",
            meta_with_headers(&[("x-lite-worker-id", "1")]),
        )];
        assert_eq!(batch_direct_pin(&single), Some(1));

        let conflict = vec![
            hint_item("a", meta_with_headers(&[("x-lite-worker-id", "0")])),
            hint_item("b", meta_with_headers(&[("x-lite-worker-id", "1")])),
        ];
        assert_eq!(batch_direct_pin(&conflict), None, "冲突 pin → 退回正常挑选");

        let mixed = vec![
            hint_item("a", meta_with_headers(&[("x-lite-worker-id", "1")])),
            hint_item("b", meta_with_headers(&[])),
        ];
        assert_eq!(batch_direct_pin(&mixed), Some(1), "部分携带 pin → 按携带项");
    }

    #[test]
    fn health_probe_carries_explicit_marker() {
        // N5: the health probe must be identifiable by an explicit marker,
        // not by its empty body — an empty-body real request (e.g. gRPC Infer
        // with no data) must run the model instead of being short-circuited
        // into a fake 200.
        let req = health_probe_request("health-m-1-0".to_string());
        let meta = req.meta.as_ref().expect("probe must carry meta");
        assert_eq!(
            meta.headers.get("x-lite-probe").map(|s| s.as_str()),
            Some("health-check"),
        );
        // Empty data retained: pre-marker workers still short-circuit on it.
        match req.payload {
            Some(pb::request::Payload::Single(s)) => assert!(s.data.is_empty()),
            other => panic!("probe must be a Single request, got {:?}", other),
        }
    }

    /// 注册一个 2-worker 版本（echo worker 以各自 tag 回应，可分辨落点）。
    async fn two_worker_queue(name: &str) -> (InferenceQueue, Arc<OutlierState>) {
        let queue = InferenceQueue::new();
        let config = ModelConfig {
            max_queue_size: 10,
            max_batch_size: 1,
            batch_timeout: 0.0,
            adaptive_batching: false,
            min_batch_timeout: 0.0,
            adaptive_queue_threshold: 0,
            health_check_interval: 0.0,
            ..Default::default()
        };
        let outlier = Arc::new(OutlierState::new(2));
        let mut clients = Vec::new();
        for (i, tag) in [b"w0".as_slice(), b"w1".as_slice()].iter().enumerate() {
            let endpoint = drain_test_endpoint(&format!("{name}-{i}"));
            spawn_tagged_worker(endpoint.clone(), tag.to_vec());
            clients.push(Arc::new(WorkerZmqClient::new(endpoint)));
        }
        queue.register_model("m", "1", &config, vec![], clients, outlier.clone(), None);
        tokio::time::sleep(Duration::from_millis(200)).await;
        (queue, outlier)
    }

    /// PAIR worker：每个请求回一个 data=tag 的 Single（分辨请求落点用）。
    fn spawn_tagged_worker(endpoint: String, tag: Vec<u8>) -> std::thread::JoinHandle<()> {
        use prost::Message;
        std::thread::spawn(move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("worker socket");
            s.connect(&endpoint).expect("worker connect");
            let _ = s.set_rcvtimeo(5000);
            while let Ok(bytes) = s.recv_bytes(0) {
                let req = match pb::Request::decode(bytes.as_slice()) {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                let resp = pb::Response {
                    uid: req.uid,
                    payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                        data: Bytes::from(tag.clone()),
                        ..Default::default()
                    })),
                    ..Default::default()
                };
                if s.send(resp.encode_to_vec(), 0).is_err() {
                    return;
                }
            }
        })
    }

    #[tokio::test]
    async fn try_submit_rejects_direct_pin_out_of_range() {
        let (queue, _outlier) = two_worker_queue("pin-range").await;
        let item = hint_item("p", meta_with_headers(&[("x-lite-worker-id", "5")]));
        let err = queue.try_submit("m", "1", item).unwrap_err();
        assert!(
            matches!(err, QueueError::InvalidWorker(_)),
            "pin 到不存在的 worker → InvalidWorker，got {err:?}"
        );
        // 拒绝不消耗队列容量/计数——随后合法提交必须成功。
        let ok = hint_item("ok", meta_with_headers(&[]));
        assert!(queue.try_submit("m", "1", ok).is_ok());
    }

    #[tokio::test]
    async fn try_submit_rejects_direct_pin_to_ejected_worker() {
        let (queue, outlier) = two_worker_queue("pin-ejected").await;
        for _ in 0..EjectionConfig::default().error_threshold {
            outlier.record_error(1);
        }
        assert!(outlier.is_ejected(1), "setup: worker 1 ejected");

        let item = hint_item("p", meta_with_headers(&[("x-lite-worker-id", "1")]));
        let err = queue.try_submit("m", "1", item).unwrap_err();
        assert!(
            matches!(err, QueueError::InvalidWorker(_)),
            "pin 已剔除 worker → InvalidWorker"
        );

        // pin 健康 worker 仍放行。
        let ok = hint_item("ok", meta_with_headers(&[("x-lite-worker-id", "0")]));
        assert!(queue.try_submit("m", "1", ok).is_ok());
    }

    #[tokio::test]
    async fn dispatch_honors_direct_worker_pin() {
        let (queue, _outlier) = two_worker_queue("pin-dispatch").await;
        for (pin, want) in [(1u32, b"w1".as_slice()), (0, b"w0".as_slice())] {
            let (item, rx) = hint_item_rx(
                "p",
                meta_with_headers(&[("x-lite-worker-id", &pin.to_string())]),
            );
            queue.try_submit("m", "1", item).unwrap();
            let resp = tokio::time::timeout(Duration::from_secs(5), rx)
                .await
                .expect("response in time")
                .expect("channel open");
            let data = match resp.payload {
                Some(pb::response::Payload::Single(s)) => s.data,
                other => panic!("expected Single, got {other:?}"),
            };
            assert_eq!(data, want, "pin={pin} must land on worker {pin}");
        }
    }

    // ===== Key pre-computation tests =====

    /// Dead-waiter dispatch (audit 2026-08-20): when the gateway's
    /// per-request deadline fires first (http/handlers/inference.rs drops
    /// response_rx on timeout), the QueueItem stays queued and is STILL
    /// dispatched — a dead item occupies a max_batch_size slot, the worker
    /// executes it, and the result send fails silently (let _ = at the
    /// dispatch site). queue_timeout=Reject measures enqueue AGE, so any
    /// client deadline shorter than it still dispatches dead requests. The
    /// collector must prune items whose waiter is gone
    /// (response_tx.is_closed()) BEFORE dispatch — the same
    /// "don't burn worker compute on dead clients" contract the B2 CbRemove
    /// sweep enforces on the ZMQ side.
    #[tokio::test]
    async fn collector_must_not_dispatch_items_whose_waiter_timed_out() {
        let queue = InferenceQueue::new();
        let config = ModelConfig {
            max_queue_size: 10,
            max_batch_size: 1,
            batch_timeout: 0.0,
            adaptive_batching: false,
            min_batch_timeout: 0.0,
            adaptive_queue_threshold: 0,
            health_check_interval: 0.0,
            ..Default::default()
        };
        let outlier = Arc::new(OutlierState::new(1));
        let endpoint = drain_test_endpoint("dead-waiter-0");
        let received = spawn_recording_worker(endpoint.clone());
        let client = Arc::new(WorkerZmqClient::new(endpoint));
        queue.register_model("m", "1", &config, vec![], vec![client], outlier, None);
        tokio::time::sleep(Duration::from_millis(200)).await;

        // A's waiter goes away (gateway deadline) before the collector
        // dispatches it. try_submit is sync and this is a current-thread
        // runtime, so the collector cannot interleave between the submit
        // and the drop — the item is provably dead-waiter at dispatch time.
        let (dead, dead_rx) = hint_item_rx("dead", meta_with_headers(&[]));
        queue.try_submit("m", "1", dead).unwrap();
        drop(dead_rx);
        tokio::time::sleep(Duration::from_millis(150)).await;

        let (live, live_rx) = hint_item_rx("live", meta_with_headers(&[]));
        queue.try_submit("m", "1", live).unwrap();
        tokio::time::timeout(Duration::from_secs(5), live_rx)
            .await
            .expect("live request answered in time")
            .expect("live channel open");
        tokio::time::sleep(Duration::from_millis(100)).await;

        let got = received.lock().unwrap().clone();
        assert!(
            got.iter().any(|u| u == "live"),
            "the live request must be dispatched; received: {got:?}"
        );
        assert!(
            !got.iter().any(|u| u == "dead"),
            "the dead-waiter item must be pruned before dispatch, not executed \
             by the worker; received: {got:?}"
        );
    }

    /// E1: a cancelled attempt token prunes its queued item exactly like a
    /// dropped response channel. Without this, a disconnected client's request
    /// would keep burning a batch slot and worker compute.
    #[tokio::test]
    async fn collector_must_not_dispatch_items_whose_token_cancelled() {
        let queue = InferenceQueue::new();
        let config = ModelConfig {
            max_queue_size: 10,
            max_batch_size: 1,
            batch_timeout: 0.0,
            adaptive_batching: false,
            min_batch_timeout: 0.0,
            adaptive_queue_threshold: 0,
            health_check_interval: 0.0,
            ..Default::default()
        };
        let outlier = Arc::new(OutlierState::new(1));
        let endpoint = drain_test_endpoint("cancelled-waiter-0");
        let received = spawn_recording_worker(endpoint.clone());
        let client = Arc::new(WorkerZmqClient::new(endpoint));
        queue.register_model("m", "1", &config, vec![], vec![client], outlier, None);
        tokio::time::sleep(Duration::from_millis(200)).await;

        let token = CancellationToken::new();
        let (mut cancelled, cancelled_rx) = hint_item_rx("cancelled", meta_with_headers(&[]));
        cancelled.cancellation = Some(token.clone());
        queue.try_submit("m", "1", cancelled).unwrap();
        token.cancel();
        tokio::time::sleep(Duration::from_millis(150)).await;

        let (live, live_rx) = hint_item_rx("live", meta_with_headers(&[]));
        queue.try_submit("m", "1", live).unwrap();
        tokio::time::timeout(Duration::from_secs(5), live_rx)
            .await
            .expect("live request answered in time")
            .expect("live channel open");
        tokio::time::sleep(Duration::from_millis(100)).await;

        let got = received.lock().unwrap().clone();
        assert!(
            got.iter().any(|u| u == "live"),
            "the live request must be dispatched; received: {got:?}"
        );
        assert!(
            !got.iter().any(|u| u == "cancelled"),
            "a cancelled item must be pruned before dispatch; received: {got:?}"
        );
        assert!(
            cancelled_rx.await.is_err(),
            "the cancelled request's waiter must observe no response"
        );
    }

    /// PAIR worker: records every received uid, replies with an empty Single.
    fn spawn_recording_worker(endpoint: String) -> Arc<std::sync::Mutex<Vec<String>>> {
        use prost::Message;
        let received = Arc::new(std::sync::Mutex::new(Vec::new()));
        let rec = received.clone();
        std::thread::spawn(move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("worker socket");
            s.connect(&endpoint).expect("worker connect");
            let _ = s.set_rcvtimeo(5000);
            while let Ok(bytes) = s.recv_bytes(0) {
                let req = match pb::Request::decode(bytes.as_slice()) {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                rec.lock().unwrap().push(req.uid.clone());
                let resp = pb::Response {
                    uid: req.uid,
                    payload: Some(pb::response::Payload::Single(pb::SingleResponse::default())),
                    ..Default::default()
                };
                if s.send(resp.encode_to_vec(), 0).is_err() {
                    return;
                }
            }
        });
        received
    }

    #[tokio::test]
    async fn test_register_model_aborts_old_collector() {
        let queue = InferenceQueue::new();
        let config = ModelConfig {
            max_queue_size: 10,
            max_batch_size: 1,
            batch_timeout: 0.0,
            adaptive_batching: false,
            min_batch_timeout: 0.0,
            adaptive_queue_threshold: 0,
            ..Default::default()
        };

        let outlier = Arc::new(OutlierState::new(0));
        queue.register_model("test_model", "1", &config, vec![], vec![], outlier, None);
        let first_handle = queue
            .queues
            .get(&model_version_key("test_model", "1"))
            .unwrap()
            .collector
            .clone();
        assert!(!first_handle.is_finished());

        // Re-register should abort the first collector
        let outlier = Arc::new(OutlierState::new(0));
        queue.register_model("test_model", "1", &config, vec![], vec![], outlier, None);
        let second_handle = queue
            .queues
            .get(&model_version_key("test_model", "1"))
            .unwrap()
            .collector
            .clone();

        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            first_handle.is_finished(),
            "old collector should be aborted"
        );
        assert!(
            !second_handle.is_finished(),
            "new collector should still be running"
        );
    }

    // ===== Graceful drain tests (§4.2) =====

    /// Spawn a PAIR-socket worker that answers every unary request with a
    /// Single Error carrying the given numeric `status_code` — a
    /// deterministic request-level failure (e.g. the model rejected a
    /// malformed payload with BadRequestError).
    fn spawn_status_code_worker(endpoint: String, status_code: i32) -> std::thread::JoinHandle<()> {
        use prost::Message;
        std::thread::spawn(move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("worker socket");
            s.connect(&endpoint).expect("worker connect");
            let _ = s.set_rcvtimeo(5000);
            while let Ok(bytes) = s.recv_bytes(0) {
                let req = match pb::Request::decode(bytes.as_slice()) {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                let resp = pb::Response {
                    uid: req.uid,
                    payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                        status: Some(pb::Status {
                            code: "Error".to_string(),
                            message: "bad request".to_string(),
                        }),
                        status_code,
                        ..Default::default()
                    })),
                    ..Default::default()
                };
                if s.send(resp.encode_to_vec(), 0).is_err() {
                    return;
                }
            }
        })
    }

    fn drain_test_endpoint(name: &str) -> String {
        #[cfg(unix)]
        {
            format!(
                "ipc://{}",
                std::env::temp_dir()
                    .join(format!(
                        "lite-server-dq-{}-{}.sock",
                        name,
                        std::process::id()
                    ))
                    .display()
            )
        }
        #[cfg(windows)]
        {
            format!("tcp://127.0.0.1:{}", 34000 + std::process::id() % 1000)
        }
    }

    /// Spawn a PAIR-socket worker that answers every unary request with an
    /// empty Single response after `delay` (simulating in-flight work).
    fn spawn_echo_worker(endpoint: String, delay: Duration) -> std::thread::JoinHandle<()> {
        use prost::Message;
        std::thread::spawn(move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("worker socket");
            s.connect(&endpoint).expect("worker connect");
            let _ = s.set_rcvtimeo(5000);
            while let Ok(bytes) = s.recv_bytes(0) {
                let req = match pb::Request::decode(bytes.as_slice()) {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                std::thread::sleep(delay);
                let resp = pb::Response {
                    uid: req.uid,
                    payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                        data: Bytes::new(),
                        ..Default::default()
                    })),
                    ..Default::default()
                };
                if s.send(resp.encode_to_vec(), 0).is_err() {
                    return;
                }
            }
        })
    }

    #[tokio::test]
    async fn test_begin_drain_rejects_new_but_completes_inflight() {
        let endpoint = drain_test_endpoint("drain");
        let _worker = spawn_echo_worker(endpoint.clone(), Duration::from_millis(300));

        let queue = InferenceQueue::new();
        let config = ModelConfig {
            max_queue_size: 10,
            max_batch_size: 1,
            batch_timeout: 0.0,
            adaptive_batching: false,
            min_batch_timeout: 0.0,
            adaptive_queue_threshold: 0,
            health_check_interval: 0.0,
            ..Default::default()
        };
        let outlier = Arc::new(OutlierState::new(1));
        let client = Arc::new(WorkerZmqClient::new(endpoint));
        queue.register_model("m", "1", &config, vec![], vec![client], outlier, None);
        // Let the PAIR connect establish.
        tokio::time::sleep(Duration::from_millis(200)).await;

        // Submit a request; the echo worker holds it ~300ms.
        let (resp_tx, resp_rx) = oneshot::channel();
        queue
            .try_submit(
                "m",
                "1",
                QueueItem {
                    uid: "inflight".to_string(),
                    data: Bytes::new(),
                    meta: None,
                    response_tx: resp_tx,
                    inflight_guard: None,
                    enqueued_at: Instant::now(),
                    is_warmup: false,
                    queue_depth_guard: None,
                    request_span: None,
                    cancellation: None,
                },
            )
            .unwrap();

        // Drain: new submissions are rejected immediately...
        let drain = queue.begin_drain("m", "1").expect("queue must exist");
        let (late_tx, _late_rx) = oneshot::channel();
        let err = queue
            .try_submit(
                "m",
                "1",
                QueueItem {
                    uid: "late".to_string(),
                    data: Bytes::new(),
                    meta: None,
                    response_tx: late_tx,
                    inflight_guard: None,
                    enqueued_at: Instant::now(),
                    is_warmup: false,
                    queue_depth_guard: None,
                    request_span: None,
                    cancellation: None,
                },
            )
            .unwrap_err();
        assert!(matches!(err, QueueError::NotFound));

        // ...while the in-flight request still gets its real response.
        tokio::time::timeout(Duration::from_secs(5), drain.wait_idle())
            .await
            .expect("in-flight request must drain");
        let resp = tokio::time::timeout(Duration::from_secs(1), resp_rx)
            .await
            .expect("response must arrive promptly after drain")
            .expect("in-flight response channel must not be dropped");
        assert!(matches!(
            resp.payload,
            Some(pb::response::Payload::Single(_))
        ));
        drain.abort();
    }

    #[tokio::test]
    async fn test_begin_drain_idle_queue_drains_immediately() {
        let queue = InferenceQueue::new();
        let config = ModelConfig {
            max_queue_size: 10,
            max_batch_size: 1,
            batch_timeout: 0.0,
            adaptive_batching: false,
            min_batch_timeout: 0.0,
            adaptive_queue_threshold: 0,
            health_check_interval: 0.0,
            ..Default::default()
        };
        let outlier = Arc::new(OutlierState::new(0));
        queue.register_model("m", "1", &config, vec![], vec![], outlier, None);

        let drain = queue.begin_drain("m", "1").expect("queue must exist");
        tokio::time::timeout(Duration::from_millis(500), drain.wait_idle())
            .await
            .expect("idle queue must drain immediately");

        // Draining an unknown version yields no handle.
        assert!(queue.begin_drain("m", "2").is_none());
        drain.abort();
    }

    #[tokio::test]
    async fn test_drain_abort_stops_collector() {
        let queue = InferenceQueue::new();
        let config = ModelConfig {
            max_queue_size: 10,
            max_batch_size: 1,
            batch_timeout: 0.0,
            adaptive_batching: false,
            min_batch_timeout: 0.0,
            adaptive_queue_threshold: 0,
            health_check_interval: 0.0,
            ..Default::default()
        };

        let outlier = Arc::new(OutlierState::new(0));
        queue.register_model("test_model", "1", &config, vec![], vec![], outlier, None);
        let handle = queue
            .queues
            .get(&model_version_key("test_model", "1"))
            .unwrap()
            .collector
            .clone();
        assert!(!handle.is_finished());

        let drain = queue
            .begin_drain("test_model", "1")
            .expect("queue must exist");
        drain.abort();

        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            handle.is_finished(),
            "collector should be aborted after drain abort"
        );
    }

    // ===== Phase 1: Bytes-based zero-copy tests =====

    #[test]
    fn test_queue_item_data_is_bytes() {
        // QueueItem.data should be Bytes, not Vec<u8>
        let data = Bytes::from(vec![1u8, 2, 3, 4]);
        let (tx, _rx) = oneshot::channel();
        let item = QueueItem {
            uid: "test".to_string(),
            data: data.clone(),
            meta: None,
            response_tx: tx,
            inflight_guard: None,
            enqueued_at: Instant::now(),
            is_warmup: false,
            queue_depth_guard: None,
            request_span: None,
            cancellation: None,
        };
        // Bytes::clone shares the same underlying buffer
        let cloned_data = item.data.clone();
        assert_eq!(
            item.data.as_ptr(),
            cloned_data.as_ptr(),
            "Bytes::clone should share the same buffer (zero-copy)"
        );
    }

    #[test]
    fn test_bytes_clone_is_refcount_not_data_copy() {
        // Cloning Bytes should NOT copy the underlying data
        let payload = vec![0u8; 4096]; // 4KB payload
        let data = Bytes::from(payload);
        let ptr = data.as_ptr();

        // Simulate what send_batch does: clone N times for batch items
        let clones: Vec<Bytes> = (0..10).map(|_| data.clone()).collect();

        for (i, clone) in clones.iter().enumerate() {
            assert_eq!(
                clone.as_ptr(),
                ptr,
                "clone[{}] should share the same buffer, not copy",
                i
            );
        }
        // All clones + original share the same refcount
        assert_eq!(data.as_ptr(), ptr);
    }

    #[test]
    fn test_bytes_to_vec_for_protobuf() {
        // Bytes must be convertible to Vec<u8> for prost-generated proto types
        let data = Bytes::from(vec![10u8, 20, 30]);
        let vec_data: Vec<u8> = data.to_vec();
        assert_eq!(vec_data, vec![10, 20, 30]);

        // Verify it works with SingleRequest.data: Bytes
        let single = pb::SingleRequest { data: data.clone() };
        assert_eq!(single.data, Bytes::from_static(&[10, 20, 30]));
    }

    #[test]
    fn test_queue_item_with_meta_bytes_shares_buffer() {
        // When QueueItem has both data and meta.payload pointing to same Bytes,
        // cloning should not duplicate the payload
        let payload_bytes = Bytes::from(vec![1u8; 1024]);
        let (tx, _rx) = oneshot::channel();

        let meta = Arc::new(pb::RequestMeta {
            route: "/infer".to_string(),
            headers: Default::default(),
            client_ip: "127.0.0.1".to_string(),
            request_id: "req-1".to_string(),
            timestamp_ns: 0,
            payload: payload_bytes.clone(),
            ..Default::default()
        });

        let item = QueueItem {
            uid: "u1".to_string(),
            data: payload_bytes.clone(),
            meta: Some(meta),
            response_tx: tx,
            inflight_guard: None,
            enqueued_at: Instant::now(),
            is_warmup: false,
            queue_depth_guard: None,
            request_span: None,
            cancellation: None,
        };

        // Cloning the item's data is zero-copy
        let data_clone = item.data.clone();
        assert_eq!(item.data.as_ptr(), data_clone.as_ptr());

        // Cloning meta is also zero-copy (Arc refcount)
        let meta_clone = item.meta.clone();
        let meta_ptr = item.meta.as_ref().unwrap().as_ref() as *const pb::RequestMeta;
        let clone_ptr = meta_clone.as_ref().unwrap().as_ref() as *const pb::RequestMeta;
        assert_eq!(meta_ptr, clone_ptr);
    }

    #[test]
    fn test_bytes_from_bytes_is_zero_copy_equivalent_to_clone() {
        // bytes::Bytes::from(Bytes) should be a zero-copy refcount bump,
        // equivalent to .clone(). Proves the redundant wrapper is harmless but unnecessary.
        let payload = Bytes::from(vec![0u8; 512]);
        let via_from = payload.clone();
        let via_clone = payload.clone();

        // Both share the same underlying buffer
        assert_eq!(payload.as_ptr(), via_from.as_ptr());
        assert_eq!(payload.as_ptr(), via_clone.as_ptr());
        // They are logically equal
        assert_eq!(via_from, via_clone);
    }

    #[tokio::test]
    async fn test_batch_send_with_bytes_data() {
        // Full integration: QueueItem with Bytes flows through the priority
        // channel and send_batch builds correct protobuf request without data
        // corruption.
        let (tx, rx) = priority_channel(10);

        let payload = Bytes::from(r#"{"input":"hello"}"#.as_bytes().to_vec());
        let (resp_tx, resp_rx) = oneshot::channel();
        let item = QueueItem {
            uid: "req-1".to_string(),
            data: payload.clone(),
            meta: None,
            response_tx: resp_tx,
            inflight_guard: None,
            enqueued_at: Instant::now(),
            is_warmup: false,
            queue_depth_guard: None,
            request_span: None,
            cancellation: None,
        };
        tx.try_send(item, 0).unwrap();

        // Receive and verify data integrity
        let received = rx.recv().await.unwrap();
        assert_eq!(received.data, payload);
        assert_eq!(received.uid, "req-1");

        // Build proto request from Bytes data (simulates send_batch logic)
        let proto_data = received.data.clone();
        let single = pb::SingleRequest { data: proto_data };
        assert_eq!(
            single.data,
            Bytes::from_static(r#"{"input":"hello"}"#.as_bytes())
        );

        // Send a mock response
        let _ = received.response_tx.send(pb::Response {
            uid: "req-1".to_string(),
            payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                data: Bytes::from_static(b"ok"),
                headers: Default::default(),
                status: Some(pb::Status {
                    code: "Ok".to_string(),
                    message: String::new(),
                }),

                ..Default::default()
            })),
            metrics: None,
        });

        let resp = resp_rx.await.unwrap();
        assert_eq!(resp.uid, "req-1");
    }

    // ===== batch_item_to_single_response: per-item field propagation =====

    #[test]
    fn test_batch_item_to_single_propagates_per_item_fields() {
        // A batch item carrying its own status_code / media_type / headers
        // (e.g. early 400 from before_decode_request, custom headers from after_encode_response)
        // must reach the caller's SingleResponse intact.
        let headers = std::collections::HashMap::from([("x-item".to_string(), "bad".to_string())]);
        let item = pb::BatchItemResponse {
            uid: "u1".to_string(),
            data: Bytes::from_static(b"{\"error\":\"bad\"}"),
            status: Some(pb::Status {
                code: "Ok".to_string(),
                message: String::new(),
            }),
            status_code: 400,
            media_type: "text/html".to_string(),
            headers,
        };

        let resp = batch_item_to_single_response("u1".to_string(), Some(&item), None);
        let Some(pb::response::Payload::Single(single)) = resp.payload else {
            panic!("expected Single payload");
        };
        assert_eq!(single.status.unwrap().code, "Ok");
        assert_eq!(single.status_code, 400);
        assert_eq!(single.media_type, "text/html");
        assert_eq!(
            single.headers.get("x-item").map(|s| s.as_str()),
            Some("bad")
        );
        assert_eq!(single.data, Bytes::from_static(b"{\"error\":\"bad\"}"));
    }

    #[test]
    fn test_batch_item_to_single_missing_item_is_error() {
        // A uid absent from the worker's BatchResponse maps to an Error
        // SingleResponse (and must not inherit batch metrics).
        let resp = batch_item_to_single_response("u2".to_string(), None, None);
        let Some(pb::response::Payload::Single(single)) = resp.payload else {
            panic!("expected Single payload");
        };
        let status = single.status.unwrap();
        assert_eq!(status.code, "Error");
        assert_eq!(status.message, "missing in batch response");
        assert!(resp.metrics.is_none());
    }

    // ===== Phase 2: Arc<RequestMeta> zero-copy tests =====

    #[test]
    fn test_queue_item_meta_is_arc() {
        // QueueItem.meta should be Option<Arc<RequestMeta>>, not Option<RequestMeta>
        let meta = pb::RequestMeta {
            route: "/infer".to_string(),
            headers: {
                let mut h = std::collections::HashMap::new();
                h.insert("content-type".to_string(), "application/json".to_string());
                h
            },
            client_ip: "127.0.0.1".to_string(),
            request_id: "req-1".to_string(),
            timestamp_ns: 1234567890,
            payload: Bytes::from_static(&[1u8, 2, 3]),
            ..Default::default()
        };
        let (tx, _rx) = oneshot::channel();
        let item = QueueItem {
            uid: "test".to_string(),
            data: Bytes::new(),
            meta: Some(Arc::new(meta)),
            response_tx: tx,
            inflight_guard: None,
            enqueued_at: Instant::now(),
            is_warmup: false,
            queue_depth_guard: None,
            request_span: None,
            cancellation: None,
        };
        // Cloning meta should be a refcount bump, not a deep copy
        let meta_clone = item.meta.clone();
        let meta_ptr = item.meta.as_ref().unwrap().as_ref() as *const pb::RequestMeta;
        let clone_ptr = meta_clone.as_ref().unwrap().as_ref() as *const pb::RequestMeta;
        assert_eq!(
            meta_ptr, clone_ptr,
            "Arc<RequestMeta> clone should share the same allocation"
        );
    }

    #[test]
    fn test_arc_meta_batch_clone_is_cheap() {
        // Simulates send_batch batch path: N items share meta via Arc
        let meta = Arc::new(pb::RequestMeta {
            route: "/infer".to_string(),
            headers: {
                let mut h = std::collections::HashMap::new();
                for i in 0..50 {
                    h.insert(format!("header-{}", i), format!("value-{}", i));
                }
                h
            },
            client_ip: "10.0.0.1".to_string(),
            request_id: "req-batch".to_string(),
            timestamp_ns: 9999999,
            payload: Bytes::from(vec![0u8; 4096]), // 4KB payload
            ..Default::default()
        });

        // Simulate batch items each holding Arc<RequestMeta>
        let items: Vec<(String, Arc<pb::RequestMeta>)> = (0..100)
            .map(|i| (format!("uid-{}", i), Arc::clone(&meta)))
            .collect();

        // All should share the same allocation
        let ptr = meta.as_ref() as *const pb::RequestMeta;
        for (uid, item_meta) in &items {
            assert_eq!(
                item_meta.as_ref() as *const pb::RequestMeta,
                ptr,
                "batch item {} should share meta via Arc",
                uid
            );
        }
    }

    // ===== Outlier Detection tests =====

    #[tokio::test]
    async fn test_outlier_eject_after_consecutive_errors() {
        let outlier = OutlierState::new(3);
        // Not ejected initially
        assert!(!outlier.is_ejected(0));

        // Below threshold — not ejected
        outlier.record_error(0);
        outlier.record_error(0);
        assert!(!outlier.is_ejected(0));

        // At threshold — ejected
        outlier.record_error(0);
        assert!(outlier.is_ejected(0));
    }

    #[test]
    fn test_outlier_never_ejects_when_threshold_zero() {
        // §3: ejection_error_threshold == 0 disables outlier ejection entirely.
        let cfg = EjectionConfig {
            error_threshold: 0,
            timeout: Duration::from_secs(30),
            max_percent: 50,
            max_timeout: Duration::from_secs(300),
            recycle_max_percent: 10,
        };
        let outlier = OutlierState::with_config(2, &cfg);
        for _ in 0..10 {
            assert!(!outlier.record_error(0), "threshold 0 must never eject");
        }
        assert!(!outlier.is_ejected(0));
    }

    #[test]
    fn test_outlier_ejects_at_configured_threshold() {
        // §3: the threshold is configurable (here 2, not the default 3).
        let cfg = EjectionConfig {
            error_threshold: 2,
            timeout: Duration::from_secs(30),
            max_percent: 50,
            max_timeout: Duration::from_secs(300),
            recycle_max_percent: 10,
        };
        let outlier = OutlierState::with_config(1, &cfg);
        assert!(!outlier.record_error(0)); // 1st error, below threshold 2
        assert!(outlier.record_error(0)); // 2nd error → eject
        assert!(outlier.is_ejected(0));
    }

    #[test]
    fn test_outlier_consecutive_errors_accessor() {
        let outlier = OutlierState::new(2);
        assert_eq!(outlier.consecutive_errors(0), 0);
        outlier.record_error(0);
        outlier.record_error(0);
        assert_eq!(outlier.consecutive_errors(0), 2);
        outlier.record_success(0);
        assert_eq!(outlier.consecutive_errors(0), 0);
        // Unknown index reads as 0 rather than panicking.
        assert_eq!(outlier.consecutive_errors(99), 0);
    }

    #[test]
    fn test_outlier_reset_clears_count_and_ejection() {
        // Used when a worker's process is replaced: the new process must
        // start with neither an error history nor an ejection.
        let outlier = OutlierState::new(1);
        outlier.record_error(0);
        outlier.record_error(0);
        outlier.record_error(0);
        assert!(outlier.is_ejected(0));
        outlier.reset(0);
        assert!(!outlier.is_ejected(0));
        assert_eq!(outlier.consecutive_errors(0), 0);
        // Unknown index is a no-op.
        outlier.reset(99);
    }

    #[test]
    fn test_outlier_reset_error_count_keeps_ejection() {
        // After a kill signal is sent, the count is throttled but the dead
        // slot must stay ejected until the replacement proves healthy.
        let outlier = OutlierState::new(1);
        outlier.record_error(0);
        outlier.record_error(0);
        outlier.record_error(0);
        assert!(outlier.is_ejected(0));
        outlier.reset_error_count(0);
        assert_eq!(outlier.consecutive_errors(0), 0);
        assert!(
            outlier.is_ejected(0),
            "ejection must survive error-count reset"
        );
    }

    // ===== 熔断器：指数退避 + 半开试探（B1 sgl-router 清单兑现）=====

    /// 短超时熔断配置：threshold=1 即熔断。base 200ms / 上限 2000ms（不是 60ms：
    /// 半开/退避测试用真实 sleep,60ms base + 80ms sleep 只留 20ms 余量,macOS
    /// CI 定时器抖动会翻转边界断言;200ms base 留 ~100ms 余量,稳）。
    fn breaker_cfg() -> EjectionConfig {
        EjectionConfig {
            error_threshold: 1,
            timeout: Duration::from_millis(200),
            max_percent: 50,
            max_timeout: Duration::from_millis(2_000),
            recycle_max_percent: 10,
        }
    }

    #[test]
    fn half_open_probe_failure_reopens_with_longer_backoff() {
        // A failed half-open probe must re-open the circuit with a LONGER
        // (exponential) backoff: the ejection series increments, so
        // backoff(series) doubles. Assert the series + backoff VALUE directly
        // — the old sleep-based "still ejected at 2×base / half-open after
        // 2×base" checks flaked on macOS CI (>30% timer variance). Only the
        // half-open TRANSITION uses a real sleep (one timing point, generous
        // margin) and it was reliable across CI runs.
        let outlier = OutlierState::with_config(1, &breaker_cfg());
        outlier.record_error(0); // threshold 1 → eject, series 1, backoff = base
        assert!(outlier.is_ejected(0));
        assert_eq!(
            outlier.workers[0].ejection_series.load(Ordering::Relaxed),
            1
        );

        std::thread::sleep(Duration::from_millis(300)); // > 200ms base → half-open
        assert!(!outlier.is_ejected(0), "退避期满 → 半开（可试探）");

        // 半开试探失败 → 立即重熔断（不等 threshold）；series 1→2，退避升为 2×base。
        assert!(
            outlier.record_error(0),
            "half-open probe failure is a new ejection event"
        );
        assert!(outlier.is_ejected(0));
        assert_eq!(
            outlier.workers[0].ejection_series.load(Ordering::Relaxed),
            2,
            "half-open probe failure doubles the backoff series"
        );
        assert_eq!(
            outlier.backoff(2),
            outlier.backoff(1) * 2,
            "backoff(2) is exactly 2× backoff(1) — exponential, not capped here"
        );
    }

    #[test]
    fn half_open_probe_success_closes_and_resets_backoff_series() {
        // Assert the series counter directly (timing-free) instead of via
        // wall-clock sleeps — see half_open_probe_failure_reopens_with_longer_backoff.
        let outlier = OutlierState::with_config(1, &breaker_cfg());
        outlier.record_error(0);
        assert_eq!(
            outlier.workers[0].ejection_series.load(Ordering::Relaxed),
            1
        );
        std::thread::sleep(Duration::from_millis(300));
        assert!(!outlier.is_ejected(0)); // 半开

        outlier.record_success(0); // 试探成功 → 闭合 + 退避级数清零
        assert!(!outlier.is_ejected(0));
        assert_eq!(outlier.consecutive_errors(0), 0);
        assert_eq!(
            outlier.workers[0].ejection_series.load(Ordering::Relaxed),
            0,
            "success closes the circuit and resets the backoff series"
        );

        // 级数已清零：再次熔断回到 series 1（base 退避），而非 2×base。
        outlier.record_error(0);
        assert!(outlier.is_ejected(0));
        assert_eq!(
            outlier.workers[0].ejection_series.load(Ordering::Relaxed),
            1,
            "series reset → next ejection starts at base backoff (series 1, not 2)"
        );
    }

    #[test]
    fn backoff_capped_at_max_timeout() {
        let cfg = EjectionConfig {
            error_threshold: 1,
            timeout: Duration::from_millis(50),
            max_percent: 50,
            max_timeout: Duration::from_millis(120),
            recycle_max_percent: 10,
        };
        let outlier = OutlierState::with_config(1, &cfg);
        // series: 1→50ms, 2→100ms, 3→min(200,120)=120ms, 4→cap 120ms
        for (round, expected_ms) in [50u64, 100, 120, 120].iter().enumerate() {
            outlier.record_error(0);
            assert!(outlier.is_ejected(0), "round {round}: must be ejected");
            std::thread::sleep(Duration::from_millis(expected_ms + 30));
            assert!(
                !outlier.is_ejected(0),
                "round {round}: after {expected_ms}ms+margin must be half-open (cap=120ms)"
            );
        }
    }

    #[test]
    fn closed_worker_success_clears_errors_without_touching_series() {
        // 闭合态普通成功：清零连续错误（既有语义），不影响退避级数。
        let outlier = OutlierState::with_config(1, &breaker_cfg());
        outlier.record_error(0);
        assert!(outlier.is_ejected(0));
        outlier.reset(0); // 模拟进程替换：全清
        outlier.record_success(0);
        assert!(!outlier.is_ejected(0));
        assert_eq!(outlier.consecutive_errors(0), 0);
    }

    // ===== Health-check kill escalation =====

    /// Endpoint with a bound client but no worker ever connecting — every
    /// probe times out. Models a hung worker.
    fn unreachable_endpoint(name: &str) -> String {
        #[cfg(unix)]
        {
            format!(
                "ipc://{}",
                std::env::temp_dir()
                    .join(format!(
                        "lite-server-hc-{}-{}.sock",
                        name,
                        std::process::id()
                    ))
                    .display()
            )
        }
        #[cfg(windows)]
        {
            format!("tcp://127.0.0.1:{}", 35000 + std::process::id() % 1000)
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_health_checker_escalates_to_kill() {
        // kill_threshold=2, ejection threshold=1: the first failed probe
        // ejects, the second triggers a kill+respawn signal.
        let queue = InferenceQueue::new();
        let config = ModelConfig {
            max_queue_size: 10,
            health_check_interval: 0.05,
            health_check_timeout: 0.05,
            health_check_kill_threshold: 2,
            ..Default::default()
        };
        let (respawn_tx, mut respawn_rx) = mpsc::channel(8);
        let ejection_cfg = EjectionConfig {
            error_threshold: 1,
            timeout: Duration::from_secs(60),
            max_percent: 100,
            max_timeout: Duration::from_secs(300),
            recycle_max_percent: 10,
        };
        let outlier = Arc::new(OutlierState::with_config(1, &ejection_cfg));
        let outlier_probe = outlier.clone();
        let client = Arc::new(WorkerZmqClient::new(unreachable_endpoint("kill")));
        queue.register_model(
            "m",
            "1",
            &config,
            vec![],
            vec![client],
            outlier,
            Some(respawn_tx),
        );

        let sig = tokio::time::timeout(Duration::from_secs(10), respawn_rx.recv())
            .await
            .expect("kill escalation must signal respawn")
            .expect("respawn channel must stay open");
        assert_eq!(sig.model_name, "m");
        assert_eq!(sig.version, "1");
        assert_eq!(sig.worker_id, 0);
        assert_eq!(sig.reason, "health_check");
        assert!(
            outlier_probe.is_ejected(0),
            "first failure must have ejected the worker"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn should_not_probe_or_escalate_recycling_slot() {
        // kill_threshold=1: a single failed probe would escalate — but a slot
        // mid-rolling-recycle is dying on purpose, so probes must skip its
        // dead window instead of accumulating phantom errors that would
        // hard-kill the fresh replacement.
        let queue = InferenceQueue::new();
        let config = ModelConfig {
            max_queue_size: 10,
            health_check_interval: 0.05,
            health_check_timeout: 0.05,
            health_check_kill_threshold: 1,
            ..Default::default()
        };
        let (respawn_tx, mut respawn_rx) = mpsc::channel(8);
        let outlier = Arc::new(OutlierState::new(1));
        assert!(outlier.claim_recycle(0), "test setup: slot mid-recycle");
        let outlier_probe = outlier.clone();
        let client = Arc::new(WorkerZmqClient::new(unreachable_endpoint("recycling")));
        queue.register_model(
            "m",
            "1",
            &config,
            vec![],
            vec![client],
            outlier,
            Some(respawn_tx),
        );

        let result = tokio::time::timeout(Duration::from_millis(500), respawn_rx.recv()).await;
        assert!(
            result.is_err(),
            "a recycling slot must never escalate to kill"
        );
        assert_eq!(
            outlier_probe.consecutive_errors(0),
            0,
            "probes skip the recycling dead window — no phantom errors"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_health_checker_no_kill_when_threshold_zero() {
        // kill_threshold=0 (default) — failures eject but never respawn.
        let queue = InferenceQueue::new();
        let config = ModelConfig {
            max_queue_size: 10,
            health_check_interval: 0.05,
            health_check_timeout: 0.05,
            health_check_kill_threshold: 0,
            ..Default::default()
        };
        let (respawn_tx, mut respawn_rx) = mpsc::channel(8);
        let outlier = Arc::new(OutlierState::new(1));
        let client = Arc::new(WorkerZmqClient::new(unreachable_endpoint("nokill")));
        queue.register_model(
            "m",
            "1",
            &config,
            vec![],
            vec![client],
            outlier,
            Some(respawn_tx),
        );

        let result = tokio::time::timeout(Duration::from_millis(500), respawn_rx.recv()).await;
        assert!(
            result.is_err(),
            "kill_threshold=0 must never signal respawn"
        );
    }

    #[tokio::test]
    async fn test_rn7_kill_escalation_must_cap_at_three_consecutive_kills() {
        // RN-7: a slow-starting worker (startup longer than threshold x probe
        // interval) is repeatedly killed and respawned with no cap on
        // consecutive kill signals. The planned fix caps escalation at 3
        // consecutive kills, then gives up with a warning. This test pins the
        // cap: 10 failure rounds must produce at most 3 respawn signals.
        let outlier = OutlierState::new(1);
        let (respawn_tx, mut respawn_rx) = mpsc::channel(8);
        const KILL_THRESHOLD: usize = 3;
        let mut received = 0;
        for _ in 0..10 {
            for _ in 0..KILL_THRESHOLD {
                outlier.record_error(0);
            }
            escalate_to_kill(
                &outlier,
                0,
                KILL_THRESHOLD,
                &Some(respawn_tx.clone()),
                "m",
                "1",
            )
            .await;
            // Drain per round: channel capacity (8) is smaller than the 10
            // rounds, so an undrained send would block forever.
            while let Ok(sig) = respawn_rx.try_recv() {
                assert_eq!(sig.model_name, "m");
                assert_eq!(sig.version, "1");
                assert_eq!(sig.worker_id, 0);
                assert_eq!(sig.reason, "health_check");
                received += 1;
            }
        }
        assert!(
            received <= 3,
            "respawn signals must be capped at 3 consecutive kills, got {received}"
        );
    }

    #[tokio::test]
    async fn test_record_error_returns_true_only_on_new_ejection() {
        // Callers use the return value to record the per-(model, version)
        // ejection metric exactly once per ejection (§4.6).
        let outlier = OutlierState::new(1);
        assert!(!outlier.record_error(0), "below threshold");
        assert!(!outlier.record_error(0), "below threshold");
        assert!(outlier.record_error(0), "third consecutive error ejects");
        assert!(
            !outlier.record_error(0),
            "already ejected — not a new ejection"
        );
    }

    #[tokio::test]
    async fn test_outlier_success_resets_error_count() {
        let outlier = OutlierState::new(2);
        outlier.record_error(0);
        outlier.record_error(0);
        // Reset by success
        outlier.record_success(0);
        // Need 3 more errors to eject
        outlier.record_error(0);
        outlier.record_error(0);
        assert!(!outlier.is_ejected(0), "should not eject after reset");
        outlier.record_error(0);
        assert!(
            outlier.is_ejected(0),
            "should eject after 3 consecutive errors post-reset"
        );
    }

    #[tokio::test]
    async fn test_outlier_active_count() {
        let outlier = OutlierState::new(3);
        assert_eq!(outlier.active_count(), 3);

        // Eject one worker
        for _ in 0..3 {
            outlier.record_error(0);
        }
        assert_eq!(outlier.active_count(), 2);
    }

    #[tokio::test]
    async fn test_outlier_max_ejection_percent() {
        // 4 workers, max 50% ejection = max 2 ejected
        let outlier = OutlierState::new(4);

        // Eject workers 0 and 1
        for i in 0..2 {
            for _ in 0..3 {
                outlier.record_error(i);
            }
        }
        assert!(outlier.is_ejected(0));
        assert!(outlier.is_ejected(1));

        // Worker 2 should NOT be ejected (at max)
        for _ in 0..3 {
            outlier.record_error(2);
        }
        assert!(
            !outlier.is_ejected(2),
            "should respect max_ejection_percent"
        );
    }

    #[test]
    fn test_outlier_survives_mutex_poison() {
        let outlier = OutlierState::new(1);
        // Poison the mutex by panicking while holding the lock
        let result = std::panic::catch_unwind(|| {
            let _guard = outlier.workers[0].ejected.lock().unwrap();
            panic!("intentional panic to poison mutex");
        });
        assert!(result.is_err(), "should have panicked");

        // After poisoning, is_ejected should NOT panic
        assert!(
            !outlier.is_ejected(0),
            "is_ejected should survive mutex poison"
        );
        // active_count should also not panic
        assert_eq!(outlier.active_count(), 1);
        // record_error -> maybe_eject should also not panic
        outlier.record_error(0);
        outlier.record_error(0);
        outlier.record_error(0);
        assert!(outlier.is_ejected(0), "should eject after threshold");
    }

    // ===== pick_worker with outlier tests =====

    #[tokio::test]
    async fn test_pick_worker_skips_ejected() {
        let outlier = OutlierState::new(3);
        let inflight: Vec<Arc<AtomicUsize>> =
            (0..3).map(|_| Arc::new(AtomicUsize::new(0))).collect();

        // Eject worker 0
        for _ in 0..3 {
            outlier.record_error(0);
        }

        // Should skip ejected worker 0, pick 1 or 2 (both load 0)
        let picked = pick_worker_least_loaded(&inflight, &outlier, &[]);
        assert!(
            picked == 1 || picked == 2,
            "should skip ejected worker, got {}",
            picked
        );
    }

    #[tokio::test]
    async fn test_pick_worker_least_loaded_skips_ejected() {
        let outlier = OutlierState::new(3);
        let inflight: Vec<Arc<AtomicUsize>> = vec![
            Arc::new(AtomicUsize::new(0)), // worker 0 — ejected
            Arc::new(AtomicUsize::new(5)), // worker 1 — high load
            Arc::new(AtomicUsize::new(1)), // worker 2 — low load
        ];

        // Eject worker 0
        for _ in 0..3 {
            outlier.record_error(0);
        }

        // Should pick worker 2 (lowest load among active)
        let picked = pick_worker_least_loaded(&inflight, &outlier, &[]);
        assert_eq!(picked, 2, "should pick lowest-load active worker");
    }

    #[tokio::test]
    async fn test_pick_worker_all_ejected_falls_back() {
        let outlier = OutlierState::new(2);
        let inflight: Vec<Arc<AtomicUsize>> =
            (0..2).map(|_| Arc::new(AtomicUsize::new(0))).collect();

        // Eject both workers
        for i in 0..2 {
            for _ in 0..3 {
                outlier.record_error(i);
            }
        }

        // Both ejected, but max_ejection_percent=50 means only 1 can be ejected
        // Actually with 2 workers, max_ejected = max(2*50/100, 1) = 1
        // So only worker 0 should be ejected, worker 1 should still be active
        let picked = pick_worker_least_loaded(&inflight, &outlier, &[]);
        assert_eq!(picked, 1, "second worker should still be active");
    }

    #[tokio::test]
    async fn test_pick_worker_single_worker_ignores_outlier() {
        let outlier = OutlierState::new(1);
        let inflight: Vec<Arc<AtomicUsize>> = vec![Arc::new(AtomicUsize::new(0))];

        // Even if ejected, single worker fast path returns 0
        for _ in 0..3 {
            outlier.record_error(0);
        }
        let picked = pick_worker_least_loaded(&inflight, &outlier, &[]);
        assert_eq!(picked, 0, "single worker should always return 0");
    }

    // ===== Request Timeout tests =====

    #[test]
    fn test_request_timeout_zero_is_disabled() {
        // Duration::ZERO means no timeout — verify the condition
        let timeout = Duration::ZERO;
        assert!(timeout.is_zero());
        assert!(!timeout.gt(&Duration::ZERO));
    }

    #[test]
    fn test_request_timeout_positive_is_enabled() {
        let timeout = Duration::from_secs(30);
        assert!(!timeout.is_zero());
        assert!(timeout.gt(&Duration::ZERO));
    }

    #[tokio::test]
    async fn test_request_timeout_triggers_on_slow_response() {
        // Simulate a slow ZMQ client by using tokio::time::pause
        tokio::time::pause();

        let timeout = Duration::from_millis(100);

        // Simulate: timeout expires before response arrives
        let result = tokio::time::timeout(timeout, async {
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok::<_, ()>(())
        })
        .await;

        assert!(
            result.is_err(),
            "should timeout when response takes too long"
        );
    }

    // ===== Per-slot rolling-recycle budget tests =====

    /// Build a dispatch with per-slot budgets for budget/trigger unit tests.
    /// `tag` keeps the (bound) client endpoints unique across parallel tests.
    fn budget_dispatch(
        tag: &str,
        num_workers: usize,
        thresholds: &[usize],
        respawn_tx: Option<mpsc::Sender<RespawnSignal>>,
    ) -> (Arc<BatchDispatch>, Arc<OutlierState>, Vec<Arc<AtomicUsize>>) {
        assert_eq!(num_workers, thresholds.len());
        // Generous stream drain: only the batch path may time out here.
        budget_dispatch_stream_drain(tag, thresholds, respawn_tx, Duration::from_secs(5))
    }

    #[tokio::test]
    async fn should_trigger_recycle_at_slot_threshold() {
        let (tx, mut rx) = mpsc::channel::<RespawnSignal>(8);
        let (dispatch, outlier, inflight) = budget_dispatch("trig", 2, &[3, 3], Some(tx));

        check_worker_budget(&dispatch, &inflight, 0, 2); // 2 < 3: below
        assert!(
            !outlier.is_recycling(0),
            "below threshold: no recycle claim"
        );

        check_worker_budget(&dispatch, &inflight, 0, 1); // 3 >= 3: crossing
        assert!(
            outlier.is_recycling(0),
            "crossing claims the slot for recycle"
        );
        assert!(
            !outlier.is_ejected(0),
            "recycle never opens the circuit — the status coordinator keeps the version Ready"
        );
        assert!(!outlier.is_recycling(1), "sibling slot stays in rotation");

        let sig = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("recycle signal in time")
            .expect("channel open");
        assert_eq!(sig.worker_id, 0);
        assert_eq!(sig.reason, "rolling_recycle");
        assert!(sig.graceful, "rolling recycle must use graceful teardown");
    }

    #[tokio::test]
    async fn should_not_trigger_before_threshold() {
        let (tx, mut rx) = mpsc::channel::<RespawnSignal>(8);
        let (dispatch, outlier, inflight) = budget_dispatch("below", 2, &[5, 5], Some(tx));

        check_worker_budget(&dispatch, &inflight, 0, 3);
        assert!(!outlier.is_recycling(0));
        assert!(rx.try_recv().is_err(), "no signal below threshold");
    }

    #[tokio::test]
    async fn should_not_trigger_when_max_requests_zero() {
        let (tx, mut rx) = mpsc::channel::<RespawnSignal>(8);
        let (dispatch, outlier, inflight) = budget_dispatch("zero", 1, &[0], Some(tx));

        check_worker_budget(&dispatch, &inflight, 0, 100);
        assert!(!outlier.is_recycling(0), "threshold 0 = disabled");
        assert!(rx.try_recv().is_err(), "no signal when disabled");
        assert_eq!(
            dispatch.budgets[0].count.load(Ordering::Relaxed),
            0,
            "counter stays untouched when disabled"
        );
    }

    #[tokio::test]
    async fn should_reset_slot_budget_on_trigger() {
        let (tx, _rx) = mpsc::channel::<RespawnSignal>(8);
        let (dispatch, _outlier, inflight) = budget_dispatch("reset", 1, &[5], Some(tx));

        check_worker_budget(&dispatch, &inflight, 0, 7);
        assert_eq!(
            dispatch.budgets[0].count.load(Ordering::Relaxed),
            0,
            "the budget re-arms from zero on trigger"
        );
    }

    #[tokio::test]
    async fn should_emit_single_recycle_for_repeated_crossings_while_recycling() {
        let (tx, mut rx) = mpsc::channel::<RespawnSignal>(8);
        let (dispatch, _outlier, inflight) = budget_dispatch("dedup", 1, &[2], Some(tx));

        check_worker_budget(&dispatch, &inflight, 0, 2); // crossing → claim + signal
        check_worker_budget(&dispatch, &inflight, 0, 2); // crossing again while recycling
        check_worker_budget(&dispatch, &inflight, 0, 2);

        let _ = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("first signal in time");
        assert!(
            rx.try_recv().is_err(),
            "an in-flight recycle must not re-signal (claim_recycle is idempotent)"
        );
    }

    #[tokio::test]
    async fn should_keep_fleet_routable_when_herd_crosses_during_slow_recycle() {
        // Production scenario: 12 workers, max_requests crossed by every slot
        // while the first recycle's replacement is still in its 10-30s setup
        // (its PAIR peer connects only after setup, so a send to that slot
        // EAGAINs). The recycle ticket must keep N-1 slots routable instead
        // of letting the herd claim every slot — the all-recycling state
        // routed requests to a peer-less slot and surfaced model_not_ready.
        let (tx, mut rx) = mpsc::channel::<RespawnSignal>(8);
        let (dispatch, outlier, inflight) = budget_dispatch("herd", 12, &[2; 12], Some(tx));

        for w in 0..12 {
            check_worker_budget(&dispatch, &inflight, w, 2); // every slot crosses
        }
        let recycling: Vec<usize> = (0..12).filter(|&w| outlier.is_recycling(w)).collect();
        assert_eq!(
            recycling.len(),
            1,
            "at most one slot recycles at a time, got {recycling:?}"
        );
        let picked = pick_worker_least_loaded(&inflight, &outlier, &[]);
        assert!(
            !outlier.is_recycling(picked),
            "least-loaded must always land on an active slot while a slow recycle runs"
        );

        // The first replacement comes up; the next crossed slot takes the
        // ticket on its retry — recycling relays slot by slot.
        outlier.reset(recycling[0]);
        let next = (recycling[0] + 1) % 12;
        check_worker_budget(&dispatch, &inflight, next, 1); // already crossed: retry only
        assert!(
            outlier.is_recycling(next),
            "freed ticket passes to a crossed sibling"
        );

        // Exactly two recycle signals: the initial claim and the relay.
        for expected in [recycling[0], next] {
            let sig = tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .expect("recycle signal in time")
                .expect("channel open");
            assert_eq!(sig.worker_id as usize, expected);
        }
        assert!(
            rx.try_recv().is_err(),
            "refused claims must not enqueue respawn signals"
        );
    }

    #[tokio::test]
    async fn should_not_claim_when_respawn_channel_absent() {
        let (dispatch, outlier, inflight) = budget_dispatch("nochan", 1, &[2], None);

        check_worker_budget(&dispatch, &inflight, 0, 5);
        assert!(
            !outlier.is_recycling(0),
            "never claim a slot no one can respawn"
        );
    }

    #[tokio::test]
    async fn should_keep_crossed_budget_when_claim_is_refused() {
        let (tx, _rx) = mpsc::channel::<RespawnSignal>(8);
        let (dispatch, outlier, inflight) = budget_dispatch("keep", 1, &[2], Some(tx));
        eject(&outlier, 0); // slot ejected for another (health) reason

        check_worker_budget(&dispatch, &inflight, 0, 3);
        assert!(
            !outlier.is_recycling(0),
            "an ejected slot already has a recovery path — no recycle claim"
        );
        assert_eq!(
            dispatch.budgets[0].count.load(Ordering::Relaxed),
            3,
            "a refused claim must not discard the crossed budget"
        );
    }

    #[tokio::test]
    async fn should_log_once_when_waiting_for_recycle_ticket() {
        let (tx, _rx) = mpsc::channel::<RespawnSignal>(8);
        let (dispatch, outlier, inflight) = budget_dispatch("waitlog", 2, &[2, 2], Some(tx));

        check_worker_budget(&dispatch, &inflight, 0, 2); // slot 0 takes the only ticket
        assert!(outlier.is_recycling(0));

        // Slot 1 crosses: the ticket-exhausted refusal logs once...
        let c = crate::test_tracing::event_counts(|| {
            check_worker_budget(&dispatch, &inflight, 1, 2);
        });
        assert_eq!(c.info, 1, "the first ticket-exhausted refusal must log");
        // ...and the per-completion retries stay silent.
        let c = crate::test_tracing::event_counts(|| {
            check_worker_budget(&dispatch, &inflight, 1, 2);
        });
        assert_eq!(c.info, 0, "retries must not flood the log");

        // The ticket relays to slot 1; when slot 0 later crosses and waits
        // on it, the one-shot guard is re-armed and logs again.
        outlier.reset(0);
        check_worker_budget(&dispatch, &inflight, 1, 1); // retry: claim lands
        assert!(outlier.is_recycling(1));
        let c = crate::test_tracing::event_counts(|| {
            check_worker_budget(&dispatch, &inflight, 0, 2);
        });
        assert_eq!(c.info, 1, "a new waiting episode must log again");
    }

    #[tokio::test]
    async fn should_not_log_ticket_wait_when_refused_for_other_reasons() {
        let (tx, _rx) = mpsc::channel::<RespawnSignal>(8);
        let (dispatch, outlier, inflight) = budget_dispatch("nowait", 2, &[2, 2], Some(tx));
        // Slot 1 is ejected for a health reason while the ticket is FREE:
        // its refused claim is not ticket-waiting and must stay silent.
        eject(&outlier, 1);
        let c = crate::test_tracing::event_counts(|| {
            check_worker_budget(&dispatch, &inflight, 1, 2);
        });
        assert_eq!(c.info, 0, "an ejected slot is not waiting on the ticket");
    }

    // ===== Recycling claim (recycle/eject separation) tests =====

    #[test]
    fn should_refuse_second_concurrent_recycle_claim() {
        let outlier = OutlierState::new(3);
        assert!(outlier.claim_recycle(0), "first claim wins the ticket");
        assert!(
            !outlier.claim_recycle(1),
            "a second slot must not recycle while one is mid-recycle — \
             an unbounded herd leaves routing with no active worker"
        );
        assert!(
            !outlier.is_recycling(1),
            "refused claim leaves no flag behind"
        );

        // The freed ticket lets the crossed sibling claim on its retry.
        outlier.reset(0);
        assert!(
            outlier.claim_recycle(1),
            "after the first replacement is up, the next slot may recycle"
        );
    }

    #[test]
    fn should_bound_concurrent_recycles_by_configured_percent() {
        // 12 slots, 25% → cap (12 × 25 / 100).max(1) = 3, mirroring the
        // ejection_max_percent formula.
        let cfg = EjectionConfig {
            recycle_max_percent: 25,
            ..Default::default()
        };
        let outlier = OutlierState::with_config(12, &cfg);
        assert!(outlier.claim_recycle(0));
        assert!(outlier.claim_recycle(1));
        assert!(outlier.claim_recycle(2));
        assert!(
            !outlier.claim_recycle(3),
            "the percent cap refuses the 4th concurrent claim"
        );
        assert!(
            !outlier.is_recycling(3),
            "refused claim leaves no flag behind"
        );
        outlier.reset(0);
        assert!(
            outlier.claim_recycle(3),
            "a freed ticket relays to the next crossed slot"
        );
    }

    #[test]
    fn should_floor_percent_cap_to_one() {
        // 3 slots, 10% → (3 × 10 / 100) = 0 → .max(1) = 1: a tiny fleet still
        // recycles, one slot at a time.
        let outlier = OutlierState::new(3);
        assert!(outlier.claim_recycle(0));
        assert!(!outlier.claim_recycle(1));
    }

    // ===== Per-slot in-flight stream accounting (G1/G3 地基) =====
    // Streaming bypasses the queue, so the batch inflight counters never see
    // it; the recycle drain needs its own per-slot stream count.

    #[test]
    fn should_track_stream_inflight_per_slot() {
        let outlier = OutlierState::new(2);
        assert_eq!(outlier.stream_inflight(0), 0);
        outlier.stream_inflight_inc(0);
        outlier.stream_inflight_inc(0);
        outlier.stream_inflight_inc(1);
        assert_eq!(outlier.stream_inflight(0), 2);
        assert_eq!(outlier.stream_inflight(1), 1);
        outlier.stream_inflight_dec(0);
        assert_eq!(outlier.stream_inflight(0), 1);
    }

    #[test]
    fn should_return_zero_stream_inflight_for_unknown_slot() {
        let outlier = OutlierState::new(1);
        assert_eq!(outlier.stream_inflight(7), 0);
        // Inc/dec on an unknown slot must not panic (guard against a stale
        // worker_idx after a fleet shrink).
        outlier.stream_inflight_inc(7);
        outlier.stream_inflight_dec(7);
    }

    #[test]
    fn should_saturate_stream_inflight_dec_at_zero() {
        let outlier = OutlierState::new(1);
        // An unpaired dec (bug) must not wrap the counter to usize::MAX —
        // that would block the recycle drain forever.
        outlier.stream_inflight_dec(0);
        assert_eq!(outlier.stream_inflight(0), 0);
    }

    // ===== G1/G3: stream-aware recycle drain + stream budget counting =====

    /// budget_dispatch with an explicit stream drain bound (the drain tests
    /// need it short; the default helper keeps it long enough that only the
    /// batch path can time out).
    fn budget_dispatch_stream_drain(
        tag: &str,
        thresholds: &[usize],
        respawn_tx: Option<mpsc::Sender<RespawnSignal>>,
        stream_drain: Duration,
    ) -> (Arc<BatchDispatch>, Arc<OutlierState>, Vec<Arc<AtomicUsize>>) {
        budget_dispatch_grace(tag, thresholds, respawn_tx, stream_drain, Duration::ZERO)
    }

    /// Full builder: stream drain bound + eviction grace window.
    fn budget_dispatch_grace(
        tag: &str,
        thresholds: &[usize],
        respawn_tx: Option<mpsc::Sender<RespawnSignal>>,
        stream_drain: Duration,
        grace: Duration,
    ) -> (Arc<BatchDispatch>, Arc<OutlierState>, Vec<Arc<AtomicUsize>>) {
        let outlier = Arc::new(OutlierState::new(thresholds.len()));
        let clients = (0..thresholds.len())
            .map(|i| {
                Arc::new(WorkerZmqClient::new(drain_test_endpoint(&format!(
                    "budget-{tag}-{i}"
                ))))
            })
            .collect();
        let dispatch = Arc::new(BatchDispatch {
            zmq_clients: clients,
            outlier: outlier.clone(),
            model_name: "m".to_string(),
            version: "1".to_string(),
            respawn_tx,
            budgets: thresholds
                .iter()
                .map(|&t| WorkerBudget {
                    count: AtomicUsize::new(0),
                    threshold: t,
                    waiting_logged: AtomicBool::new(false),
                })
                .collect(),
            recycle_drain_timeout: Duration::from_millis(100),
            recycle_stream_drain_timeout: stream_drain,
            recycle_stream_grace: grace,
            sequence_registry: Arc::new(SequenceRegistry::new(Duration::from_secs(3600), 100)),
            balance: BalanceConfig::default(),
        });
        let inflight = (0..thresholds.len())
            .map(|_| Arc::new(AtomicUsize::new(0)))
            .collect();
        (dispatch, outlier, inflight)
    }

    /// PAIR worker that discards every frame and never replies — holds a
    /// stream open indefinitely so the drain must wait (or evict).
    fn spawn_silent_worker(endpoint: String) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("worker socket");
            s.connect(&endpoint).expect("worker connect");
            let _ = s.set_rcvtimeo(8000);
            while s.recv_bytes(0).is_ok() {} // discard; exit when the peer is gone
        })
    }

    /// T2: an in-flight stream on the slot holds the recycle drain — the
    /// respawn signal must not fire until the stream ends.
    #[tokio::test]
    async fn should_wait_for_inflight_streams_before_recycle_respawn() {
        let (tx, mut rx) = mpsc::channel::<RespawnSignal>(8);
        let (dispatch, outlier, inflight) =
            budget_dispatch_stream_drain("streamwait", &[1, 1], Some(tx), Duration::from_secs(5));
        outlier.stream_inflight_inc(0);
        check_worker_budget(&dispatch, &inflight, 0, 1); // crosses → claim + spawn
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            rx.try_recv().is_err(),
            "respawn must wait for the in-flight stream on the slot"
        );
        outlier.stream_inflight_dec(0);
        let sig = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("respawn once the stream ends")
            .expect("channel open");
        assert_eq!(sig.worker_id, 0);
        assert_eq!(sig.reason, "rolling_recycle");
    }

    /// T3: the stream drain bound elapsed with a stream still in flight →
    /// the slot's streams are evicted (client-visible terminal Error frame
    /// naming the recycle) and the respawn proceeds.
    #[tokio::test]
    async fn should_evict_inflight_streams_when_stream_drain_times_out() {
        let (tx, mut rx) = mpsc::channel::<RespawnSignal>(8);
        let (dispatch, outlier, inflight) =
            budget_dispatch_stream_drain("streamto", &[1], Some(tx), Duration::from_millis(150));
        // A silent worker holds the stream open; the route registers on send.
        spawn_silent_worker(drain_test_endpoint("budget-streamto-0"));
        tokio::time::sleep(Duration::from_millis(200)).await;
        let sid = "s-evict".to_string();
        let open =
            crate::streaming::build_stream_open(sid.clone(), bytes::Bytes::new(), None, false);
        let mut chunk_rx = dispatch.zmq_clients[0]
            .send_stream(open, sid.clone())
            .await
            .expect("stream opens against the silent worker");
        outlier.stream_inflight_inc(0);

        check_worker_budget(&dispatch, &inflight, 0, 1);

        let frame = tokio::time::timeout(Duration::from_secs(3), chunk_rx.recv())
            .await
            .expect("eviction frame in time")
            .expect("route channel open");
        match frame.payload {
            Some(pb::stream_response::Payload::Error(e)) => assert!(
                e.message.contains("recycl"),
                "the eviction reason must reach the client: {}",
                e.message
            ),
            other => panic!("expected eviction Error frame, got {other:?}"),
        }
        let sig = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("respawn after eviction")
            .expect("channel open");
        assert_eq!(sig.worker_id, 0);
    }

    /// Q2: before evicting, the slot's streams get a grace cancel
    /// (reason=recycle + grace_ms); a stream whose model wraps up within the
    /// window ends with its own chunk + Done — no eviction error, and the
    /// respawn proceeds once the count drains.
    #[tokio::test]
    async fn should_let_stream_close_cleanly_within_recycle_grace() {
        use prost::Message;
        let (tx, mut rx) = mpsc::channel::<RespawnSignal>(8);
        let (dispatch, outlier, inflight) = budget_dispatch_grace(
            "streamgrace",
            &[1],
            Some(tx),
            Duration::from_millis(150),
            Duration::from_secs(2),
        );
        // Mock worker: on the grace cancel, push a final chunk + Done (the
        // model wrapping up within the window).
        let endpoint = drain_test_endpoint("budget-streamgrace-0");
        let sid_w = "s-grace".to_string();
        std::thread::spawn(move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("worker socket");
            s.connect(&endpoint).expect("worker connect");
            let _ = s.set_rcvtimeo(8000);
            while let Ok(bytes) = s.recv_bytes(0) {
                let req = match pb::Request::decode(bytes.as_slice()) {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                let Some(pb::request::Payload::Stream(st)) = req.payload else {
                    continue;
                };
                if let Some(pb::stream_request::Action::Cancel(c)) = st.action {
                    assert_eq!(c.reason.as_deref(), Some("recycle"));
                    assert!(
                        c.grace_ms.unwrap_or(0) > 0,
                        "the grace window rides the cancel"
                    );
                    let mk = |payload: pb::stream_response::Payload, uid: &str| pb::Response {
                        uid: uid.to_string(),
                        payload: Some(pb::response::Payload::Stream(pb::StreamResponse {
                            stream_id: sid_w.clone(),
                            payload: Some(payload),
                        })),
                        metrics: None,
                    };
                    let chunk = mk(
                        pb::stream_response::Payload::Chunk(pb::StreamChunkResponse {
                            data: bytes::Bytes::from_static(b"final"),
                            is_final: false,
                        }),
                        "c1",
                    );
                    let done = mk(
                        pb::stream_response::Payload::Done(pb::StreamDone { metrics: None }),
                        "d1",
                    );
                    let _ = s.send(chunk.encode_to_vec(), 0);
                    let _ = s.send(done.encode_to_vec(), 0);
                }
            }
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        let sid = "s-grace".to_string();
        let open =
            crate::streaming::build_stream_open(sid.clone(), bytes::Bytes::new(), None, false);
        let mut chunk_rx = dispatch.zmq_clients[0]
            .send_stream(open, sid.clone())
            .await
            .expect("stream opens");
        outlier.stream_inflight_inc(0);

        check_worker_budget(&dispatch, &inflight, 0, 1);

        // The client sees the wrap-up chunk + Done; the (simulated) forwarder
        // guard releases the count on the terminal, unblocking the respawn.
        let mut got_done = false;
        while let Ok(Some(f)) = tokio::time::timeout(Duration::from_secs(3), chunk_rx.recv()).await
        {
            match f.payload {
                Some(pb::stream_response::Payload::Done(_)) => {
                    got_done = true;
                    outlier.stream_inflight_dec(0);
                    break;
                }
                Some(pb::stream_response::Payload::Error(e)) => {
                    panic!("grace must not evict a wrapping-up stream: {}", e.message)
                }
                _ => {}
            }
        }
        assert!(
            got_done,
            "the model's own Done reaches the client within grace"
        );
        let sig = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("respawn once the count drains")
            .expect("channel open");
        assert_eq!(sig.worker_id, 0);
    }

    /// Q2: a stream that ignores the grace cancel (model keeps pushing past
    /// the window) is evicted after the grace elapses — same client-visible
    /// error frame as the no-grace path.
    #[tokio::test]
    async fn should_evict_stream_that_ignores_recycle_grace() {
        let (tx, mut rx) = mpsc::channel::<RespawnSignal>(8);
        let (dispatch, outlier, inflight) = budget_dispatch_grace(
            "streamignore",
            &[1],
            Some(tx),
            Duration::from_millis(150),
            Duration::from_millis(200),
        );
        spawn_silent_worker(drain_test_endpoint("budget-streamignore-0"));
        tokio::time::sleep(Duration::from_millis(200)).await;
        let sid = "s-ignore".to_string();
        let open =
            crate::streaming::build_stream_open(sid.clone(), bytes::Bytes::new(), None, false);
        let mut chunk_rx = dispatch.zmq_clients[0]
            .send_stream(open, sid.clone())
            .await
            .expect("stream opens");
        outlier.stream_inflight_inc(0);

        check_worker_budget(&dispatch, &inflight, 0, 1);

        let frame = tokio::time::timeout(Duration::from_secs(4), chunk_rx.recv())
            .await
            .expect("eviction frame in time")
            .expect("route channel open");
        match frame.payload {
            Some(pb::stream_response::Payload::Error(e)) => assert!(
                e.message.contains("recycl"),
                "post-grace eviction keeps the recycle reason: {}",
                e.message
            ),
            other => panic!("expected eviction Error frame, got {other:?}"),
        }
        let sig = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("respawn after the grace window")
            .expect("channel open");
        assert_eq!(sig.worker_id, 0);
    }

    /// T4 (unit half): streams count toward max_requests when the flag is
    /// on; the second stream on the slot crosses a threshold of 2.
    #[tokio::test]
    async fn should_count_streams_toward_max_requests_when_enabled() {
        let (queue, outlier, _rx) = streaming_budget_queue("scount", 2, true).await;
        queue.record_stream_served("m", "1", 0);
        assert!(!outlier.is_recycling(0), "first stream below threshold 2");
        queue.record_stream_served("m", "1", 0);
        assert!(
            outlier.is_recycling(0),
            "second stream crosses max_requests=2"
        );
    }

    /// T4 (escape hatch): with the flag off, streams never touch the budget
    /// (legacy behavior preserved).
    #[tokio::test]
    async fn should_not_count_streams_when_flag_disabled() {
        let (queue, outlier, _rx) = streaming_budget_queue("snocount", 2, false).await;
        for _ in 0..5 {
            queue.record_stream_served("m", "1", 0);
        }
        assert!(
            !outlier.is_recycling(0),
            "flag off: streams never cross the budget"
        );
    }

    // ===== G4: max_concurrent_streams (per-version stream concurrency cap) =====

    /// T6 (unit half): the cap admits up to `limit` concurrent streams and
    /// rejects the next one; a released permit re-admits.
    #[tokio::test]
    async fn should_cap_concurrent_streams_per_version() {
        let (queue, _outlier, _rx) = streaming_capped_queue("scap", 2).await;
        let p1 = queue
            .try_acquire_stream_permit("m", "1")
            .expect("first stream admitted")
            .expect("permit present for a registered version");
        let _p2 = queue
            .try_acquire_stream_permit("m", "1")
            .expect("second stream admitted");
        assert!(
            queue.try_acquire_stream_permit("m", "1").is_err(),
            "third concurrent stream must be rejected (429)"
        );
        drop(p1);
        assert!(
            queue.try_acquire_stream_permit("m", "1").is_ok(),
            "a released permit re-admits a stream"
        );
    }

    /// T6 (default): limit 0 = unlimited (backward compatible).
    #[tokio::test]
    async fn should_not_cap_streams_when_limit_is_zero() {
        let (queue, _outlier, _rx) = streaming_capped_queue("snocap", 0).await;
        for _ in 0..100 {
            let _p = queue.try_acquire_stream_permit("m", "1").expect("admitted");
        }
    }

    /// Unknown versions are not capped (the open fails downstream anyway).
    #[tokio::test]
    async fn should_admit_stream_permit_for_unknown_version() {
        let queue = InferenceQueue::new();
        assert!(queue.try_acquire_stream_permit("nope", "1").is_ok());
    }

    /// Register a 1-worker version with a stream concurrency cap.
    async fn streaming_capped_queue(
        name: &str,
        max_concurrent_streams: usize,
    ) -> (
        InferenceQueue,
        Arc<OutlierState>,
        mpsc::Receiver<RespawnSignal>,
    ) {
        let queue = InferenceQueue::new();
        let config = ModelConfig {
            max_queue_size: 10,
            max_batch_size: 1,
            batch_timeout: 0.0,
            health_check_interval: 0.0,
            max_concurrent_streams,
            ..Default::default()
        };
        let outlier = Arc::new(OutlierState::new(1));
        let endpoint = drain_test_endpoint(name);
        spawn_tagged_worker(endpoint.clone(), b"w".to_vec());
        let clients = vec![Arc::new(WorkerZmqClient::new(endpoint))];
        let (tx, rx) = mpsc::channel::<RespawnSignal>(8);
        queue.register_model(
            "m",
            "1",
            &config,
            vec![],
            clients,
            outlier.clone(),
            Some(tx),
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        (queue, outlier, rx)
    }

    /// Register a 1-worker version whose budget counts streams per the flag.
    async fn streaming_budget_queue(
        name: &str,
        max_requests: usize,
        count_streams: bool,
    ) -> (
        InferenceQueue,
        Arc<OutlierState>,
        mpsc::Receiver<RespawnSignal>,
    ) {
        let queue = InferenceQueue::new();
        let config = ModelConfig {
            max_queue_size: 10,
            max_batch_size: 1,
            batch_timeout: 0.0,
            health_check_interval: 0.0,
            max_requests,
            count_streams_toward_max_requests: count_streams,
            ..Default::default()
        };
        let outlier = Arc::new(OutlierState::new(1));
        let endpoint = drain_test_endpoint(name);
        spawn_tagged_worker(endpoint.clone(), b"w".to_vec());
        let clients = vec![Arc::new(WorkerZmqClient::new(endpoint))];
        let (tx, rx) = mpsc::channel::<RespawnSignal>(8);
        queue.register_model(
            "m",
            "1",
            &config,
            vec![],
            clients,
            outlier.clone(),
            Some(tx),
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        (queue, outlier, rx)
    }

    #[test]
    fn should_free_recycle_ticket_on_release() {
        let outlier = OutlierState::new(2);
        assert!(outlier.claim_recycle(0));
        outlier.release_recycle(0);
        assert!(
            outlier.claim_recycle(1),
            "a failed recycle returns the ticket so the herd can proceed"
        );
    }

    #[test]
    fn should_claim_recycle_only_once() {
        let outlier = OutlierState::new(2);
        assert!(outlier.claim_recycle(0), "first claim wins");
        assert!(outlier.is_recycling(0));
        assert!(
            !outlier.claim_recycle(0),
            "an in-flight recycle rejects a second claim"
        );
        assert!(!outlier.is_recycling(1), "sibling unaffected");
    }

    #[test]
    fn should_reject_recycle_claim_when_ejected_or_dead() {
        let outlier = OutlierState::new(3);
        eject(&outlier, 0);
        assert!(
            !outlier.claim_recycle(0),
            "an ejected slot already has a recovery path"
        );
        outlier.mark_dead(1);
        assert!(
            !outlier.claim_recycle(1),
            "a dead slot needs kill-respawn, not graceful recycle"
        );
        assert!(!outlier.is_recycling(0));
        assert!(!outlier.is_recycling(1));
    }

    #[test]
    fn should_keep_recycling_slot_out_of_circuit_breaker() {
        let outlier = OutlierState::new(1);
        assert!(outlier.claim_recycle(0));
        assert!(
            !outlier.is_ejected(0),
            "recycle never opens the circuit: no backoff timer, no half-open probe"
        );
        assert!(
            !outlier.is_ejected(0),
            "repeat check: still no half-open transition"
        );
    }

    #[test]
    fn should_clear_recycling_on_reset() {
        let outlier = OutlierState::new(1);
        assert!(outlier.claim_recycle(0));
        outlier.reset(0);
        assert!(!outlier.is_recycling(0), "replacement up clears the claim");
        assert!(
            outlier.claim_recycle(0),
            "slot is recyclable again after reset"
        );
    }

    #[test]
    fn should_release_recycle_as_ejection_on_recycle_failure() {
        let outlier = OutlierState::new(1);
        assert!(outlier.claim_recycle(0));
        outlier.release_recycle(0);
        assert!(!outlier.is_recycling(0), "failed recycle drops the claim");
        assert!(
            outlier.is_ejected(0),
            "impairment stays visible via the circuit (coordinator → Degraded)"
        );
    }

    #[test]
    fn should_avoid_recycling_slot_in_least_loaded_pick() {
        let outlier = OutlierState::new(3);
        assert!(outlier.claim_recycle(1));
        let inflight = mk_inflight(&[5, 0, 2]);
        assert_eq!(
            pick_worker_least_loaded(&inflight, &outlier, &[]),
            2,
            "recycling slot is not an active candidate even at the lowest load"
        );
    }

    #[test]
    fn should_prefer_recycling_slot_over_just_failed_one_as_last_resort() {
        let outlier = OutlierState::new(2);
        assert!(outlier.claim_recycle(0));
        let inflight = mk_inflight(&[0, 3]);
        assert_eq!(
            pick_worker_least_loaded(&inflight, &outlier, &[1]),
            0,
            "parity with the ejected fallback tier: queued behind the replacement beats retrying a just-failed worker"
        );
    }

    #[test]
    fn should_skip_recycling_slot_in_rendezvous_pick() {
        let outlier = OutlierState::new(2);
        assert!(outlier.claim_recycle(0));
        for seq in ["a", "b", "c", "d"] {
            assert_eq!(rendezvous_pick(seq, 2, &outlier, &[]), Some(1));
        }
        let all_recycling = OutlierState::new(1);
        assert!(all_recycling.claim_recycle(0));
        assert_eq!(
            rendezvous_pick("a", 1, &all_recycling, &[]),
            None,
            "no live worker when every slot is recycling"
        );
    }

    #[tokio::test]
    async fn should_compute_independent_jittered_thresholds_per_slot() {
        let budgets = build_worker_budgets(8, 100, 10);
        assert_eq!(budgets.len(), 8);
        for b in &budgets {
            assert!(
                (90..=110).contains(&b.threshold),
                "threshold {} must be within max_requests ± jitter",
                b.threshold
            );
        }
        let disabled = build_worker_budgets(2, 0, 10);
        assert!(
            disabled.iter().all(|b| b.threshold == 0),
            "max_requests 0 disables every slot"
        );
        let floor = build_worker_budgets(4, 1, 10);
        assert!(
            floor.iter().all(|b| b.threshold >= 1),
            "the jittered threshold never drops below 1"
        );
    }

    #[tokio::test]
    async fn should_return_serving_worker_idx_on_success() {
        let endpoint0 = drain_test_endpoint("idx-w0");
        let endpoint1 = drain_test_endpoint("idx-w1");
        spawn_tagged_worker(endpoint0.clone(), b"w0".to_vec());
        spawn_tagged_worker(endpoint1.clone(), b"w1".to_vec());
        let (mut dispatch, _outlier, inflight) = budget_dispatch("idx", 2, &[100, 100], None);
        Arc::get_mut(&mut dispatch).unwrap().zmq_clients = vec![
            Arc::new(WorkerZmqClient::new(endpoint0)),
            Arc::new(WorkerZmqClient::new(endpoint1)),
        ];
        let (item, rx) = hint_item_rx("p", meta_with_headers(&[("x-lite-worker-id", "1")]));
        let mut batch = vec![item];
        let idx = do_send_batch(
            &mut batch,
            &dispatch,
            &inflight,
            Duration::from_secs(5),
            &[],
            0,
        )
        .await
        .map_err(|_| "send must succeed")
        .unwrap();
        assert_eq!(idx, 1, "Ok carries the worker that actually served");
        let _ = tokio::time::timeout(Duration::from_secs(5), rx)
            .await
            .expect("response in time");
    }

    #[tokio::test]
    async fn should_count_batch_against_serving_worker_only() {
        let endpoint0 = drain_test_endpoint("count-w0");
        let endpoint1 = drain_test_endpoint("count-w1");
        spawn_tagged_worker(endpoint0.clone(), b"w0".to_vec());
        spawn_tagged_worker(endpoint1.clone(), b"w1".to_vec());
        let (mut dispatch, _outlier, inflight) = budget_dispatch("count", 2, &[100, 100], None);
        Arc::get_mut(&mut dispatch).unwrap().zmq_clients = vec![
            Arc::new(WorkerZmqClient::new(endpoint0)),
            Arc::new(WorkerZmqClient::new(endpoint1)),
        ];

        let (item, rx) = hint_item_rx("p", meta_with_headers(&[("x-lite-worker-id", "1")]));
        send_batch_with_retry(vec![item], &dispatch, &inflight, Duration::from_secs(5), 2).await;
        let _ = tokio::time::timeout(Duration::from_secs(5), rx)
            .await
            .expect("response in time");

        assert_eq!(dispatch.budgets[1].count.load(Ordering::Relaxed), 1);
        assert_eq!(dispatch.budgets[0].count.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn should_skip_budget_for_all_warmup_batches() {
        let endpoint0 = drain_test_endpoint("warm-w0");
        spawn_tagged_worker(endpoint0.clone(), b"w0".to_vec());
        let (mut dispatch, _outlier, inflight) = budget_dispatch("warm", 1, &[100], None);
        Arc::get_mut(&mut dispatch).unwrap().zmq_clients =
            vec![Arc::new(WorkerZmqClient::new(endpoint0))];

        let (mut item, rx) = hint_item_rx("w", meta_with_headers(&[]));
        item.is_warmup = true;
        send_batch_with_retry(vec![item], &dispatch, &inflight, Duration::from_secs(5), 1).await;
        let _ = tokio::time::timeout(Duration::from_secs(5), rx)
            .await
            .expect("response in time");

        assert_eq!(
            dispatch.budgets[0].count.load(Ordering::Relaxed),
            0,
            "warmup traffic never consumes the recycle budget"
        );
    }

    /// A worker's Single Error carrying a 4xx status_code is a deterministic
    /// client failure (BadRequestError etc.): the response is forwarded
    /// verbatim and must NOT be scored against the worker — recording it as a
    /// worker error would let a buggy client eject healthy workers by
    /// replaying malformed requests.
    #[tokio::test]
    async fn should_not_score_request_level_4xx_against_worker() {
        let endpoint0 = drain_test_endpoint("rq4-w0");
        spawn_status_code_worker(endpoint0.clone(), 400);
        let (mut dispatch, outlier, inflight) = budget_dispatch("rq4", 1, &[100], None);
        Arc::get_mut(&mut dispatch).unwrap().zmq_clients =
            vec![Arc::new(WorkerZmqClient::new(endpoint0))];

        let threshold = EjectionConfig::default().error_threshold;
        for _ in 0..threshold {
            let (item, rx) = hint_item_rx("p", meta_with_headers(&[]));
            send_batch_with_retry(vec![item], &dispatch, &inflight, Duration::from_secs(5), 1)
                .await;
            let resp = tokio::time::timeout(Duration::from_secs(5), rx)
                .await
                .expect("response in time")
                .expect("response channel open");
            match resp.payload {
                Some(pb::response::Payload::Single(s)) => {
                    assert_eq!(s.status_code, 400, "caller receives the 4xx verbatim");
                }
                other => panic!("expected Single response, got {other:?}"),
            }
        }
        assert_eq!(
            outlier.consecutive_errors(0),
            0,
            "deterministic client 4xx must not count as a worker error"
        );
        assert!(
            !outlier.is_ejected(0),
            "enough client 4xx to cross the threshold must never eject a healthy worker"
        );
    }

    #[tokio::test]
    async fn should_attribute_retry_success_to_final_worker_only() {
        // w0 has no peer: the pinned first attempt times out; the retry lands
        // on w1 and only w1's budget may advance.
        let endpoint0 = drain_test_endpoint("retry-w0");
        let endpoint1 = drain_test_endpoint("retry-w1");
        spawn_tagged_worker(endpoint1.clone(), b"w1".to_vec());
        let (mut dispatch, _outlier, inflight) = budget_dispatch("retry", 2, &[100, 100], None);
        Arc::get_mut(&mut dispatch).unwrap().zmq_clients = vec![
            Arc::new(WorkerZmqClient::new(endpoint0)),
            Arc::new(WorkerZmqClient::new(endpoint1)),
        ];

        let (item, rx) = hint_item_rx("p", meta_with_headers(&[("x-lite-worker-id", "0")]));
        send_batch_with_retry(
            vec![item],
            &dispatch,
            &inflight,
            Duration::from_millis(300),
            2,
        )
        .await;
        let resp = tokio::time::timeout(Duration::from_secs(5), rx)
            .await
            .expect("retry must answer")
            .expect("channel open");
        match resp.payload {
            Some(pb::response::Payload::Single(s)) => {
                assert_eq!(&s.data[..], b"w1", "the retry lands on the live worker")
            }
            other => panic!("expected Single, got {other:?}"),
        }
        assert_eq!(dispatch.budgets[1].count.load(Ordering::Relaxed), 1);
        assert_eq!(
            dispatch.budgets[0].count.load(Ordering::Relaxed),
            0,
            "failed attempts never consume the budget"
        );
    }

    // ===== Shared OutlierState tests =====

    #[tokio::test]
    async fn test_outlier_state_shared_between_register_and_accessor() {
        let queue = InferenceQueue::new();
        let config = ModelConfig {
            max_batch_size: 1,
            batch_timeout: 0.0,
            max_queue_size: 10,
            health_check_interval: 0.0, // disable health checker for this test
            ..Default::default()
        };
        let outlier = Arc::new(OutlierState::new(2));

        queue.register_model(
            "test_model",
            "1",
            &config,
            vec![],
            vec![],
            outlier.clone(),
            None,
        );

        let retrieved = queue.get_outlier_state("test_model", "1").unwrap();
        // Must be the same Arc
        assert!(Arc::ptr_eq(&outlier, &retrieved));

        // Mutations via one handle are visible via the other
        // Record enough errors to trigger ejection (threshold is 3)
        outlier.record_error(0);
        outlier.record_error(0);
        outlier.record_error(0);
        assert!(
            retrieved.is_ejected(0),
            "worker should be ejected via shared state"
        );
        assert_eq!(outlier.active_count(), 1);
    }

    #[test]
    fn test_get_outlier_state_nonexistent() {
        let queue = InferenceQueue::new();
        assert!(queue.get_outlier_state("no_such_model", "1").is_none());
    }

    // ===== Health checker tests =====

    #[tokio::test]
    async fn test_health_check_interval_zero_skips_checker() {
        // When health_check_interval is 0, register_model should not spawn a health checker.
        // We verify by checking that the queue still works (no panic, no extra tasks).
        let queue = InferenceQueue::new();
        let config = ModelConfig {
            max_batch_size: 1,
            batch_timeout: 0.0,
            max_queue_size: 10,
            health_check_interval: 0.0,
            ..Default::default()
        };
        let outlier = Arc::new(OutlierState::new(1));
        queue.register_model("m", "1", &config, vec![], vec![], outlier, None);
        assert!(queue.has_queue("m", "1"));
    }

    // ===== max_requests_jitter tests =====

    #[test]
    fn test_jitter_zero_means_exact() {
        // When jitter is 0, should return exact max_requests
        assert_eq!(compute_jittered_max_requests(100, 0), 100);
        assert_eq!(compute_jittered_max_requests(1, 0), 1);
    }

    #[test]
    fn test_jitter_disabled_when_max_requests_zero() {
        // When max_requests is 0 (disabled), jitter has no effect
        assert_eq!(compute_jittered_max_requests(0, 10), 0);
        assert_eq!(compute_jittered_max_requests(0, 0), 0);
    }

    #[test]
    fn test_jittered_max_requests_within_range() {
        // With max_requests=100, jitter=10, result should be in [90, 110]
        for _ in 0..200 {
            let result = compute_jittered_max_requests(100, 10);
            assert!(
                (90..=110).contains(&result),
                "jittered value {} out of expected range [90, 110]",
                result
            );
        }
    }

    #[test]
    fn test_jittered_max_requests_never_zero() {
        // Even with large jitter and small max_requests, result should be >= 1
        for _ in 0..100 {
            let result = compute_jittered_max_requests(1, 5);
            assert!(result >= 1, "jittered value must be >= 1, got {}", result);
        }
    }

    // ===== B1: Retry mechanism dead code =====

    /// Spawn a PAIR-socket worker that answers every request with an Error
    /// status. Used by the retry-dead-code test to simulate a failing worker.
    fn spawn_error_worker(endpoint: String) -> std::thread::JoinHandle<()> {
        use prost::Message;
        std::thread::spawn(move || {
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("error worker socket");
            s.connect(&endpoint).expect("error worker connect");
            let _ = s.set_rcvtimeo(5000);
            while let Ok(bytes) = s.recv_bytes(0) {
                let req = match pb::Request::decode(bytes.as_slice()) {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                let resp = pb::Response {
                    uid: req.uid,
                    payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                        data: Bytes::new(),
                        status: Some(pb::Status {
                            code: "Error".to_string(),
                            message: "worker always fails".to_string(),
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                };
                if s.send(resp.encode_to_vec(), 0).is_err() {
                    return;
                }
            }
        })
    }

    /// B1 (P0): The retry mechanism in send_batch_with_retry is dead code.
    ///
    /// do_send_batch drains all batch items (sends error responses to every
    /// caller) in every one of its Err(()) return paths.  When
    /// send_batch_with_retry receives Err(()), `batch.is_empty()` is always
    /// true, so the retry loop exits immediately — the for loop body for
    /// attempt > 0 is unreachable.
    ///
    /// This test sets up two workers: worker 0 always returns Error, worker 1
    /// returns Ok.  With the retry mechanism working, the failing request to
    /// worker 0 would be retried on worker 1 and the caller would receive Ok.
    /// Because the retry is dead, the caller receives Error from worker 0
    /// and worker 1 is never contacted.
    #[tokio::test]
    async fn test_b1_retry_mechanism_dead_code() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let ep0 = drain_test_endpoint("b1-err-0");
        let ep1 = drain_test_endpoint("b1-ok-1");

        // Worker 0: always returns Error
        let _w0 = spawn_error_worker(ep0.clone());

        // Worker 1: returns Ok, tracks whether it was ever contacted
        let w1_contacted = Arc::new(AtomicBool::new(false));
        let w1_contacted_clone = w1_contacted.clone();
        let ep1_clone = ep1.clone();
        let _w1 = std::thread::spawn(move || {
            use prost::Message;
            let ctx = zmq::Context::new();
            let s = ctx.socket(zmq::PAIR).expect("ok worker socket");
            s.connect(&ep1_clone).expect("ok worker connect");
            let _ = s.set_rcvtimeo(5000);
            while let Ok(bytes) = s.recv_bytes(0) {
                w1_contacted_clone.store(true, Ordering::SeqCst);
                let req = match pb::Request::decode(bytes.as_slice()) {
                    Ok(r) => r,
                    Err(_) => continue,
                };
                let resp = pb::Response {
                    uid: req.uid,
                    payload: Some(pb::response::Payload::Single(pb::SingleResponse {
                        data: Bytes::from_static(b"{\"ok\":true}"),
                        status: Some(pb::Status {
                            code: "Ok".to_string(),
                            message: String::new(),
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                };
                if s.send(resp.encode_to_vec(), 0).is_err() {
                    return;
                }
            }
        });

        let queue = InferenceQueue::new();
        let config = ModelConfig {
            max_queue_size: 10,
            max_batch_size: 1,
            batch_timeout: 0.0,
            adaptive_batching: false,
            min_batch_timeout: 0.0,
            adaptive_queue_threshold: 0,
            health_check_interval: 0.0,
            request_timeout: 5.0,
            ..Default::default()
        };
        let outlier = Arc::new(OutlierState::new(2));
        let client0 = Arc::new(WorkerZmqClient::new(ep0));
        let client1 = Arc::new(WorkerZmqClient::new(ep1));
        queue.register_model(
            "m",
            "1",
            &config,
            vec![],
            vec![client0, client1],
            outlier,
            None,
        );
        // Let both PAIR connections establish.
        tokio::time::sleep(Duration::from_millis(300)).await;

        let (resp_tx, resp_rx) = oneshot::channel();
        queue
            .try_submit(
                "m",
                "1",
                QueueItem {
                    uid: "b1-test".to_string(),
                    data: Bytes::from_static(b"{}"),
                    meta: None,
                    response_tx: resp_tx,
                    inflight_guard: None,
                    enqueued_at: Instant::now(),
                    is_warmup: false,
                    queue_depth_guard: None,
                    request_span: None,
                    cancellation: None,
                },
            )
            .unwrap();

        let resp = tokio::time::timeout(Duration::from_secs(10), resp_rx)
            .await
            .expect("response must arrive promptly")
            .expect("response channel must not be dropped");

        // BUG: The response is Error from worker 0, proving the retry never
        // handed the request to the healthy worker 1.
        let code = match resp.payload {
            Some(pb::response::Payload::Single(ref s)) => {
                s.status.as_ref().map(|st| st.code.as_str()).unwrap_or("")
            }
            _ => "",
        };
        assert_eq!(
            code, "Ok",
            "B1 REGRESSION: expected Ok (retry would forward to healthy worker 1), \
             got {code}. Retry mechanism is still dead code — do_send_batch \
             drains the batch before send_batch_with_retry can retry."
        );
        // Confirm worker 1 was never contacted — retry never fired.
        assert!(
            w1_contacted.load(Ordering::SeqCst),
            "B1 REGRESSION: healthy worker 1 was never contacted — \
             send_batch_with_retry never retried after worker 0 failed"
        );
    }

    /// B2 (P1): request_timeout must not be silently capped by the ZMQ-level
    /// backstop timeout.
    ///
    /// Regression: `zmq_client.send()` used to apply a hardcoded inner timeout
    /// of 60 s (`ZMQ_RESPONSE_TIMEOUT`) while the outer request_timeout wrapped
    /// it, so the effective timeout was min(request_timeout, 60s). A user
    /// configuring request_timeout=120 got a 60s timeout with a misleading
    /// "ZMQ response timeout" error message.
    ///
    /// Fixed by (a) raising the backstop constant well above any realistic
    /// configured timeout and (b) passing the caller's request_timeout down to
    /// the ZMQ wait via `send_with_timeout`, making it the single real bound.
    /// This test guards the invariant that the backstop never caps a
    /// configured request_timeout.
    #[test]
    fn test_b2_request_timeout_capped_at_zmq_response_timeout() {
        // The ZMQ-level backstop timeout, referenced from its definition so
        // this test tracks the real constant.
        let zmq_timeout = crate::transport::zmq::ZMQ_RESPONSE_TIMEOUT;

        // Simulate: a user configures request_timeout = 120 s.
        let configured: f64 = 120.0;
        let request_timeout = Duration::from_secs_f64(configured);

        // The effective timeout must be the user-configured value: the ZMQ
        // backstop may only fire when no request_timeout is configured.
        let expected = request_timeout; // what the user expects
        let actual_effective = std::cmp::min(request_timeout, zmq_timeout);
        assert_eq!(
            actual_effective, expected,
            "B2 REGRESSION: effective timeout ({:?}) != configured request_timeout ({:?}). \
             The ZMQ_RESPONSE_TIMEOUT backstop ({:?}) silently caps request_timeout — \
             it must stay above the maximum realistic request_timeout.",
            actual_effective, expected, zmq_timeout
        );
    }

    #[test]
    fn test_jittered_max_requests_varies() {
        // Multiple calls should produce different values (probabilistic)
        let mut seen = std::collections::HashSet::new();
        for _ in 0..100 {
            seen.insert(compute_jittered_max_requests(100, 20));
        }
        assert!(
            seen.len() > 1,
            "jitter should produce varied values, got {:?}",
            seen
        );
    }

    // ===== P2-1 扩展: 扩缩一等指标 =====

    /// Register a single-worker model backed by a slow echo worker (delay per
    /// request), returning the queue. Caller submits and awaits the response.
    fn scaling_metric_queue(model: &str, endpoint_name: &str, delay: Duration) -> InferenceQueue {
        let endpoint = drain_test_endpoint(endpoint_name);
        let _worker = spawn_echo_worker(endpoint.clone(), delay);
        let queue = InferenceQueue::new();
        let config = ModelConfig {
            max_queue_size: 10,
            max_batch_size: 1,
            batch_timeout: 0.0,
            adaptive_batching: false,
            min_batch_timeout: 0.0,
            adaptive_queue_threshold: 0,
            health_check_interval: 0.0,
            ..Default::default()
        };
        let outlier = Arc::new(OutlierState::new(1));
        let client = Arc::new(WorkerZmqClient::new(endpoint));
        queue.register_model(model, "1", &config, vec![], vec![client], outlier, None);
        queue
    }

    fn submit_one(
        queue: &InferenceQueue,
        model: &str,
        uid: &str,
    ) -> oneshot::Receiver<pb::Response> {
        let (resp_tx, resp_rx) = oneshot::channel();
        queue
            .try_submit(
                model,
                "1",
                QueueItem {
                    uid: uid.to_string(),
                    data: Bytes::new(),
                    meta: None,
                    response_tx: resp_tx,
                    inflight_guard: None,
                    enqueued_at: Instant::now(),
                    is_warmup: false,
                    queue_depth_guard: None,
                    request_span: None,
                    cancellation: None,
                },
            )
            .unwrap();
        resp_rx
    }

    /// Audit (2026-08-22, resource-leak/observability sweep): aborting the
    /// collector (register_model's stale-abort on reload, DrainHandle::abort
    /// on unload-grace timeout) drops items that were already dequeued —
    /// `inc_queue_depth` ran at recv — but never dispatched, so no
    /// `dec_queue_depth` pairs them. On the reload path no
    /// `remove_version_metrics` purge follows, so the gauge leaks +N
    /// permanently (and the waiters see a bare channel-closed instead of an
    /// error response).
    #[tokio::test]
    async fn collector_abort_must_release_queue_depth_of_buffered_items() {
        let model = "cab_gauge";
        let endpoint = drain_test_endpoint(model);
        let queue = InferenceQueue::new();
        let config = ModelConfig {
            max_queue_size: 10,
            max_batch_size: 4,   // batching: items park in the collector's Vec
            batch_timeout: 60.0, // never fires during the test
            adaptive_batching: false,
            min_batch_timeout: 0.0,
            adaptive_queue_threshold: 0,
            health_check_interval: 0.0,
            ..Default::default()
        };
        let outlier = Arc::new(OutlierState::new(1));
        let client = Arc::new(WorkerZmqClient::new(endpoint));
        queue.register_model(model, "1", &config, vec![], vec![client], outlier, None);

        let gauge = prometheus::QUEUE_DEPTH.with_label_values(&[model, "1"]);
        // The receivers must stay alive, or drop_if_waiter_gone reaps the
        // items (and pairs the gauge) before the abort.
        let _r1 = submit_one(&queue, model, "cab-1");
        let _r2 = submit_one(&queue, model, "cab-2");
        // Wait until the collector has dequeued both (inc happens at recv).
        let deadline = Instant::now() + Duration::from_secs(3);
        while gauge.get() < 2.0 {
            assert!(
                Instant::now() < deadline,
                "collector never dequeued the items"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // Reload path: a same-key register_model aborts the stale collector
        // with both items still buffered.
        let outlier2 = Arc::new(OutlierState::new(1));
        let client2 = Arc::new(WorkerZmqClient::new(drain_test_endpoint("cab_gauge2")));
        queue.register_model(model, "1", &config, vec![], vec![client2], outlier2, None);

        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            gauge.get(),
            0.0,
            "buffered items dropped by the collector abort leaked queue_depth"
        );
    }

    #[tokio::test]
    async fn should_track_in_flight_requests_gauge() {
        let queue = scaling_metric_queue("ifm", "ifm", Duration::from_millis(300));
        tokio::time::sleep(Duration::from_millis(200)).await;

        let gauge = prometheus::IN_FLIGHT_REQUESTS.with_label_values(&["ifm", "1"]);
        let base = gauge.get();

        let resp_rx = submit_one(&queue, "ifm", "ifm-1");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            gauge.get() >= base + 1.0,
            "accepted request must count in-flight, got {}",
            gauge.get()
        );

        let _resp = tokio::time::timeout(Duration::from_secs(5), resp_rx)
            .await
            .expect("response must arrive")
            .expect("channel open");
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(gauge.get(), base, "completed request must leave the gauge");
    }

    #[tokio::test]
    async fn should_observe_queue_wait_seconds_on_dispatch() {
        let queue = scaling_metric_queue("qwm", "qwm", Duration::from_millis(50));
        tokio::time::sleep(Duration::from_millis(200)).await;

        let before = prometheus::QUEUE_WAIT_SECONDS
            .with_label_values(&["qwm", "1"])
            .get_sample_count();
        let resp_rx = submit_one(&queue, "qwm", "qwm-1");
        let _resp = tokio::time::timeout(Duration::from_secs(5), resp_rx)
            .await
            .expect("response must arrive")
            .expect("channel open");

        let after = prometheus::QUEUE_WAIT_SECONDS
            .with_label_values(&["qwm", "1"])
            .get_sample_count();
        assert_eq!(
            after,
            before + 1,
            "each dispatched item must observe one queue-wait sample"
        );
    }

    #[tokio::test]
    async fn should_report_worker_saturation_while_batch_in_flight() {
        let queue = scaling_metric_queue("swm", "swm", Duration::from_millis(300));
        tokio::time::sleep(Duration::from_millis(200)).await;

        let gauge = prometheus::WORKER_SATURATION.with_label_values(&["swm", "1"]);
        let resp_rx = submit_one(&queue, "swm", "swm-1");
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            gauge.get() >= 1.0,
            "hottest worker must report saturation >= 1 while in flight, got {}",
            gauge.get()
        );

        let _resp = tokio::time::timeout(Duration::from_secs(5), resp_rx)
            .await
            .expect("response must arrive")
            .expect("channel open");
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            gauge.get(),
            0.0,
            "saturation must return to 0 after completion"
        );
    }

    // ===== P-FLOW B1 (§4.0.9): priority queue + queue-timeout REJECT =====

    fn b1_item(uid: &str, priority_header: Option<i32>) -> QueueItem {
        let (response_tx, _response_rx) = oneshot::channel();
        let mut headers = std::collections::HashMap::<String, String>::new();
        if let Some(p) = priority_header {
            headers.insert("x-lite-priority".to_string(), p.to_string());
        }
        QueueItem {
            uid: uid.to_string(),
            data: Bytes::new(),
            meta: Some(Arc::new(pb::RequestMeta {
                headers,
                ..Default::default()
            })),
            response_tx,
            inflight_guard: None,
            enqueued_at: Instant::now(),
            is_warmup: false,
            queue_depth_guard: None,
            request_span: None,
            cancellation: None,
        }
    }

    #[tokio::test]
    async fn b1_priority_channel_dispatches_highest_priority_first() {
        let (tx, rx) = priority_channel(8);
        // Push in mixed order; high must come out first.
        tx.try_send(b1_item("low", Some(0)), 0).unwrap();
        tx.try_send(b1_item("high", Some(9)), 9).unwrap();
        tx.try_send(b1_item("mid", Some(5)), 5).unwrap();
        assert_eq!(rx.recv().await.unwrap().uid, "high");
        assert_eq!(rx.recv().await.unwrap().uid, "mid");
        assert_eq!(rx.recv().await.unwrap().uid, "low");
    }

    #[tokio::test]
    async fn b1_priority_channel_fifo_tiebreak_within_same_priority() {
        let (tx, rx) = priority_channel(8);
        tx.try_send(b1_item("a", Some(1)), 1).unwrap();
        tx.try_send(b1_item("b", Some(1)), 1).unwrap();
        tx.try_send(b1_item("c", Some(1)), 1).unwrap();
        assert_eq!(rx.recv().await.unwrap().uid, "a");
        assert_eq!(rx.recv().await.unwrap().uid, "b");
        assert_eq!(rx.recv().await.unwrap().uid, "c");
    }

    #[tokio::test]
    async fn b1_priority_channel_cap_returns_full() {
        let (tx, rx) = priority_channel(1);
        tx.try_send(b1_item("x", None), 0).unwrap();
        assert_eq!(rx.len(), 1);
        assert!(matches!(
            tx.try_send(b1_item("y", None), 0),
            Err(QueueError::Full)
        ));
    }

    #[tokio::test]
    async fn b1_priority_channel_close_returns_none_after_drain() {
        let (tx, rx) = priority_channel(8);
        tx.try_send(b1_item("x", None), 0).unwrap();
        drop(tx); // last sender gone → close
        assert!(rx.recv().await.is_some(), "drain remaining item");
        assert!(
            rx.recv().await.is_none(),
            "closed channel must return None once drained"
        );
    }

    #[test]
    fn b1_item_priority_reads_header_default_zero() {
        // Client-controlled positive values clamp to 0 (self-deprioritize
        // only); negative values pass through; absent header defaults to 0.
        assert_eq!(item_priority(&b1_item("x", Some(7))), 0);
        assert_eq!(item_priority(&b1_item("x", Some(-3))), -3);
        assert_eq!(item_priority(&b1_item("x", None)), 0);
    }

    fn enqueued_ago(uid: &str, ago: Duration) -> QueueItem {
        let (response_tx, response_rx) = oneshot::channel();
        std::mem::forget(response_rx); // caller may or may not observe the reply
        QueueItem {
            uid: uid.to_string(),
            data: Bytes::new(),
            meta: None,
            response_tx,
            inflight_guard: None,
            enqueued_at: Instant::now().checked_sub(ago).unwrap_or_else(Instant::now),
            is_warmup: false,
            queue_depth_guard: None,
            request_span: None,
            cancellation: None,
        }
    }

    #[tokio::test]
    async fn b1_check_queue_timeout_rejects_expired_when_reject() {
        let (response_tx, response_rx) = oneshot::channel();
        let item = QueueItem {
            uid: "late".into(),
            data: Bytes::new(),
            meta: None,
            response_tx,
            inflight_guard: None,
            enqueued_at: Instant::now().checked_sub(Duration::from_secs(2)).unwrap(),
            is_warmup: false,
            queue_depth_guard: None,
            request_span: None,
            cancellation: None,
        };
        let opt = check_queue_timeout(
            item,
            Duration::from_millis(100),
            crate::config::QueueTimeoutAction::Reject,
        );
        assert!(opt.is_none(), "expired item must be rejected");
        let resp = response_rx.await.unwrap();
        match resp.payload {
            Some(pb::response::Payload::Single(s)) => {
                assert_eq!(s.status.unwrap().message, "503", "reject maps to 503");
            }
            _ => panic!("expected single response payload"),
        }
    }

    #[tokio::test]
    async fn b1_check_queue_timeout_passes_within_deadline() {
        let opt = check_queue_timeout(
            enqueued_ago("ok", Duration::ZERO),
            Duration::from_secs(10),
            crate::config::QueueTimeoutAction::Reject,
        );
        assert!(opt.is_some(), "fresh item must not be rejected");
    }

    #[tokio::test]
    async fn b1_check_queue_timeout_delay_does_not_reject() {
        let opt = check_queue_timeout(
            enqueued_ago("late", Duration::from_secs(5)),
            Duration::from_millis(100),
            crate::config::QueueTimeoutAction::Delay,
        );
        assert!(
            opt.is_some(),
            "Delay action must not reject even when expired"
        );
    }

    #[tokio::test]
    async fn b1_check_queue_timeout_disabled_when_zero() {
        let opt = check_queue_timeout(
            enqueued_ago("late", Duration::from_secs(5)),
            Duration::ZERO,
            crate::config::QueueTimeoutAction::Reject,
        );
        assert!(opt.is_some(), "queue_timeout=0 must not reject");
    }

    // ===== /audit P8-1 举证测试（2026-08-09）=====

    /// 数据维度：proto3 零值 `sequence_id = Some("")` 必须视同 ABSENT。
    /// HTTP 侧在提取时丢弃空 `x-sequence-id`（inference.rs `.filter(!empty)`），
    /// gRPC 侧 `req.sequence_id.clone()` 直传——空串在此处被当成真实 key：
    /// 所有显式置空字段的 gRPC 客户端被静默归入同一条粘性映射（热点），
    /// 违反 proto 注释 "Absent = no affinity (behavior unchanged)" 与双侧 parity。
    /// 同站点的 affinity_key 分支恰恰有空串过滤（`.filter(|s| !s.is_empty())`）。
    #[test]
    fn test_audit_data_empty_sequence_id_treated_as_absent_in_batch_affinity() {
        let reg = SequenceRegistry::new(Duration::from_secs(60), 16);
        let meta = pb::RequestMeta {
            sequence_id: Some(String::new()),
            ..Default::default()
        };
        let batch = vec![hint_item("a", Arc::new(meta))];
        assert!(
            batch_affinity(&batch, &reg, "m", "1").is_none(),
            "empty sequence_id must mean 'no affinity' (HTTP parity: empty x-sequence-id is dropped)"
        );
    }

    /// 偏离复核锁（蓝图裁定 rendezvous 取代 least-loaded 回退）：HRW 最小扰动——
    /// worker 下线时只有落在它身上的 sequence 迁移，其余必须原地不动。
    /// 纯函数性质（SipHash 定键），无统计波动。
    #[test]
    fn test_audit_pure_rendezvous_minimal_perturbation_on_worker_loss() {
        let outlier = OutlierState::new(4);
        let seqs: Vec<String> = (0..500).map(|i| format!("seq-{i}")).collect();
        let before: Vec<usize> = seqs
            .iter()
            .map(|s| rendezvous_pick(s, 4, &outlier, &[]).unwrap())
            .collect();
        let victim = 2usize;
        eject(&outlier, victim);
        for (s, &w0) in seqs.iter().zip(&before) {
            let w1 = rendezvous_pick(s, 4, &outlier, &[]).unwrap();
            if w0 == victim {
                assert_ne!(w1, victim, "sequence on the dead worker must move");
            } else {
                assert_eq!(
                    w1, w0,
                    "sequence on a live worker must NOT move (minimal perturbation)"
                );
            }
        }
    }

    /// 偏离复核锁：rendezvous 分布均匀性。4000 个 sequence 在 4 worker 上
    /// 期望 ~1000/worker；DefaultHasher 定键使计数为固定值，±30% 宽带不会抖动。
    #[test]
    fn test_audit_pure_rendezvous_distribution_uniform() {
        let outlier = OutlierState::new(4);
        let mut counts = [0usize; 4];
        let total = 4000;
        for i in 0..total {
            let w = rendezvous_pick(&format!("seq-{i}"), 4, &outlier, &[]).unwrap();
            counts[w] += 1;
        }
        for (w, &c) in counts.iter().enumerate() {
            assert!(
                (700..=1300).contains(&c),
                "worker {w} got {c}/{total} picks — rendezvous distribution skewed"
            );
        }
    }

    /// M4 evidence (resource-leak sweep 2026-08-16): the batch collector
    /// increments `liteserver_queue_depth` AT DEQUEUE (batch_collector,
    /// inference_queue.rs:1713/1735) before `check_queue_timeout`; a
    /// queue-timeout REJECT drops the item (`reject_queue_timeout`) while the
    /// ONLY `dec_queue_depth` lives inside `send_batch_with_retry` (:1566) —
    /// the rejected item never reaches it, so the gauge drifts +1 per rejected
    /// request and reads as "cumulative rejections" instead of queue depth,
    /// polluting the timeline sampler (aggregator.rs:182) and the queue-depth
    /// AlertEngine.
    ///
    /// Fixed code pairs the dec on the reject path; current code leaks it —
    /// this test FAILS (RED) until addressed.
    #[tokio::test]
    async fn m4_queue_depth_inc_unpaired_on_timeout_reject() {
        use crate::config::QueueTimeoutAction;
        use crate::metrics::prometheus::QUEUE_DEPTH;

        let (tx, rx) = priority_channel(8);
        let (resp_tx, resp_rx) = oneshot::channel();
        let dispatch = Arc::new(BatchDispatch {
            zmq_clients: vec![],
            outlier: Arc::new(OutlierState::new(1)),
            model_name: "m4_m".to_string(),
            version: "1".to_string(),
            respawn_tx: None,
            budgets: build_worker_budgets(0, 1000, 0),
            recycle_drain_timeout: Duration::from_secs(1),
            recycle_stream_drain_timeout: Duration::from_secs(1),
            recycle_stream_grace: Duration::ZERO,
            sequence_registry: Arc::new(SequenceRegistry::new(Duration::from_secs(3600), 100)),
            balance: BalanceConfig::default(),
        });
        let tunables = BatchTunables {
            max_batch_size: 1,
            base_timeout: Duration::ZERO,
            adaptive: false,
            min_timeout: Duration::ZERO,
            queue_threshold: 0,
            request_timeout: Duration::from_secs(2),
            max_retries: 0,
            queue_timeout: Duration::from_millis(100),
            queue_timeout_action: QueueTimeoutAction::Reject,
        };
        let item = QueueItem {
            uid: "m4".to_string(),
            data: Bytes::from_static(b"{}"),
            meta: None,
            response_tx: resp_tx,
            inflight_guard: None,
            // Already past the 100ms queue_timeout by the time the collector
            // dequeues it — the reject path fires.
            enqueued_at: Instant::now() - Duration::from_secs(1),
            is_warmup: false,
            queue_depth_guard: None,
            request_span: None,
            cancellation: None,
        };
        tx.try_send(item, 0).unwrap();
        let collector = tokio::spawn(batch_collector(
            rx,
            tunables,
            dispatch,
            vec![Arc::new(AtomicUsize::new(0))],
        ));

        // The reject path replies 503 to the client...
        let _resp = resp_rx.await.expect("queue-timeout reject must reply");
        // ...but the collector's dequeue inc (inference_queue.rs:1713) was
        // never paired with a dec — the gauge is permanently +1.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let depth = QUEUE_DEPTH.with_label_values(&["m4_m", "1"]).get();
        assert_eq!(
            depth, 0.0,
            "M4: liteserver_queue_depth must return to 0 after a timeout reject \
             (dequeue inc paired with a dec); it reads {depth}"
        );

        // Teardown: close the queue and let the collector exit.
        drop(tx);
        let _ = tokio::time::timeout(Duration::from_secs(1), collector).await;
    }

    // ===== Crash-death routing gates (worker monitor mark_dead) =====

    #[test]
    fn outlier_dead_mark_all_and_reset() {
        let o = OutlierState::new(2);
        assert!(!o.is_dead(0) && !o.is_dead(1) && !o.all_dead());
        o.mark_dead(0);
        assert!(o.is_dead(0));
        assert!(!o.all_dead(), "one live worker remains");
        o.mark_dead(1);
        assert!(o.all_dead());
        // A respawned replacement revives only its own slot.
        o.reset(0);
        assert!(!o.is_dead(0), "reset (respawn) revives the slot");
        assert!(!o.all_dead());
        assert!(o.is_dead(1));
        // Unknown index: never dead, never panics.
        assert!(!o.is_dead(99));
        o.mark_dead(99);
    }

    #[test]
    fn pick_worker_least_loaded_skips_dead() {
        // The dead worker is the LEAST loaded — it must still lose.
        let inflight: Vec<Arc<AtomicUsize>> =
            vec![Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(9))];
        let outlier = OutlierState::new(2);
        outlier.mark_dead(0);
        assert_eq!(
            pick_worker_least_loaded(&inflight, &outlier, &[]),
            1,
            "a dead worker must never be picked while a live one exists"
        );
    }

    #[tokio::test]
    async fn try_submit_rejects_direct_pin_to_dead_worker() {
        let (queue, outlier) = two_worker_queue("pin-dead").await;
        outlier.mark_dead(1);
        let item = hint_item("p", meta_with_headers(&[("x-lite-worker-id", "1")]));
        let err = queue.try_submit("m", "1", item).unwrap_err();
        assert!(
            matches!(err, QueueError::InvalidWorker(_)),
            "pin to a dead worker -> InvalidWorker, got {err:?}"
        );
        // Pinning the live worker still passes.
        let ok = hint_item("ok", meta_with_headers(&[("x-lite-worker-id", "0")]));
        assert!(queue.try_submit("m", "1", ok).is_ok());
    }

    #[tokio::test]
    async fn try_submit_fails_fast_when_all_workers_dead() {
        let (queue, outlier) = two_worker_queue("all-dead").await;
        outlier.mark_dead(0);
        outlier.mark_dead(1);
        let item = hint_item("p", meta_with_headers(&[]));
        let err = queue.try_submit("m", "1", item).unwrap_err();
        assert!(
            matches!(err, QueueError::NoLiveWorkers(_)),
            "all workers dead -> NoLiveWorkers fail-fast, got {err:?}"
        );
    }

    #[tokio::test]
    async fn dispatch_routes_around_dead_worker() {
        let (queue, outlier) = two_worker_queue("dead-route").await;
        outlier.mark_dead(0);
        for _ in 0..5 {
            let (item, rx) = hint_item_rx("p", meta_with_headers(&[]));
            queue.try_submit("m", "1", item).unwrap();
            let resp = tokio::time::timeout(Duration::from_secs(5), rx)
                .await
                .expect("response in time")
                .expect("channel open");
            let data = match resp.payload {
                Some(pb::response::Payload::Single(s)) => s.data,
                other => panic!("expected Single, got {other:?}"),
            };
            assert_eq!(
                &data[..],
                b"w1",
                "every request must land on the live worker"
            );
        }
    }

    /// G6: warmup traffic is synthetic load — it must NOT pollute the
    /// queue-level inference metrics (latency histogram, batch size,
    /// per-worker inference totals). The warmup's cold-start requests are
    /// exactly the slow outliers those series exist to expose on real
    /// traffic; counting them would hide the very spike warmup removes.
    #[tokio::test]
    async fn warmup_items_skip_queue_level_metrics() {
        // Unique model name: the global REGISTRY is shared across tests in
        // this process, so asserting on a common name would race other
        // tests' submissions.
        let model = "warmup_mute_m";
        let queue = InferenceQueue::new();
        let config = ModelConfig {
            max_queue_size: 10,
            max_batch_size: 1,
            batch_timeout: 0.0,
            adaptive_batching: false,
            min_batch_timeout: 0.0,
            adaptive_queue_threshold: 0,
            health_check_interval: 0.0,
            ..Default::default()
        };
        let outlier = Arc::new(OutlierState::new(2));
        let mut clients = Vec::new();
        for (i, tag) in [b"w0".as_slice(), b"w1".as_slice()].iter().enumerate() {
            let endpoint = drain_test_endpoint(&format!("warmup-mute-{i}"));
            spawn_tagged_worker(endpoint.clone(), tag.to_vec());
            clients.push(Arc::new(WorkerZmqClient::new(endpoint)));
        }
        queue.register_model(model, "1", &config, vec![], clients, outlier, None);
        tokio::time::sleep(Duration::from_millis(200)).await;

        let read = || {
            (
                crate::metrics::prometheus::INFERENCE_DURATION
                    .with_label_values(&[model, "1"])
                    .get_sample_count(),
                crate::metrics::prometheus::BATCH_SIZE
                    .with_label_values(&[model, "1"])
                    .get_sample_count(),
                crate::metrics::prometheus::WORKER_INFERENCE_TOTAL
                    .with_label_values(&[model, "1", "0"])
                    .get()
                    + crate::metrics::prometheus::WORKER_INFERENCE_TOTAL
                        .with_label_values(&[model, "1", "1"])
                        .get(),
                crate::metrics::prometheus::QUEUE_WAIT_SECONDS
                    .with_label_values(&[model, "1"])
                    .get_sample_count(),
            )
        };
        let before = read();

        let (mut item, rx) = hint_item_rx("warmup_1", meta_with_headers(&[]));
        item.is_warmup = true;
        queue.try_submit(model, "1", item).unwrap();
        tokio::time::timeout(Duration::from_secs(5), rx)
            .await
            .expect("warmup response in time")
            .expect("channel open");
        assert_eq!(
            read(),
            before,
            "warmup item must not touch queue-level metrics"
        );

        let (item, rx) = hint_item_rx("real_1", meta_with_headers(&[]));
        queue.try_submit(model, "1", item).unwrap();
        tokio::time::timeout(Duration::from_secs(5), rx)
            .await
            .expect("real response in time")
            .expect("channel open");
        let after = read();
        assert_eq!(after.0, before.0 + 1, "real request must record latency");
        assert_eq!(after.1, before.1 + 1, "real request must record batch size");
        assert_eq!(
            after.2,
            before.2 + 1.0,
            "real request must record worker inference"
        );
        assert_eq!(after.3, before.3 + 1, "real request must record queue wait");
    }

    /// F2 (warmup-gaps audit): warmup traffic must NOT consume the
    /// per-slot max_requests recycle budget. Worker-scope warmup multiplies
    /// the unit count by the worker count — if those counted, a big enough
    /// sample set would cross the threshold during load and recycle a slot
    /// immediately after every load (a recycle loop, since the respawn
    /// re-warms against a fresh budget).
    #[tokio::test]
    async fn warmup_items_do_not_consume_max_requests_budget() {
        let model = "warmup_maxreq_m";
        let queue = InferenceQueue::new();
        let config = ModelConfig {
            max_queue_size: 10,
            max_batch_size: 1,
            batch_timeout: 0.0,
            adaptive_batching: false,
            min_batch_timeout: 0.0,
            adaptive_queue_threshold: 0,
            health_check_interval: 0.0,
            max_requests: 2,
            ..Default::default()
        };
        let (respawn_tx, mut respawn_rx) = mpsc::channel(8);
        let outlier = Arc::new(OutlierState::new(2));
        let mut clients = Vec::new();
        for (i, tag) in [b"w0".as_slice(), b"w1".as_slice()].iter().enumerate() {
            let endpoint = drain_test_endpoint(&format!("warmup-maxreq-{i}"));
            spawn_tagged_worker(endpoint.clone(), tag.to_vec());
            clients.push(Arc::new(WorkerZmqClient::new(endpoint)));
        }
        queue.register_model(
            model,
            "1",
            &config,
            vec![],
            clients,
            outlier,
            Some(respawn_tx),
        );
        tokio::time::sleep(Duration::from_millis(200)).await;

        // Three warmup items pinned to worker 0 — past its max_requests=2
        // threshold if counted.
        for i in 0..3 {
            let (mut item, rx) = hint_item_rx(
                &format!("warmup_{i}"),
                meta_with_headers(&[("x-lite-worker-id", "0")]),
            );
            item.is_warmup = true;
            queue.try_submit(model, "1", item).unwrap();
            tokio::time::timeout(Duration::from_secs(5), rx)
                .await
                .expect("warmup response in time")
                .expect("channel open");
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(300), respawn_rx.recv())
                .await
                .is_err(),
            "warmup items must not trigger a recycle"
        );

        // Real traffic still counts: two real items on worker 0 cross its
        // per-slot threshold.
        for i in 0..2 {
            let (item, rx) = hint_item_rx(
                &format!("real_{i}"),
                meta_with_headers(&[("x-lite-worker-id", "0")]),
            );
            queue.try_submit(model, "1", item).unwrap();
            tokio::time::timeout(Duration::from_secs(5), rx)
                .await
                .expect("real response in time")
                .expect("channel open");
        }
        let signal = tokio::time::timeout(Duration::from_secs(2), respawn_rx.recv())
            .await
            .expect("real items crossing max_requests must trigger a recycle")
            .expect("respawn channel open");
        assert_eq!(signal.model_name, model);
        assert_eq!(
            signal.worker_id, 0,
            "the slot that served the requests recycles"
        );
        assert_eq!(signal.reason, "rolling_recycle");
        assert!(signal.graceful);
    }

    /// F3 (warmup-gaps audit): a retrying all-warmup batch must not count
    /// against RETRIES_TOTAL either — the retry series is a real-traffic
    /// health signal, and respawn re-warms retry against a dead predecessor's
    /// siblings by design.
    #[tokio::test]
    async fn warmup_batch_retries_do_not_count_retry_metric() {
        let model = "warmup_retry_m";
        // Worker 0 has no peer: the send times out and the batch retries on 1.
        let dead_endpoint = drain_test_endpoint("warmup-retry-dead");
        let live_endpoint = drain_test_endpoint("warmup-retry-live");
        spawn_tagged_worker(live_endpoint.clone(), b"w1".to_vec());
        let dispatch = Arc::new(BatchDispatch {
            zmq_clients: vec![
                Arc::new(WorkerZmqClient::new(dead_endpoint)),
                Arc::new(WorkerZmqClient::new(live_endpoint)),
            ],
            outlier: Arc::new(OutlierState::new(2)),
            model_name: model.to_string(),
            version: "1".to_string(),
            respawn_tx: None,
            budgets: build_worker_budgets(2, 0, 0),
            recycle_drain_timeout: Duration::from_secs(1),
            recycle_stream_drain_timeout: Duration::from_secs(1),
            recycle_stream_grace: Duration::ZERO,
            sequence_registry: Arc::new(SequenceRegistry::new(Duration::from_secs(3600), 100)),
            balance: BalanceConfig::default(),
        });
        let inflight: Vec<Arc<AtomicUsize>> =
            vec![Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))];
        let retries = || {
            crate::metrics::prometheus::RETRIES_TOTAL
                .with_label_values(&[model, "1"])
                .get()
        };

        let run = |is_warmup: bool| {
            let dispatch = &dispatch;
            let inflight = &inflight;
            async move {
                let (resp_tx, resp_rx) = oneshot::channel();
                let batch = vec![QueueItem {
                    uid: if is_warmup {
                        "wu".to_string()
                    } else {
                        "ru".to_string()
                    },
                    data: Bytes::from_static(b"{}"),
                    meta: None,
                    response_tx: resp_tx,
                    inflight_guard: None,
                    enqueued_at: Instant::now(),
                    is_warmup,
                    queue_depth_guard: None,
                    request_span: None,
                    cancellation: None,
                }];
                send_batch_with_retry(batch, dispatch, inflight, Duration::from_millis(150), 2)
                    .await;
                let resp = tokio::time::timeout(Duration::from_secs(5), resp_rx)
                    .await
                    .expect("response in time")
                    .expect("channel open");
                match resp.payload {
                    Some(pb::response::Payload::Single(s)) => {
                        assert_eq!(&s.data[..], b"w1", "retry must land on the live worker");
                    }
                    other => panic!("expected Single, got {other:?}"),
                }
            }
        };

        let before = retries();
        run(true).await;
        assert_eq!(
            retries(),
            before,
            "an all-warmup batch retry must not touch RETRIES_TOTAL"
        );
        run(false).await;
        assert_eq!(
            retries(),
            before + 1.0,
            "a real batch retry must count exactly once"
        );
    }

    /// F5 (warmup-gaps audit): the collector must never batch a warmup item
    /// together with live traffic. A mixed batch with conflicting
    /// x-lite-worker-id pins drops BOTH pins (conflict fallback) — the warmup
    /// unit then lands on a random worker (the re-warm reports success while
    /// the replacement stays cold), and unpinned live items get dragged onto
    /// the warmup pin. Warmup/live items flush the open batch instead.
    #[tokio::test]
    async fn collector_never_mixes_warmup_and_live_items() {
        let model = "warmup_nomix_m";
        let queue = InferenceQueue::new();
        let config = ModelConfig {
            max_queue_size: 10,
            max_batch_size: 2,
            // A wide batching window: without the fix the two items below
            // WOULD share a batch.
            batch_timeout: 0.3,
            adaptive_batching: false,
            min_batch_timeout: 0.0,
            adaptive_queue_threshold: 0,
            health_check_interval: 0.0,
            ..Default::default()
        };
        let outlier = Arc::new(OutlierState::new(2));
        let mut clients = Vec::new();
        for (i, tag) in [b"w0".as_slice(), b"w1".as_slice()].iter().enumerate() {
            let endpoint = drain_test_endpoint(&format!("warmup-nomix-{i}"));
            spawn_tagged_worker(endpoint.clone(), tag.to_vec());
            clients.push(Arc::new(WorkerZmqClient::new(endpoint)));
        }
        queue.register_model(model, "1", &config, vec![], clients, outlier, None);
        tokio::time::sleep(Duration::from_millis(200)).await;

        // Live item pinned to worker 1, warmup item pinned to worker 0, both
        // inside the same batching window.
        let (live_item, live_rx) =
            hint_item_rx("live", meta_with_headers(&[("x-lite-worker-id", "1")]));
        queue.try_submit(model, "1", live_item).unwrap();
        let (mut warm_item, warm_rx) =
            hint_item_rx("warm", meta_with_headers(&[("x-lite-worker-id", "0")]));
        warm_item.is_warmup = true;
        queue.try_submit(model, "1", warm_item).unwrap();

        let tag_of = |resp: crate::proto::liteserver::Response| match resp.payload {
            Some(pb::response::Payload::Single(s)) => s.data,
            other => panic!("expected Single, got {other:?}"),
        };
        let live_resp = tokio::time::timeout(Duration::from_secs(5), live_rx)
            .await
            .expect("live response in time")
            .expect("channel open");
        let warm_resp = tokio::time::timeout(Duration::from_secs(5), warm_rx)
            .await
            .expect("warmup response in time")
            .expect("channel open");
        assert_eq!(
            &tag_of(live_resp)[..],
            b"w1",
            "the live item must keep its own pin (not be dragged/degraded by the warmup item)"
        );
        assert_eq!(
            &tag_of(warm_resp)[..],
            b"w0",
            "the warmup item must keep its pin (a dropped pin re-warms a random worker)"
        );
    }

    /// Items already queued when the last worker died must not dispatch to a
    /// dead peer (they would hang until request_timeout): do_send_batch
    /// fails the batch with the structured 503 single instead.
    #[tokio::test]
    async fn do_send_batch_all_dead_fails_items_with_503() {
        let (resp_tx, resp_rx) = oneshot::channel();
        let outlier = Arc::new(OutlierState::new(1));
        outlier.mark_dead(0);
        let dispatch = BatchDispatch {
            zmq_clients: vec![Arc::new(WorkerZmqClient::new(drain_test_endpoint(
                "all-dead-batch",
            )))],
            outlier,
            model_name: "m".to_string(),
            version: "1".to_string(),
            respawn_tx: None,
            budgets: build_worker_budgets(1, 0, 0),
            recycle_drain_timeout: Duration::from_secs(1),
            recycle_stream_drain_timeout: Duration::from_secs(1),
            recycle_stream_grace: Duration::ZERO,
            sequence_registry: Arc::new(SequenceRegistry::new(Duration::from_secs(3600), 100)),
            balance: BalanceConfig::default(),
        };
        let inflight: Vec<Arc<AtomicUsize>> = vec![Arc::new(AtomicUsize::new(0))];
        let mut batch = vec![QueueItem {
            uid: "u".to_string(),
            data: Bytes::from_static(b"{}"),
            meta: None,
            response_tx: resp_tx,
            inflight_guard: None,
            enqueued_at: Instant::now(),
            is_warmup: false,
            queue_depth_guard: None,
            request_span: None,
            cancellation: None,
        }];
        let err = do_send_batch(
            &mut batch,
            &dispatch,
            &inflight,
            Duration::from_secs(5),
            &[],
            0,
        )
        .await
        .expect_err("all-dead dispatch must fail, not send to a dead peer");
        let (single, _) = err.single.as_ref().expect("structured 503 single");
        assert_eq!(single.status_code, 503);
        fail_batch_items(&mut batch, &err);
        let resp = resp_rx.await.expect("queued item answered");
        match resp.payload {
            Some(pb::response::Payload::Single(s)) => assert_eq!(s.status_code, 503),
            other => panic!("expected Single, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_client_priority_header_cannot_preempt_default_traffic() {
        // x-lite-priority is parsed straight from the request header with no
        // clamp (item_priority) — a client sending i32::MAX claims the top
        // scheduling slot ahead of every default-priority (0) request, a
        // deterministic starvation primitive. The documented ordering is
        // Triton-style; the defect is the unbounded, client-controlled range.
        let (tx, rx) = priority_channel(8);
        let low = hint_item("default", meta_with_headers(&[]));
        let high = hint_item(
            "max-priority",
            meta_with_headers(&[("x-lite-priority", "2147483647")]),
        );
        let low_p = item_priority(&low);
        let high_p = item_priority(&high);
        tx.try_send(low, low_p).unwrap();
        tx.try_send(high, high_p).unwrap();

        let first = rx.recv().await.expect("two items enqueued");
        assert_eq!(
            first.uid, "default",
            "a request header must not preempt default-priority traffic"
        );
    }

    /// E7: the dispatcher fills the request span's worker_id/attempt fields —
    /// the transport creates them empty because only the queue knows the final
    /// worker and retry index.
    #[test]
    fn dispatch_records_worker_and_attempt_on_the_request_span() {
        use std::collections::HashMap;
        use std::sync::{Arc, Mutex};
        use tracing::field::Visit;
        use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

        #[derive(Default)]
        struct Records(HashMap<String, Vec<(String, String)>>);

        struct RecLayer(Arc<Mutex<Records>>);
        struct Visitor(Vec<(String, String)>);

        impl Visit for Visitor {
            fn record_i64(&mut self, field: &tracing::field::Field, value: i64) {
                self.0.push((field.name().to_string(), value.to_string()));
            }
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0
                    .push((field.name().to_string(), format!("{value:?}")));
            }
        }

        impl<S: tracing::Subscriber> Layer<S> for RecLayer {
            fn on_record(
                &self,
                _id: &tracing::span::Id,
                values: &tracing::span::Record<'_>,
                _ctx: Context<'_, S>,
            ) {
                let mut visitor = Visitor(Vec::new());
                values.record(&mut visitor);
                self.0
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .0
                    .entry("inference".to_string())
                    .or_default()
                    .extend(visitor.0);
            }
        }

        let records = Arc::new(Mutex::new(Records::default()));
        let recording =
            tracing::Dispatch::new(tracing_subscriber::registry().with(RecLayer(records.clone())));
        // Keep the callsite interest from resolving to NEVER under the
        // process-global subscriber (test_tracing's anti-poisoning pattern).
        crate::test_tracing::ensure_always_on_subscriber();
        let _anchor = tracing::Dispatch::new(
            tracing_subscriber::registry().with(RecLayer(Arc::new(Mutex::new(Records::default())))),
        );

        std::thread::spawn(move || {
            let _guard = tracing::dispatcher::set_default(&recording);
            let span = tracing::info_span!(
                "inference",
                worker_id = tracing::field::Empty,
                attempt = tracing::field::Empty,
            );
            let (tx, _rx) = oneshot::channel();
            let item = QueueItem {
                uid: "e7".to_string(),
                data: Bytes::new(),
                meta: None,
                response_tx: tx,
                inflight_guard: None,
                enqueued_at: Instant::now(),
                is_warmup: false,
                queue_depth_guard: None,
                request_span: Some(span.clone()),
                cancellation: None,
            };
            record_dispatch_fields(&item, 2, 3);
        })
        .join()
        .expect("span recording must not panic");

        let records = records.lock().unwrap_or_else(|e| e.into_inner());
        let fields: HashMap<&str, &str> = records
            .0
            .get("inference")
            .expect("the inference span must receive records")
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        assert_eq!(fields.get("worker_id"), Some(&"2"));
        assert_eq!(fields.get("attempt"), Some(&"3"));
    }
}
