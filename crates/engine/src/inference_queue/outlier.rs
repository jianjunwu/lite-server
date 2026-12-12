use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tracing::info;

// ===== Outlier Detection (inspired by Envoy) =====

/// Floor for the half-open probe claim's lifetime. A probe is a single
/// request; the deadline is a safety valve for a lost/cancelled probe, so it
/// tracks the current backoff but never collapses to zero (a small or
/// zero ejection timeout would otherwise let every concurrent caller reclaim
/// the probe immediately).
const MIN_HALF_OPEN_PROBE_WINDOW: Duration = Duration::from_secs(1);

/// Per-worker ejection state.
pub(super) struct EjectedWorker {
    ejected_at: Instant,
    /// false = Open (circuit open, not selectable); true = HalfOpen (backoff
    /// elapsed, trial allowed — one failure re-opens with a longer backoff, one
    /// success closes and resets the series).
    half_open: bool,
    /// Deadline of the single in-flight half-open probe. `Some` while the
    /// caller that won the probe is still holding it; `None` in Open state and
    /// after record_success/record_error. Once the deadline expires the claim
    /// is reclaimable so a cancelled or lost probe cannot wedge the slot
    /// ejected forever.
    probe_deadline: Option<Instant>,
}

/// Per-worker outlier detection tracking.
pub(super) struct WorkerOutlier {
    consecutive_errors: AtomicUsize,
    /// Consecutive ejection series: ejections without a successful close.
    /// Backoff = `min(base × 2^(series−1), max_timeout)` (exponential).
    pub(super) ejection_series: AtomicUsize,
    pub(super) ejected: Mutex<Option<EjectedWorker>>,
    /// Consecutive health-kill escalations without an intervening
    /// successful probe. Deliberately NOT cleared by `reset` (respawn) — the
    /// whole point is bounding kill+respawn loops across replacements; only a
    /// demonstrated-healthy worker (record_success) ends the streak.
    consecutive_kills: AtomicUsize,
    /// When the slot was last health-killed. Past the consecutive-kill cap
    /// this gates the slow retry; a successful probe clears it with the
    /// streak.
    last_kill: Mutex<Option<Instant>>,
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

/// Configurable outlier-ejection parameters. `Default` preserves the prior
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
    /// Cap for the exponential ejection backoff (per-worker circuit breaker).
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
    pub(super) workers: Vec<WorkerOutlier>,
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

    /// Configurable ejection parameters. `error_threshold == 0` disables ejection.
    pub fn with_config(num_workers: usize, config: &EjectionConfig) -> Self {
        Self {
            workers: (0..num_workers)
                .map(|_| WorkerOutlier {
                    consecutive_errors: AtomicUsize::new(0),
                    ejection_series: AtomicUsize::new(0),
                    ejected: Mutex::new(None),
                    consecutive_kills: AtomicUsize::new(0),
                    last_kill: Mutex::new(None),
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
            // Defense: the cap must not be below base (a misconfiguration would
            // fall back to a fixed backoff).
            max_ejection_time: config.max_timeout.max(config.timeout),
        }
    }

    /// Backoff for the `series`-th consecutive ejection: `base × 2^(series−1)`,
    /// capped at max. The exponent is capped at 2^20 — higher values are
    /// truncated by max anyway, and this avoids a Duration::mul_f64 overflow.
    pub(super) fn backoff(&self, series: usize) -> Duration {
        let shift = series.saturating_sub(1).min(20) as i32;
        self.base_ejection_time
            .mul_f64(2f64.powi(shift))
            .min(self.max_ejection_time)
    }

    /// How long the single half-open probe may hold its claim before another
    /// caller may reclaim it. Mirrors the current backoff with a floor.
    fn half_open_probe_window(&self, series: usize) -> Duration {
        self.backoff(series).max(MIN_HALF_OPEN_PROBE_WINDOW)
    }

    /// Record a successful request — reset consecutive error count. A success
    /// while half-open closes the circuit: ejection cleared AND the backoff
    /// series reset, so the next ejection starts from the base timeout again.
    /// An Open slot whose backoff has elapsed is likewise a trial that just
    /// succeeded (the active health probe reaches it without claiming), so it
    /// closes too; a success before the backoff elapsed leaves the ejection
    /// in place.
    pub fn record_success(&self, worker_idx: usize) {
        if let Some(w) = self.workers.get(worker_idx) {
            w.consecutive_errors.store(0, Ordering::Relaxed);
            // A healthy probe ends the kill streak and the slow-retry cooldown.
            w.consecutive_kills.store(0, Ordering::Relaxed);
            *w.last_kill.lock().unwrap_or_else(|e| e.into_inner()) = None;
            let mut guard = w.ejected.lock().unwrap_or_else(|e| e.into_inner());
            let series = w.ejection_series.load(Ordering::Relaxed);
            let closes = match *guard {
                Some(ref e) => e.half_open || e.ejected_at.elapsed() >= self.backoff(series),
                None => false,
            };
            if closes {
                *guard = None;
                w.ejection_series.store(0, Ordering::Relaxed);
                info!("Worker {worker_idx} circuit closed after a successful probe");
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

    /// Consecutive health-kill escalations without an intervening
    /// successful probe.
    pub fn consecutive_kills(&self, worker_idx: usize) -> usize {
        self.workers
            .get(worker_idx)
            .map(|w| w.consecutive_kills.load(Ordering::Relaxed))
            .unwrap_or(0)
    }

    /// Count a kill escalation (see consecutive_kills for the reset rule) and
    /// stamp its time for the slow-retry gate.
    pub fn record_kill(&self, worker_idx: usize) {
        if let Some(w) = self.workers.get(worker_idx) {
            w.consecutive_kills.fetch_add(1, Ordering::Relaxed);
            *w.last_kill.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
        }
    }

    /// Time of the slot's last health kill (`None` before the first kill or
    /// after a successful probe cleared the streak).
    pub fn last_kill(&self, worker_idx: usize) -> Option<Instant> {
        self.workers
            .get(worker_idx)
            .and_then(|w| *w.last_kill.lock().unwrap_or_else(|e| e.into_inner()))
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
            if w.recycling.swap(false, Ordering::SeqCst) {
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
        // SeqCst pairs with the dispatcher's count-then-recheck sequence:
        // either the recycle drain observes the new in-flight count, or the
        // dispatcher observes this claim and backs out before sending.
        if w.recycling.swap(true, Ordering::SeqCst) {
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
            w.recycling.store(false, Ordering::SeqCst);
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
            .map(|w| w.recycling.load(Ordering::SeqCst))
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
            if w.recycling.swap(false, Ordering::SeqCst) {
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

    /// Force-eject a worker, bypassing the error-count threshold: used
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
            probe_deadline: None,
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
    /// ejection metric exactly once.
    ///
    /// Half-open special case (circuit breaker): a failed trial request
    /// re-opens immediately (without waiting for the threshold), increments the
    /// backoff series (longer exponential backoff), and also returns `true`
    /// (a new ejection event).
    pub fn record_error(&self, worker_idx: usize) -> bool {
        let w = match self.workers.get(worker_idx) {
            Some(w) => w,
            None => return false,
        };
        {
            let mut guard = w.ejected.lock().unwrap_or_else(|e| e.into_inner());
            let series = w.ejection_series.load(Ordering::Relaxed);
            let reopen = match *guard {
                // A failed half-open probe, or a failed trial on an Open slot
                // whose backoff elapsed (the active health probe sends without
                // claiming), re-opens immediately with a longer backoff.
                Some(ref e) => e.half_open || e.ejected_at.elapsed() >= self.backoff(series),
                None => false,
            };
            if reopen {
                let series = w.ejection_series.fetch_add(1, Ordering::Relaxed) + 1;
                *guard = Some(EjectedWorker {
                    ejected_at: Instant::now(),
                    half_open: false,
                    probe_deadline: None,
                });
                w.consecutive_errors.store(0, Ordering::Relaxed);
                info!(
                    "Worker {worker_idx} circuit re-opened after a failed probe \
                     (series {series}, backoff {:?})",
                    self.backoff(series)
                );
                return true;
            }
            // An Open worker before its backoff is not a trial — failures
            // only count and do not change the existing ejection.
            if guard.is_some() {
                w.consecutive_errors.fetch_add(1, Ordering::Relaxed);
                return false;
            }
        }
        let count = w.consecutive_errors.fetch_add(1, Ordering::Relaxed) + 1;
        // threshold == 0 ⇒ outlier ejection disabled.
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
                probe_deadline: None,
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

    /// Is the worker currently unable to take a request because its circuit is
    /// open? Pure: it never transitions state and never claims a probe.
    ///
    /// None/closed → false. HalfOpen → false: the slot admits its single probe
    /// (or a probe is in flight) and the dispatch path decides with
    /// [`Self::try_claim_dispatch`]. Open before its backoff elapsed → true;
    /// Open past it → false (a trial is allowed, subject to the claim).
    ///
    /// Keeping this pure matters because it is also the validation predicate
    /// for direct pins at submit and for status display; those reads must not
    /// consume the one probe the dispatch path is about to send.
    pub fn is_ejected(&self, worker_idx: usize) -> bool {
        let w = match self.workers.get(worker_idx) {
            Some(w) => w,
            None => return false,
        };
        let guard = w.ejected.lock().unwrap_or_else(|e| e.into_inner());
        match *guard {
            None => false,
            Some(ref e) if e.half_open => false,
            Some(ref e) => {
                let series = w.ejection_series.load(Ordering::Relaxed);
                e.ejected_at.elapsed() < self.backoff(series)
            }
        }
    }

    /// Alias of the pure [`Self::is_ejected`] for status/readiness callers:
    /// an observed read must never claim the single half-open probe. Claiming
    /// is only for callers that are about to send a request.
    pub fn is_ejected_observed(&self, worker_idx: usize) -> bool {
        self.is_ejected(worker_idx)
    }

    /// Observe-only variant of [`Self::is_usable`] (never claims a probe).
    pub fn is_usable_observed(&self, worker_idx: usize) -> bool {
        !self.is_ejected_observed(worker_idx) && !self.is_dead(worker_idx)
    }

    /// Claim the single dispatch slot for a worker the caller is about to
    /// send to. Returns whether THIS caller may dispatch.
    ///
    /// - closed → true (nothing to claim);
    /// - Open past its backoff → transition to HalfOpen and claim: true;
    /// - Open before its backoff → false;
    /// - HalfOpen unclaimed, or with an expired (lost/cancelled) probe claim
    ///   → claim/reclaim: true;
    /// - HalfOpen with a live probe claim → false (one probe at a time).
    ///
    /// A losing caller must re-pick or wait rather than send, otherwise a
    /// recovering worker receives the whole concurrent burst at once. The
    /// deadline is the safety valve: a probe that is never recorded
    /// (cancelled request, dropped future) becomes reclaimable.
    pub fn try_claim_dispatch(&self, worker_idx: usize) -> bool {
        let w = match self.workers.get(worker_idx) {
            Some(w) => w,
            None => return true,
        };
        let mut guard = w.ejected.lock().unwrap_or_else(|e| e.into_inner());
        match *guard {
            None => true,
            Some(ref e) if e.half_open => match e.probe_deadline {
                Some(deadline) if Instant::now() < deadline => false,
                _ => {
                    let series = w.ejection_series.load(Ordering::Relaxed);
                    let deadline = Instant::now() + self.half_open_probe_window(series);
                    *guard = Some(EjectedWorker {
                        ejected_at: e.ejected_at,
                        half_open: true,
                        probe_deadline: Some(deadline),
                    });
                    true
                }
            },
            Some(ref e) => {
                let series = w.ejection_series.load(Ordering::Relaxed);
                if e.ejected_at.elapsed() < self.backoff(series) {
                    return false;
                }
                let deadline = Instant::now() + self.half_open_probe_window(series);
                *guard = Some(EjectedWorker {
                    ejected_at: e.ejected_at,
                    half_open: true,
                    probe_deadline: Some(deadline),
                });
                w.consecutive_errors.store(0, Ordering::Relaxed);
                true
            }
        }
    }

    /// Test-only: the current half-open probe deadline, if a probe is claimed.
    #[cfg(test)]
    pub(super) fn probe_deadline(&self, worker_idx: usize) -> Option<Instant> {
        let w = self.workers.get(worker_idx)?;
        let guard = w.ejected.lock().unwrap_or_else(|e| e.into_inner());
        guard.as_ref().and_then(|e| e.probe_deadline)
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
