//! Custom @route declarations per model version (upserted at worker
//! handshake, cleared on unload) and the random worker-picking helpers
//! shared by the gRPC/HTTP streaming paths.

use super::WorkerManager;
use crate::inference_queue::{model_version_key, rendezvous_pick, OutlierState};
use crate::sequence::SequenceRegistry;
use crate::worker::protocol::{is_reserved_route, RouteDecl};
use liteserver_proto::liteserver as pb;

/// Filter out declarations that would shadow a system-reserved leaf.
fn accept_routes(model_name: &str, version: &str, routes: Vec<RouteDecl>) -> Vec<RouteDecl> {
    let mut accepted: Vec<RouteDecl> = Vec::with_capacity(routes.len());
    for r in routes {
        if is_reserved_route(&r.route) {
            tracing::warn!(
                model = %model_name, version = %version, route = %r.route,
                "custom route rejected: collides with a system-reserved leaf"
            );
            continue;
        }
        accepted.push(r);
    }
    accepted
}

impl WorkerManager {
    /// Upsert custom @route declarations for a model version, received from the
    /// Python worker handshake. Routes colliding with a system-reserved leaf
    /// (`is_reserved_route`) are skipped with a warning — they must not shadow
    /// the inference / admin / streaming contract. Idempotent across workers of
    /// the same version (all run identical LitAPI code).
    pub async fn upsert_routes(&self, model_name: &str, version: &str, routes: Vec<RouteDecl>) {
        let accepted = accept_routes(model_name, version, routes);
        let key = model_version_key(model_name, version);
        let mut guard = self.route_table.write().await;
        guard.insert(key, accepted);
    }

    /// Upsert routes only if the version is still alive, with the liveness
    /// predicate evaluated under the route-table write lock. A respawn uses
    /// this so an unload cannot flip the version's status between the check
    /// and the insert and leave routes behind for a torn-down version.
    /// Returns false when the route map was left untouched.
    pub(super) async fn upsert_routes_if_alive(
        &self,
        model_name: &str,
        version: &str,
        routes: Vec<RouteDecl>,
        alive: impl FnOnce() -> bool,
    ) -> bool {
        let accepted = accept_routes(model_name, version, routes);
        let key = model_version_key(model_name, version);
        let mut guard = self.route_table.write().await;
        if !alive() {
            return false;
        }
        guard.insert(key, accepted);
        true
    }

    /// Custom routes declared for a model version (empty if none / unloaded).
    pub async fn get_routes(&self, model_name: &str, version: &str) -> Vec<RouteDecl> {
        let key = model_version_key(model_name, version);
        self.route_table
            .read()
            .await
            .get(&key)
            .cloned()
            .unwrap_or_default()
    }

    /// Drop custom routes for a model version (on unload / removal).
    pub async fn clear_routes(&self, model_name: &str, version: &str) {
        let key = model_version_key(model_name, version);
        self.route_table.write().await.remove(&key);
    }
}

/// Pick the dispatch method for a route-call warmup sample: POST first for
/// multi-method routes (preserves the legacy probe behavior), otherwise the
/// first declaration. An undeclared path keeps the POST default — the worker
/// answers it with a 404 that fails the sample loudly.
pub(crate) fn select_warmup_route_method(decls: &[RouteDecl], route: &str) -> String {
    decls
        .iter()
        .find(|decl| decl.route == route)
        .and_then(|decl| {
            decl.methods
                .iter()
                .find(|method| method.as_str() == "POST")
                .or_else(|| decl.methods.first())
                .cloned()
        })
        .unwrap_or_else(|| "POST".to_string())
}

/// Pick a random worker index.
pub fn pick_worker_random(num_workers: usize) -> usize {
    use rand::Rng;
    rand::thread_rng().gen_range(0..num_workers.max(1))
}

/// Pick a random non-ejected, non-recycling worker index and claim its
/// dispatch slot. Falls back to the random start if no worker is claimable.
///
/// Recycling slots are skipped for the same reason as ejected ones (queue-path
/// parity): the slot is draining toward a stop, so a request routed onto it —
/// above all a freshly opened stream — is killed moments later.
///
/// This is a final send decision for the direct gRPC unary and custom-route
/// paths, so it claims the half-open probe. A worker whose claim is lost to a
/// concurrent probe is skipped and the pick moves on; if every live slot is
/// open or has a probe in flight, the historical last-resort behavior is kept
/// (return an in-range index) rather than parking the request.
pub fn pick_worker_skip_ejected(num_workers: usize, outlier: &OutlierState) -> usize {
    use rand::Rng;
    if num_workers <= 1 {
        let _ = outlier.try_claim_dispatch(0);
        return 0;
    }

    let mut rng = rand::thread_rng();
    let start = rng.gen_range(0..num_workers);

    let mut avoid: Vec<usize> = Vec::new();
    for i in 0..num_workers {
        let idx = (start + i) % num_workers;
        if avoid.contains(&idx) {
            continue;
        }
        if !outlier.is_ejected(idx)
            && !outlier.is_dead(idx)
            && !outlier.is_recycling(idx)
            && outlier.try_claim_dispatch(idx)
        {
            return idx;
        }
        avoid.push(idx);
    }

    // All open or already probing — fall back to the random start.
    start
}

/// Pure variant of the skip-ejected scan used by [`pick_streaming_worker`],
/// which claims the winner itself and needs to exclude losing candidates.
fn pick_worker_skip_ejected_inner(
    num_workers: usize,
    outlier: &OutlierState,
    avoid: &[usize],
) -> Option<usize> {
    use rand::Rng;
    if num_workers == 0 {
        return None;
    }
    let mut rng = rand::thread_rng();
    let start = rng.gen_range(0..num_workers);
    for i in 0..num_workers {
        let idx = (start + i) % num_workers;
        if avoid.contains(&idx) {
            continue;
        }
        if !outlier.is_ejected(idx) && !outlier.is_dead(idx) && !outlier.is_recycling(idx) {
            return Some(idx);
        }
    }
    None
}

/// Error from [`pick_streaming_worker`]: a direct pin (`x-lite-worker-id`)
/// named a worker that does not exist or is ejected. The call site maps this to
/// HTTP 400 (`AppError::Validation`) / gRPC `InvalidArgument` — parity with the
/// queue's `QueueError::InvalidWorker`.
///
/// `#[non_exhaustive]`: downstream `match`es need a wildcard arm so new
/// variants can be added without a breaking change.
#[derive(Debug, Clone, thiserror::Error)]
#[non_exhaustive]
pub enum PickError {
    /// Bad client pin (`x-lite-worker-id`) — callers map to 400 /
    /// InvalidArgument (client error, not retryable as-is).
    #[error("invalid direct worker pin: {detail}")]
    InvalidPin { detail: String },
    /// Every worker process has exited — callers map to 503 / Unavailable
    /// (server-side, retryable after operator intervention).
    #[error("{detail}")]
    NoLiveWorkers { detail: String },
    /// A direct pin named a slot mid rolling-recycle or whose half-open probe
    /// is already in flight, or no stream worker is claimable because circuits
    /// are open / probes are in flight — callers map to 503 + Retry-After /
    /// Unavailable (transient server state, NOT a client error: the same
    /// request may be retried as-is).
    #[error("{detail}")]
    WorkerRecycling { detail: String },
}

/// Streaming worker selection (task F): one shared pick replacing the four
/// line-for-line copies in HTTP SSE/WS (`open_worker_stream`) + gRPC
/// stream/decoupled/bidi. Priority mirrors the unary queue path
/// (`inference_queue`): `x-lite-worker-id` direct pin > sequence_id stickiness >
/// `x-lite-affinity-key` rendezvous > skip-ejected/random.
///
/// A direct pin to an out-of-range or ejected worker fails fast with
/// [`PickError`] (so a bad pin can't silently reroute); the softer hints
/// (sequence / affinity) are best-effort and fall back. When the request carries
/// a sequence_id the chosen worker is recorded for future stickiness.
///
/// This is the final send decision for every stream flavor, so the winner's
/// half-open probe is claimed here (validations above stay pure). A losing
/// claim falls back to another worker; if every slot is open or already
/// probing the pick fails with a retryable error instead of bursting.
///
/// `meta.headers` is the same map forwarded to the worker, so the hints match
/// what the client sent (call sites must invoke this before `meta` moves into
/// the stream-open request).
///
/// # Errors
///
/// Returns [`PickError::InvalidPin`] for an out-of-range, ejected, or dead
/// direct pin, [`PickError::NoLiveWorkers`] when every worker process has
/// exited, and [`PickError::WorkerRecycling`] when the pinned slot is mid
/// rolling-recycle, its half-open probe is already in flight, or no stream
/// worker is claimable. The last cases are transient, so they map to the
/// retryable 503 / Unavailable path rather than a client error.
pub fn pick_streaming_worker(
    meta: &pb::RequestMeta,
    num_workers: usize,
    outlier: Option<&OutlierState>,
    seq_registry: &SequenceRegistry,
    model: &str,
    version: &str,
) -> Result<usize, PickError> {
    // 0. Crash-death gate: with every worker process dead, no pick can ever
    //    succeed — fail fast instead of routing to a silent PAIR socket.
    if let Some(o) = outlier {
        if o.all_dead() {
            return Err(PickError::NoLiveWorkers {
                detail: format!("all workers for {model} {version} have exited"),
            });
        }
    }

    // 1. x-lite-worker-id direct pin — validated, fail-fast (parity with the
    //    queue's try_submit direct-pin check at submit time).
    if let Some(w) = meta
        .headers
        .get("x-lite-worker-id")
        .and_then(|v| v.parse::<usize>().ok())
    {
        let ejected = outlier
            .map(|o| o.is_ejected(w) || o.is_dead(w))
            .unwrap_or(false);
        if w >= num_workers {
            return Err(PickError::InvalidPin {
                detail: format!(
                    "x-lite-worker-id {w} out of range (workers: {num_workers}) for {model} {version}"
                ),
            });
        }
        if ejected {
            return Err(PickError::InvalidPin {
                detail: format!("x-lite-worker-id {w} is ejected or dead for {model} {version}"),
            });
        }
        if outlier.map(|o| o.is_recycling(w)).unwrap_or(false) {
            return Err(PickError::WorkerRecycling {
                detail: format!("x-lite-worker-id {w} is rolling-recycling for {model} {version}"),
            });
        }
        // Final send decision for a pinned stream: claim the single half-open
        // probe. The validation above is pure, so it never consumed it. A
        // probe already in flight is transient — the retryable variant keeps
        // the client retrying the same pin instead of treating it as invalid.
        if let Some(o) = outlier {
            if !o.try_claim_dispatch(w) {
                return Err(PickError::WorkerRecycling {
                    detail: format!(
                        "x-lite-worker-id {w} already has a half-open probe in flight for {model} {version}"
                    ),
                });
            }
        }
        return Ok(w);
    }

    // 2. sequence_id stickiness (best-effort) → 3. affinity_key rendezvous →
    //    skip-ejected/random.
    // Normalize the proto3 zero value (empty string) to "absent"; otherwise
    // zero-value clients are grouped under one sticky key.
    let seq_normalized = crate::sequence::normalize_sequence_id(meta.sequence_id.as_deref());
    let preferred = seq_normalized.and_then(|seq| {
        let w = seq_registry.lookup(seq, model, version)?;
        let unusable = outlier
            .map(|o| o.is_ejected(w) || o.is_dead(w) || o.is_recycling(w))
            .unwrap_or(false);
        (w < num_workers && !unusable).then_some(w)
    });
    let worker_id = match outlier {
        Some(o) => {
            // Claim at the final send decision. A slot that loses the claim
            // (another half-open probe is in flight) is avoided and the pick
            // re-runs; all slots blocked means the caller must retry later
            // rather than pile a concurrent burst onto a recovering worker.
            let mut avoid: Vec<usize> = Vec::new();
            loop {
                let candidate = match preferred {
                    Some(w) if !avoid.contains(&w) => Some(w),
                    _ => meta
                        .headers
                        .get("x-lite-affinity-key")
                        .map(|s| s.as_str())
                        .filter(|s| !s.is_empty())
                        .and_then(|key| rendezvous_pick(key, num_workers, o, &avoid))
                        .or_else(|| pick_worker_skip_ejected_inner(num_workers, o, &avoid)),
                };
                let Some(w) = candidate else {
                    return Err(PickError::WorkerRecycling {
                        detail: format!(
                            "no worker for {model} {version} is claimable (circuit open or a probe is already in flight)"
                        ),
                    });
                };
                if o.try_claim_dispatch(w) {
                    break w;
                }
                avoid.push(w);
            }
        }
        None => preferred.unwrap_or_else(|| pick_worker_random(num_workers)),
    };

    // Record the sticky mapping so the next request with this sequence_id lands
    // on the same worker (matches the prior inline behavior).
    if let Some(seq) = seq_normalized {
        seq_registry.record(seq, model, version, worker_id);
    }
    Ok(worker_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::callback::CallbackRunner;
    use crate::inference_queue::InferenceQueue;
    use crate::registry::ModelRegistry;
    use std::sync::Arc;

    #[test]
    fn test_pick_worker_random_single() {
        // With 1 worker, always returns 0
        for _ in 0..100 {
            assert_eq!(pick_worker_random(1), 0);
        }
    }

    #[test]
    fn test_pick_worker_random_zero_treated_as_one() {
        // 0 workers should still return 0 (max(1) fallback)
        assert_eq!(pick_worker_random(0), 0);
    }

    #[test]
    fn test_pick_worker_random_distribution() {
        // With multiple workers, all should be picked at least once
        let n = 4;
        let mut seen = vec![false; n];
        for _ in 0..1000 {
            let idx = pick_worker_random(n);
            assert!(idx < n, "idx {} >= num_workers {}", idx, n);
            seen[idx] = true;
        }
        assert!(seen.iter().all(|&s| s), "not all workers were picked");
    }

    // ===== crash-death routing gates =====

    #[test]
    fn test_pick_worker_skip_ejected_skips_dead() {
        let outlier = OutlierState::new(2);
        outlier.mark_dead(0);
        for _ in 0..20 {
            assert_eq!(
                pick_worker_skip_ejected(2, &outlier),
                1,
                "a dead worker must never be picked while a live one exists"
            );
        }
    }

    #[test]
    fn test_pick_streaming_worker_all_dead_errs() {
        let outlier = OutlierState::new(2);
        outlier.mark_dead(0);
        outlier.mark_dead(1);
        let meta = pb::RequestMeta::default();
        let seq = SequenceRegistry::new(std::time::Duration::from_secs(60), 16);
        let err = pick_streaming_worker(&meta, 2, Some(&outlier), &seq, "m", "1")
            .expect_err("all workers dead must fail the pick");
        match err {
            PickError::NoLiveWorkers { detail: msg } => assert!(
                msg.contains("exited"),
                "the pick error must name the cause: {msg}"
            ),
            other => panic!("expected NoLiveWorkers, got {other:?}"),
        }
    }

    #[test]
    fn test_pick_streaming_worker_pin_to_dead_errs() {
        let outlier = OutlierState::new(2);
        outlier.mark_dead(1);
        let mut meta = pb::RequestMeta::default();
        meta.headers
            .insert("x-lite-worker-id".to_string(), "1".to_string());
        let seq = SequenceRegistry::new(std::time::Duration::from_secs(60), 16);
        let err = pick_streaming_worker(&meta, 2, Some(&outlier), &seq, "m", "1")
            .expect_err("pinning a dead worker must fail the pick");
        match err {
            PickError::InvalidPin { detail: msg } => {
                assert!(msg.contains("x-lite-worker-id"), "got: {msg}")
            }
            other => panic!("expected InvalidPin, got {other:?}"),
        }
    }

    // ===== pick_worker_skip_ejected tests =====

    #[test]
    fn test_pick_worker_skip_ejected_all_active() {
        let outlier = OutlierState::new(4);
        // All active — should return valid index
        for _ in 0..10 {
            let idx = pick_worker_skip_ejected(4, &outlier);
            assert!(idx < 4, "index {} out of range", idx);
        }
    }

    #[test]
    fn test_pick_worker_skip_ejected_avoids_ejected() {
        let outlier = OutlierState::new(3);
        // Eject worker 0
        for _ in 0..3 {
            outlier.record_error(0);
        }
        assert!(outlier.is_ejected(0));

        // Should never pick ejected worker 0
        for _ in 0..100 {
            let idx = pick_worker_skip_ejected(3, &outlier);
            assert!(
                idx == 1 || idx == 2,
                "should skip ejected worker 0, got {}",
                idx
            );
        }
    }

    #[test]
    fn test_pick_worker_skip_ejected_single_worker() {
        let outlier = OutlierState::new(1);
        // Single worker always returns 0
        assert_eq!(pick_worker_skip_ejected(1, &outlier), 0);

        // Even if ejected
        outlier.record_error(0);
        assert_eq!(pick_worker_skip_ejected(1, &outlier), 0);
    }

    #[test]
    fn test_pick_worker_skip_ejected_all_ejected_fallback() {
        let outlier = OutlierState::new(2);
        // Eject worker 0 (max 50% of 2 = 1 ejection allowed)
        for _ in 0..3 {
            outlier.record_error(0);
        }
        // Worker 1 still active, should pick it
        for _ in 0..20 {
            assert_eq!(pick_worker_skip_ejected(2, &outlier), 1);
        }
    }

    // ===== route table tests =====

    fn decl(route: &str, methods: &[&str]) -> RouteDecl {
        RouteDecl {
            route: route.to_string(),
            methods: methods.iter().map(|method| method.to_string()).collect(),
        }
    }

    #[test]
    fn warmup_route_method_uses_the_declared_get() {
        let decls = vec![decl("/status", &["GET"])];
        assert_eq!(select_warmup_route_method(&decls, "/status"), "GET");
    }

    #[test]
    fn warmup_route_method_prefers_post_on_multi_method_routes() {
        for methods in [&["GET", "POST"][..], &["POST", "GET"][..]] {
            let decls = vec![decl("/form", methods)];
            assert_eq!(
                select_warmup_route_method(&decls, "/form"),
                "POST",
                "POST must win for {methods:?}"
            );
        }
    }

    #[test]
    fn warmup_route_method_falls_back_to_first_declaration() {
        let decls = vec![decl("/put", &["PUT"])];
        assert_eq!(select_warmup_route_method(&decls, "/put"), "PUT");
    }

    #[test]
    fn warmup_route_method_defaults_to_post_for_undeclared_paths() {
        let decls = vec![decl("/status", &["GET"])];
        assert_eq!(select_warmup_route_method(&decls, "/no_such_route"), "POST");
        assert_eq!(select_warmup_route_method(&[], "/status"), "POST");
    }

    #[tokio::test]
    async fn test_route_table_upsert_get_clear_and_reserved_skip() {
        let registry = Arc::new(ModelRegistry::new());
        let inference_queue = Arc::new(InferenceQueue::new());
        let wm = WorkerManager::new(
            registry,
            std::path::PathBuf::new(),
            inference_queue,
            "info".to_string(),
            Arc::new(CallbackRunner::new()),
        );

        let routes = vec![
            RouteDecl {
                route: "/status".to_string(),
                methods: vec!["GET".to_string()],
            },
            // reserved leaf → skipped at ingest
            RouteDecl {
                route: "/infer".to_string(),
                methods: vec!["POST".to_string()],
            },
        ];
        wm.upsert_routes("m", "1", routes).await;

        let got = wm.get_routes("m", "1").await;
        assert_eq!(got.len(), 1, "reserved leaf must be skipped");
        assert_eq!(got[0].route, "/status");
        // version isolation
        assert!(wm.get_routes("m", "2").await.is_empty());

        // clear on unload removes them
        wm.clear_routes("m", "1").await;
        assert!(wm.get_routes("m", "1").await.is_empty());
    }

    // ===== pick_streaming_worker (hint consumption) =====

    use std::collections::HashMap;
    use std::time::Duration;

    fn hint_meta(headers: &[(&str, &str)], sequence_id: Option<&str>) -> pb::RequestMeta {
        let mut h = HashMap::new();
        for (k, v) in headers {
            h.insert((*k).to_string(), (*v).to_string());
        }
        pb::RequestMeta {
            headers: h,
            sequence_id: sequence_id.map(|s| s.to_string()),
            ..Default::default()
        }
    }

    /// Drive `record_error` until `idx` is ejected (threshold-agnostic).
    fn force_eject(outlier: &OutlierState, idx: usize) {
        for _ in 0..1000 {
            outlier.record_error(idx);
            if outlier.is_ejected(idx) {
                return;
            }
        }
        panic!("worker {idx} did not eject within 1000 errors");
    }

    #[test]
    fn pick_respects_valid_direct_pin() {
        let outlier = OutlierState::new(2);
        let reg = SequenceRegistry::new(Duration::from_secs(60), 16);
        let meta = hint_meta(&[("x-lite-worker-id", "1")], None);
        let w = pick_streaming_worker(&meta, 2, Some(&outlier), &reg, "m", "1").unwrap();
        assert_eq!(w, 1, "a valid in-range pin connects directly");
    }

    #[test]
    fn pick_rejects_direct_pin_out_of_range() {
        let outlier = OutlierState::new(2);
        let reg = SequenceRegistry::new(Duration::from_secs(60), 16);
        let meta = hint_meta(&[("x-lite-worker-id", "5")], None);
        let err = pick_streaming_worker(&meta, 2, Some(&outlier), &reg, "m", "1").unwrap_err();
        match err {
            PickError::InvalidPin { detail: msg } => assert!(
                msg.contains("out of range"),
                "expected out-of-range error, got: {msg}"
            ),
            other => panic!("expected InvalidPin, got {other:?}"),
        }
    }

    #[test]
    fn pick_rejects_direct_pin_to_ejected_worker() {
        let outlier = OutlierState::new(2);
        force_eject(&outlier, 1);
        let reg = SequenceRegistry::new(Duration::from_secs(60), 16);
        let meta = hint_meta(&[("x-lite-worker-id", "1")], None);
        let err = pick_streaming_worker(&meta, 2, Some(&outlier), &reg, "m", "1").unwrap_err();
        match err {
            PickError::InvalidPin { detail: msg } => assert!(
                msg.contains("ejected"),
                "expected ejected error, got: {msg}"
            ),
            other => panic!("expected InvalidPin, got {other:?}"),
        }
    }

    #[test]
    fn pick_affinity_key_is_deterministic() {
        let outlier = OutlierState::new(4);
        let reg = SequenceRegistry::new(Duration::from_secs(60), 16);
        let a = hint_meta(&[("x-lite-affinity-key", "tenant-42")], None);
        let b = hint_meta(&[("x-lite-affinity-key", "tenant-42")], None);
        let wa = pick_streaming_worker(&a, 4, Some(&outlier), &reg, "m", "1").unwrap();
        let wb = pick_streaming_worker(&b, 4, Some(&outlier), &reg, "m", "1").unwrap();
        assert_eq!(wa, wb, "same affinity_key must route to the same worker");
    }

    #[test]
    fn pick_sequence_stickiness_wins_over_affinity_key() {
        let outlier = OutlierState::new(4);
        let reg = SequenceRegistry::new(Duration::from_secs(60), 16);
        // Pre-record: sequence "seq-1" is sticky to worker 2.
        reg.record("seq-1", "m", "1", 2);
        // Request carries BOTH a sequence_id and an affinity_key: stickiness
        // (worker 2) must win over the affinity rendezvous hash.
        let meta = hint_meta(&[("x-lite-affinity-key", "tenant-42")], Some("seq-1"));
        let w = pick_streaming_worker(&meta, 4, Some(&outlier), &reg, "m", "1").unwrap();
        assert_eq!(w, 2, "sequence_id stickiness must win over affinity_key");
    }

    #[test]
    fn pick_records_sequence_stickiness_for_future_calls() {
        let outlier = OutlierState::new(2);
        let reg = SequenceRegistry::new(Duration::from_secs(60), 16);
        // No prior mapping; a sequence_id request must record its chosen worker.
        let meta = hint_meta(&[], Some("seq-rec"));
        let w = pick_streaming_worker(&meta, 2, Some(&outlier), &reg, "m", "1").unwrap();
        assert_eq!(
            reg.lookup("seq-rec", "m", "1"),
            Some(w),
            "chosen worker must be recorded"
        );
    }

    // ===== Circuit breaker: streaming picks own the dispatch claim =====

    /// Threshold 1, 200ms base backoff — the shortest real-sleep config the
    /// circuit tests use.
    fn short_breaker_cfg() -> crate::inference_queue::EjectionConfig {
        crate::inference_queue::EjectionConfig {
            error_threshold: 1,
            timeout: Duration::from_millis(200),
            max_timeout: Duration::from_millis(2_000),
            ..Default::default()
        }
    }

    /// The final streaming selection claims the half-open probe: the first
    /// pick wins it and a concurrent pick is refused instead of piling a
    /// second probe onto the recovering worker.
    #[test]
    fn pick_streaming_worker_claims_the_half_open_probe() {
        let outlier = OutlierState::with_config(1, &short_breaker_cfg());
        force_eject(&outlier, 0);
        std::thread::sleep(Duration::from_millis(300));
        let reg = SequenceRegistry::new(Duration::from_secs(60), 16);
        let meta = hint_meta(&[], None);

        assert_eq!(
            pick_streaming_worker(&meta, 1, Some(&outlier), &reg, "m", "1").unwrap(),
            0,
            "the backoff-elapsed slot is claimable"
        );
        let err = pick_streaming_worker(&meta, 1, Some(&outlier), &reg, "m", "1")
            .expect_err("the in-flight probe must refuse a second stream");
        assert!(
            matches!(err, PickError::WorkerRecycling { .. }),
            "all slots blocked is transient, got {err:?}"
        );
    }

    /// A losing claim falls back to another worker rather than sending a
    /// second probe to the recovering one.
    #[test]
    fn pick_streaming_worker_falls_back_when_probe_claim_lost() {
        let outlier = OutlierState::with_config(2, &short_breaker_cfg());
        force_eject(&outlier, 0);
        std::thread::sleep(Duration::from_millis(300));
        let reg = SequenceRegistry::new(Duration::from_secs(60), 16);
        // Stickiness prefers the recovering worker 0.
        reg.record("seq-probe", "m", "1", 0);
        let meta = hint_meta(&[], Some("seq-probe"));

        assert_eq!(
            pick_streaming_worker(&meta, 2, Some(&outlier), &reg, "m", "1").unwrap(),
            0,
            "the preferred worker wins the probe"
        );
        assert_eq!(
            pick_streaming_worker(&meta, 2, Some(&outlier), &reg, "m", "1").unwrap(),
            1,
            "a lost probe claim must fall back to the healthy worker"
        );
        assert_eq!(
            reg.lookup("seq-probe", "m", "1"),
            Some(1),
            "the fallback pick re-records stickiness"
        );
    }

    /// A direct pin validates purely, then claims at the final decision. A
    /// pin whose probe is already in flight is transient — the same request
    /// succeeds after the probe resolves — so it must map to the retryable
    /// variant, never `InvalidPin`.
    #[test]
    fn pick_streaming_worker_pin_claims_and_then_refuses_second_probe() {
        let outlier = OutlierState::with_config(1, &short_breaker_cfg());
        force_eject(&outlier, 0);
        std::thread::sleep(Duration::from_millis(300));
        let reg = SequenceRegistry::new(Duration::from_secs(60), 16);
        let meta = hint_meta(&[("x-lite-worker-id", "0")], None);

        assert_eq!(
            pick_streaming_worker(&meta, 1, Some(&outlier), &reg, "m", "1").unwrap(),
            0
        );
        let err = pick_streaming_worker(&meta, 1, Some(&outlier), &reg, "m", "1")
            .expect_err("a pinned worker with a probe in flight is temporarily unavailable");
        match err {
            PickError::WorkerRecycling { detail } => assert!(
                detail.contains("probe in flight"),
                "the retryable error must name the transient cause: {detail}"
            ),
            other => panic!("expected WorkerRecycling (retryable), got {other:?}"),
        }
    }

    // ===== Sequence-id recording edge cases =====

    /// Data dimension: the streaming direct path must not treat the proto3
    /// zero value `Some("")` as a real sequence either. Today `record("", ...)`
    /// creates an empty-string registry entry, grouping all clients that
    /// explicitly clear the field onto one worker (the HTTP side drops an
    /// empty x-sequence-id, so it does not have this problem).
    #[test]
    fn test_audit_data_empty_sequence_id_not_recorded_by_streaming_pick() {
        let outlier = OutlierState::new(2);
        let reg = SequenceRegistry::new(Duration::from_secs(60), 16);
        let meta = hint_meta(&[], Some("")); // proto3 zero value, explicitly set
        let _ = pick_streaming_worker(&meta, 2, Some(&outlier), &reg, "m", "1").unwrap();
        assert!(
            reg.is_empty(),
            "empty sequence_id must be treated as absent — no registry entry may be created"
        );
    }

    // ===== Rolling-recycle routing gates =====
    // A slot claimed for rolling recycle is draining/stopping; routing a new
    // stream onto it gets the stream killed moments after open. The queue path
    // already skips recycling slots — streaming picks must too.

    /// OutlierState whose recycle-ticket cap allows claiming every slot.
    fn recycling_outlier(num_workers: usize) -> OutlierState {
        OutlierState::with_config(
            num_workers,
            &crate::inference_queue::EjectionConfig {
                recycle_max_percent: 100,
                ..Default::default()
            },
        )
    }

    #[test]
    fn should_skip_recycling_worker_in_skip_ejected_pick() {
        let outlier = recycling_outlier(3);
        assert!(outlier.claim_recycle(0));
        for _ in 0..100 {
            let idx = pick_worker_skip_ejected(3, &outlier);
            assert_ne!(
                idx, 0,
                "a recycling worker must never be picked while a serving one exists"
            );
        }
    }

    #[test]
    fn should_fall_back_to_random_when_all_workers_recycling() {
        let outlier = recycling_outlier(2);
        assert!(outlier.claim_recycle(0));
        assert!(outlier.claim_recycle(1));
        for _ in 0..20 {
            assert!(
                pick_worker_skip_ejected(2, &outlier) < 2,
                "all recycling: fall back to any in-range worker (ejected-fallback parity)"
            );
        }
    }

    #[test]
    fn should_reject_direct_pin_to_recycling_worker_as_retryable() {
        let outlier = recycling_outlier(2);
        assert!(outlier.claim_recycle(1));
        let reg = SequenceRegistry::new(Duration::from_secs(60), 16);
        let meta = hint_meta(&[("x-lite-worker-id", "1")], None);
        let err = pick_streaming_worker(&meta, 2, Some(&outlier), &reg, "m", "1").unwrap_err();
        match err {
            PickError::WorkerRecycling { detail: msg } => assert!(
                msg.contains("x-lite-worker-id"),
                "the error must name the rejected pin: {msg}"
            ),
            other => panic!("expected WorkerRecycling (retryable), got {other:?}"),
        }
    }

    #[test]
    fn should_fall_through_when_sticky_sequence_worker_is_recycling() {
        let outlier = recycling_outlier(2);
        let reg = SequenceRegistry::new(Duration::from_secs(60), 16);
        let meta = hint_meta(&[], Some("seq-sticky"));
        let first = pick_streaming_worker(&meta, 2, Some(&outlier), &reg, "m", "1").unwrap();
        assert!(outlier.claim_recycle(first));
        let second = pick_streaming_worker(&meta, 2, Some(&outlier), &reg, "m", "1").unwrap();
        assert_ne!(
            second, first,
            "stickiness must not pin a new stream onto a recycling worker"
        );
        assert_eq!(
            reg.lookup("seq-sticky", "m", "1"),
            Some(second),
            "the replacement pick must re-record the sticky mapping"
        );
    }

    #[test]
    fn should_avoid_recycling_worker_in_streaming_fallback_pick() {
        let outlier = recycling_outlier(2);
        assert!(outlier.claim_recycle(0));
        let reg = SequenceRegistry::new(Duration::from_secs(60), 16);
        let meta = hint_meta(&[], None);
        for _ in 0..100 {
            let w = pick_streaming_worker(&meta, 2, Some(&outlier), &reg, "m", "1").unwrap();
            assert_eq!(w, 1, "fallback pick must avoid the recycling worker");
        }
    }

    /// The Display text feeds gRPC Status messages and log details — pin
    /// every variant byte-for-byte.
    #[test]
    fn pick_error_display_text_is_stable() {
        assert_eq!(
            PickError::InvalidPin {
                detail: "pin 3 out of range".to_string()
            }
            .to_string(),
            "invalid direct worker pin: pin 3 out of range"
        );
        assert_eq!(
            PickError::NoLiveWorkers {
                detail: "all workers for m 1 have exited".to_string()
            }
            .to_string(),
            "all workers for m 1 have exited"
        );
        assert_eq!(
            PickError::WorkerRecycling {
                detail: "pin 0 is rolling-recycling".to_string()
            }
            .to_string(),
            "pin 0 is rolling-recycling"
        );
    }

    /// PickError is a leaf error: no variant carries an underlying cause.
    #[test]
    fn pick_error_has_no_source() {
        use std::error::Error;
        for err in [
            PickError::InvalidPin {
                detail: "d".to_string(),
            },
            PickError::NoLiveWorkers {
                detail: "d".to_string(),
            },
            PickError::WorkerRecycling {
                detail: "d".to_string(),
            },
        ] {
            assert!(err.source().is_none(), "{err:?}");
        }
    }
}
