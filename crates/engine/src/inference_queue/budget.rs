use super::recycle::recycle_worker;
use super::*;

/// Attribute a served batch to the slot's rolling-recycle budget; on crossing
/// the slot's jittered threshold, claim the recycle via `claim_recycle` (a
/// dedicated flag — deliberately NOT an ejection, so the status coordinator
/// keeps the version Ready and no half-open probe races the respawn) and
/// spawn the drain+respawn. No-ops when the budget is disabled (threshold 0)
/// or no respawn channel is wired (tests). The counter re-arms only after
/// the claim is won: a refused claim (slot already recycling/ejected/dead)
/// keeps the crossed budget so the next completion retries instead of the
/// cycle being silently discarded.
pub(super) fn check_worker_budget(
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
