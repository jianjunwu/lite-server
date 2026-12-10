use super::{OutlierState, QueueItem};
use crate::sequence::SequenceRegistry;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Pick the worker with the lowest inflight count (least-loaded), skipping
/// slots that cannot serve a new batch.
///
/// Returns `None` when no slot is routable: every slot is dead or claimed for
/// rolling recycle (its process is draining/stopped and a replacement has not
/// come up yet). The caller must wait for the replacement rather than send
/// into the old PAIR socket, which would only time out on the transport
/// backstop. An ejected-but-alive slot is still a candidate (the circuit's
/// half-open trial semantics), and a single-worker version keeps that path.
pub(super) fn pick_worker_least_loaded(
    inflight: &[Arc<AtomicUsize>],
    outlier: &OutlierState,
    exclude: &[usize],
) -> Option<usize> {
    if inflight.is_empty() {
        return None;
    }
    if inflight.len() == 1 {
        // Single slot has no alternative. Defer only when its process is
        // going away; an ejected slot is still the only serving path and the
        // circuit lets it be retried.
        if outlier.is_dead(0) || outlier.is_recycling(0) {
            return None;
        }
        return Some(0);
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
        // A recycling slot is being drained and stopped for replacement: the
        // PAIR socket stays bound but its peer stops reading, so a send here
        // would sit until the transport backstop. Never a fallback tier —
        // deferring to the replacement always beats it.
        if outlier.is_recycling(i) {
            continue;
        }
        let load = counter.load(Ordering::Relaxed);
        // `exclude` holds workers that already failed this retry cycle —
        // soft-avoid them so a retry lands on a different worker, but keep
        // them as last-resort fallback when every worker was tried.
        let slot = if exclude.contains(&i) {
            &mut best_excluded
        } else if outlier.is_ejected(i) {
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
}

/// Load-balance thresholds for affinity fallback, mirroring SGLang
/// `--balance-abs/rel-threshold`: an affinity worker is abandoned for
/// power-of-two selection when its in-flight count exceeds the least-loaded
/// worker's by more than the absolute or relative threshold. `0` disables that
/// axis. `Copy` so it threads through the collector cheaply.
#[derive(Debug, Clone, Copy)]
pub struct BalanceConfig {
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
pub(super) struct Affinity {
    pub(super) seq: String,
    pub(super) preferred: Option<usize>,
}

/// Compute the batch's affinity hint from the `sequence_id` each item carries
/// on its `RequestMeta`. Returns `None` when no item carries a sequence_id —
/// non-affinity dispatch, which the picker then routes exactly as before.
///
/// Content affinity: items without a `sequence_id` fall back to
/// `x-lite-affinity-key` as a pure rendezvous hash key (no registry tracking,
/// preferred=None, stateless deterministic routing). When both keys are
/// present, `sequence_id` wins (it is a special case of affinity_key).
pub(super) fn batch_affinity(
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
        // Normalize the proto3 zero value to absent (see sequence::normalize_sequence_id).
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
        // Registry stickiness tracks only sequence_id (affinity_key is already
        // deterministic hash routing).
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

/// The registry-mapped worker for the item's own `sequence_id` (the proto3
/// zero value normalizes to absent). Returns `None` when the item carries no
/// `sequence_id` or the registry has no live mapping for this
/// `(model, version)` — such items never vote in the collector's
/// batch-formation conflict check. The collector keeps the open batch's
/// worker as incremental state and compares each candidate against it, so
/// the hot path costs one lookup per candidate at most.
pub(super) fn registered_sequence_worker(
    item: &QueueItem,
    reg: &SequenceRegistry,
    model: &str,
    version: &str,
) -> Option<usize> {
    let seq = crate::sequence::normalize_sequence_id(
        item.meta.as_ref().and_then(|m| m.sequence_id.as_deref()),
    )?;
    reg.lookup(seq, model, version)
}

/// Worker selection. Non-affinity (`affinity == None`) is **identical** to
/// [`pick_worker_least_loaded`] (acceptance: requests without `sequence_id`
/// route exactly as before). Affinity dispatch honors the preferred worker when
/// it is healthy and within the load thresholds; otherwise it falls back to
/// power-of-two selection (overload) or rendezvous hashing (preferred gone
/// or ejected — smooth rehash) over the live workers.
pub(super) fn pick_worker(
    inflight: &[Arc<AtomicUsize>],
    outlier: &OutlierState,
    exclude: &[usize],
    affinity: Option<Affinity>,
    balance: BalanceConfig,
) -> Option<usize> {
    let (seq, preferred) = match affinity {
        None => return pick_worker_least_loaded(inflight, outlier, exclude),
        Some(a) => (a.seq, a.preferred),
    };
    if inflight.len() <= 1 {
        return pick_worker_least_loaded(inflight, outlier, exclude);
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
                Some(w)
            }
        }
        _ => rendezvous_pick(&seq, inflight.len(), outlier, exclude)
            .or_else(|| pick_worker_least_loaded(inflight, outlier, exclude)),
    }
}

/// Is affinity worker `w` loaded enough beyond the least-loaded live worker to
/// justify abandoning stickiness? (absolute + relative thresholds.)
pub(super) fn affinity_overloaded(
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

/// Power-of-two selection: sample two distinct live workers, keep the
/// less-loaded. Falls back to least-loaded if fewer than two are live.
pub(super) fn power_of_two_pick(
    inflight: &[Arc<AtomicUsize>],
    outlier: &OutlierState,
    exclude: &[usize],
) -> Option<usize> {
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
    Some(
        if inflight[a].load(Ordering::Relaxed) <= inflight[b].load(Ordering::Relaxed) {
            a
        } else {
            b
        },
    )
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
