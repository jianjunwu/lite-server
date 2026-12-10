//! Sequence lifecycle state machine (start / middle / end) for client-declared
//! request sequences.
//!
//! [`SequenceLifecycle`] tracks, per `(model, version, sequence_id)`, whether a
//! client-declared sequence is being started, is open, is being closed, or is
//! closed. Admission hands out an RAII [`SequenceReservation`] for transitions
//! that must survive a worker retry: the reservation commits the terminal
//! state on [`SequenceReservation::success`] and rolls the entry back if it is
//! dropped first, so a failed attempt never strands a sequence in a
//! half-transitioned state.
//!
//! The map is deliberately independent of the affinity map in
//! [`crate::sequence`]: affinity is a best-effort routing hint keyed by
//! `sequence_id` alone, while lifecycle is a correctness contract keyed by the
//! full `(model, version, sequence_id)` triple so the same id under a
//! different model or version never interferes. A mutex held only for the
//! duration of a map operation (never across `.await`) keeps the state machine
//! simple and the critical sections short; poisoning is tolerated by taking
//! the inner map back, because a request path must never panic over registry
//! bookkeeping.

use std::collections::HashMap;
use std::error::Error;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// Lifecycle states for one `(model, version, sequence_id)` triple.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum State {
    /// A start reservation is in flight; no request may touch the id.
    Starting,
    /// The sequence is established; plain requests refresh it, end closes it.
    Open,
    /// A close reservation is in flight; no request may touch the id.
    Closing,
    /// The sequence finished; the id is reserved until TTL expiry so a fresh
    /// sequence cannot silently reuse it while clients may still be draining.
    Closed,
}

impl State {
    /// In-flight states are owned by a reservation and never expire while it
    /// is alive; the reservation itself decides the outcome.
    fn in_flight(self) -> bool {
        matches!(self, State::Starting | State::Closing)
    }
}

/// Composite lifecycle key: the same `sequence_id` is a different sequence
/// under a different model or version.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct Key {
    model: Arc<str>,
    version: Arc<str>,
    sequence_id: Arc<str>,
}

struct Entry {
    state: State,
    /// Token identifying the reservation that currently owns the entry, so a
    /// stale or duplicated reservation can never commit or roll back someone
    /// else's transition.
    generation: u64,
    last_used: Instant,
}

/// What a reservation finalizes (on success) or undoes (on drop).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ReservationKind {
    /// Unknown id + start: commit to `Open`, roll back to removal.
    Start,
    /// Unknown id + start+end: commit to `Closed`, roll back to removal.
    StartEnd,
    /// Open id + end: commit to `Closed`, roll back to `Open`.
    EndFromOpen,
}

/// Why a lifecycle admission was rejected. These are protocol-independent; a
/// transport maps them onto its own conflict representation later.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum SequenceLifecycleError {
    /// A start/end flag was set but no non-empty `sequence_id` was given.
    MissingSequenceId,
    /// End requested for an id that has no open sequence.
    SequenceNotOpen,
    /// Start requested for an id whose sequence is already open.
    SequenceAlreadyOpen,
    /// The id has a start or end reservation in flight.
    SequenceInProgress,
    /// The id's sequence is closed and its TTL has not elapsed.
    SequenceClosed,
    /// The lifecycle map is at capacity with live entries.
    AtCapacity,
}

impl fmt::Display for SequenceLifecycleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let msg = match self {
            Self::MissingSequenceId => "sequence_id is required when start or end is set",
            Self::SequenceNotOpen => "no open sequence for this sequence_id",
            Self::SequenceAlreadyOpen => "sequence is already open for this sequence_id",
            Self::SequenceInProgress => {
                "a start or end is already in progress for this sequence_id"
            }
            Self::SequenceClosed => "sequence is closed for this sequence_id",
            Self::AtCapacity => "sequence lifecycle capacity reached",
        };
        f.write_str(msg)
    }
}

impl Error for SequenceLifecycleError {}

/// One admission attempt. Absent/false flags make a plain request, which is
/// admitted without touching lifecycle state unless the id is already tracked.
pub struct SequenceRequest<'a> {
    pub model: &'a str,
    pub version: &'a str,
    pub sequence_id: Option<&'a str>,
    pub start: bool,
    pub end: bool,
}

/// RAII admission reservation. Exactly one of two things happens: the caller
/// consumes it with [`SequenceReservation::success`] to commit the terminal
/// state, or it is dropped and the transition rolls back. A worker retry
/// holds the same reservation across attempts, so no attempt boundary can
/// leak a half-applied transition.
pub struct SequenceReservation {
    lifecycle: Arc<SequenceLifecycle>,
    key: Key,
    generation: u64,
    kind: ReservationKind,
    done: bool,
}

impl SequenceReservation {
    /// Commit the transition. Consuming `self` guarantees exactly-once even
    /// if a caller tries to report success twice.
    pub fn success(mut self) {
        self.done = true;
        self.lifecycle.commit(&self.key, self.generation, self.kind);
    }
}

impl Drop for SequenceReservation {
    fn drop(&mut self) {
        if !self.done {
            self.lifecycle
                .rollback(&self.key, self.generation, self.kind);
        }
    }
}

/// Protocol-independent sequence lifecycle registry.
pub struct SequenceLifecycle {
    map: Mutex<HashMap<Key, Entry>>,
    ttl: Duration,
    max_entries: usize,
    next_generation: AtomicU64,
}

impl SequenceLifecycle {
    pub fn new(ttl: Duration, max_entries: usize) -> Self {
        Self {
            map: Mutex::new(HashMap::new()),
            ttl,
            max_entries: max_entries.max(1),
            next_generation: AtomicU64::new(1),
        }
    }

    /// Admit a request. Returns `Ok(None)` for a plain request that needs no
    /// lifecycle transition, and `Ok(Some(reservation))` when the caller must
    /// report the outcome through the reservation.
    ///
    /// # Errors
    ///
    /// - [`SequenceLifecycleError::MissingSequenceId`]: a start/end flag is set
    ///   but the `sequence_id` is absent or empty.
    /// - [`SequenceLifecycleError::SequenceNotOpen`]: end requested for an id
    ///   with no open (or expired) sequence.
    /// - [`SequenceLifecycleError::SequenceAlreadyOpen`]: start requested for
    ///   an id whose sequence is already open.
    /// - [`SequenceLifecycleError::SequenceInProgress`]: the id has a start or
    ///   end reservation in flight; includes plain requests carrying that id.
    /// - [`SequenceLifecycleError::SequenceClosed`]: the id's sequence is
    ///   closed and its TTL has not elapsed.
    /// - [`SequenceLifecycleError::AtCapacity`]: the lifecycle map is full of
    ///   live entries; never returned for plain requests, which are untracked.
    pub fn admit(
        self: &Arc<Self>,
        req: &SequenceRequest<'_>,
    ) -> Result<Option<SequenceReservation>, SequenceLifecycleError> {
        if !req.start && !req.end {
            return self.admit_plain(req);
        }
        let sequence_id = crate::sequence::normalize_sequence_id(req.sequence_id)
            .ok_or(SequenceLifecycleError::MissingSequenceId)?;
        let key = Key {
            model: req.model.into(),
            version: req.version.into(),
            sequence_id: sequence_id.into(),
        };
        let mut map = self.lock();
        // Expired open/closed entries are dead weight and may free capacity
        // for the new lifecycle entry about to be inserted.
        Self::purge_expired(&mut map, self.ttl);
        match map.get(&key) {
            None => {
                if req.end && !req.start {
                    return Err(SequenceLifecycleError::SequenceNotOpen);
                }
                // Live entries are never evicted; capacity only yields to TTL
                // expiry, so a closed id survives until its TTL even under
                // pressure. Plain unknown traffic is untracked and unaffected.
                if map.len() >= self.max_entries {
                    return Err(SequenceLifecycleError::AtCapacity);
                }
                let generation = self.fresh_generation();
                let (state, kind) = if req.start && req.end {
                    (State::Closing, ReservationKind::StartEnd)
                } else {
                    (State::Starting, ReservationKind::Start)
                };
                map.insert(
                    key.clone(),
                    Entry {
                        state,
                        generation,
                        last_used: Instant::now(),
                    },
                );
                Ok(Some(SequenceReservation {
                    lifecycle: Arc::clone(self),
                    key,
                    generation,
                    kind,
                    done: false,
                }))
            }
            Some(entry) => match entry.state {
                State::Starting | State::Closing => Err(SequenceLifecycleError::SequenceInProgress),
                State::Open => {
                    if req.start {
                        return Err(SequenceLifecycleError::SequenceAlreadyOpen);
                    }
                    let generation = self.fresh_generation();
                    // The entry was read above and this lock has been held
                    // since, but a request path must never panic, so a
                    // vanished entry degrades to a conflict instead.
                    let Some(entry) = map.get_mut(&key) else {
                        return Err(SequenceLifecycleError::SequenceNotOpen);
                    };
                    entry.state = State::Closing;
                    entry.generation = generation;
                    entry.last_used = Instant::now();
                    Ok(Some(SequenceReservation {
                        lifecycle: Arc::clone(self),
                        key,
                        generation,
                        kind: ReservationKind::EndFromOpen,
                        done: false,
                    }))
                }
                State::Closed => Err(SequenceLifecycleError::SequenceClosed),
            },
        }
    }

    /// A plain request admits without a reservation. A tracked id still has
    /// to be consulted: touching it refreshes an open sequence, and an id
    /// with a reservation in flight or a live closed sequence must not be
    /// silently served as if untracked.
    fn admit_plain(
        &self,
        req: &SequenceRequest<'_>,
    ) -> Result<Option<SequenceReservation>, SequenceLifecycleError> {
        let Some(sequence_id) = crate::sequence::normalize_sequence_id(req.sequence_id) else {
            return Ok(None);
        };
        let key = Key {
            model: req.model.into(),
            version: req.version.into(),
            sequence_id: sequence_id.into(),
        };
        let mut map = self.lock();
        let expired = map
            .get(&key)
            .is_some_and(|e| !e.state.in_flight() && e.last_used.elapsed() > self.ttl);
        if expired {
            map.remove(&key);
            return Ok(None);
        }
        match map.get_mut(&key) {
            None => Ok(None),
            Some(entry) => match entry.state {
                State::Open => {
                    entry.last_used = Instant::now();
                    Ok(None)
                }
                State::Starting | State::Closing => Err(SequenceLifecycleError::SequenceInProgress),
                State::Closed => Err(SequenceLifecycleError::SequenceClosed),
            },
        }
    }

    /// Background/lazy expiry: drop open/closed entries past their TTL.
    /// In-flight entries belong to a live reservation and are never reaped
    /// here; their owner decides the outcome.
    pub fn cleanup(&self) -> usize {
        let mut map = self.lock();
        Self::purge_expired(&mut map, self.ttl)
    }

    fn commit(&self, key: &Key, generation: u64, kind: ReservationKind) {
        let mut map = self.lock();
        let Some(entry) = map.get_mut(key) else {
            return;
        };
        if entry.generation != generation {
            return;
        }
        entry.state = match kind {
            ReservationKind::Start => State::Open,
            ReservationKind::StartEnd | ReservationKind::EndFromOpen => State::Closed,
        };
        entry.last_used = Instant::now();
    }

    fn rollback(&self, key: &Key, generation: u64, kind: ReservationKind) {
        let mut map = self.lock();
        let Some(entry) = map.get(key) else {
            return;
        };
        if entry.generation != generation {
            return;
        }
        match kind {
            // The sequence never became observable; forget it entirely.
            ReservationKind::Start | ReservationKind::StartEnd => {
                map.remove(key);
            }
            // The sequence was open before the close attempt; restore it so
            // the client can retry the end. The failed attempt still counts
            // as activity. A vanished entry cannot happen while the lock is
            // held, but rollback is also a drop path, so stay panic-free.
            ReservationKind::EndFromOpen => {
                if let Some(entry) = map.get_mut(key) {
                    entry.state = State::Open;
                    entry.last_used = Instant::now();
                }
            }
        }
    }

    fn purge_expired(map: &mut HashMap<Key, Entry>, ttl: Duration) -> usize {
        let now = Instant::now();
        let before = map.len();
        map.retain(|_, e| e.state.in_flight() || now.duration_since(e.last_used) < ttl);
        before - map.len()
    }

    fn fresh_generation(&self) -> u64 {
        self.next_generation.fetch_add(1, Ordering::Relaxed)
    }

    /// Poisoning tolerance: the map is self-consistent after each short
    /// critical section, so taking it back is always safe and a panicking
    /// request thread must not take the registry down with it.
    fn lock(&self) -> MutexGuard<'_, HashMap<Key, Entry>> {
        self.map.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn len(&self) -> usize {
        self.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    const LONG_TTL: Duration = Duration::from_secs(3600);

    fn req<'a>(
        model: &'a str,
        version: &'a str,
        sequence_id: Option<&'a str>,
        start: bool,
        end: bool,
    ) -> SequenceRequest<'a> {
        SequenceRequest {
            model,
            version,
            sequence_id,
            start,
            end,
        }
    }

    fn lifecycle(ttl: Duration, max_entries: usize) -> Arc<SequenceLifecycle> {
        Arc::new(SequenceLifecycle::new(ttl, max_entries))
    }

    #[test]
    fn successful_start_middle_end() {
        let lc = lifecycle(LONG_TTL, 8);
        let start = lc
            .admit(&req("m", "v1", Some("s1"), true, false))
            .unwrap()
            .expect("start reservation");
        assert_eq!(lc.len(), 1);
        start.success();
        // Plain requests on an open sequence admit without a reservation and
        // keep it alive.
        assert!(lc
            .admit(&req("m", "v1", Some("s1"), false, false))
            .unwrap()
            .is_none());
        let end = lc
            .admit(&req("m", "v1", Some("s1"), false, true))
            .unwrap()
            .expect("end reservation");
        end.success();
        assert_eq!(lc.len(), 1);
        // Closed within TTL: any further request is a conflict.
        assert_eq!(
            lc.admit(&req("m", "v1", Some("s1"), true, false)).err(),
            Some(SequenceLifecycleError::SequenceClosed)
        );
        assert_eq!(
            lc.admit(&req("m", "v1", Some("s1"), false, false)).err(),
            Some(SequenceLifecycleError::SequenceClosed)
        );
    }

    #[test]
    fn duplicate_start_is_rejected() {
        let lc = lifecycle(LONG_TTL, 8);
        let first = lc
            .admit(&req("m", "v1", Some("s1"), true, false))
            .unwrap()
            .expect("start reservation");
        // While the first start is in flight, another start sees the
        // in-flight reservation, not "already open".
        assert_eq!(
            lc.admit(&req("m", "v1", Some("s1"), true, false)).err(),
            Some(SequenceLifecycleError::SequenceInProgress)
        );
        first.success();
        assert_eq!(
            lc.admit(&req("m", "v1", Some("s1"), true, false)).err(),
            Some(SequenceLifecycleError::SequenceAlreadyOpen)
        );
        // start+end on an open sequence is still a duplicate start.
        assert_eq!(
            lc.admit(&req("m", "v1", Some("s1"), true, true)).err(),
            Some(SequenceLifecycleError::SequenceAlreadyOpen)
        );
    }

    #[test]
    fn end_unknown_sequence_is_a_conflict() {
        let lc = lifecycle(LONG_TTL, 8);
        assert_eq!(
            lc.admit(&req("m", "v1", Some("s1"), false, true)).err(),
            Some(SequenceLifecycleError::SequenceNotOpen)
        );
        assert!(lc.is_empty());
    }

    #[test]
    fn plain_request_after_end_is_rejected() {
        let lc = lifecycle(LONG_TTL, 8);
        lc.admit(&req("m", "v1", Some("s1"), true, false))
            .unwrap()
            .expect("start reservation")
            .success();
        lc.admit(&req("m", "v1", Some("s1"), false, true))
            .unwrap()
            .expect("end reservation")
            .success();
        assert_eq!(
            lc.admit(&req("m", "v1", Some("s1"), false, false)).err(),
            Some(SequenceLifecycleError::SequenceClosed)
        );
    }

    #[test]
    fn start_after_closed_is_rejected() {
        let lc = lifecycle(LONG_TTL, 8);
        lc.admit(&req("m", "v1", Some("s1"), true, true))
            .unwrap()
            .expect("start+end reservation")
            .success();
        assert_eq!(
            lc.admit(&req("m", "v1", Some("s1"), true, false)).err(),
            Some(SequenceLifecycleError::SequenceClosed)
        );
        assert_eq!(
            lc.admit(&req("m", "v1", Some("s1"), false, true)).err(),
            Some(SequenceLifecycleError::SequenceClosed)
        );
    }

    #[test]
    fn start_end_on_unknown_closes_directly() {
        let lc = lifecycle(LONG_TTL, 8);
        let reservation = lc
            .admit(&req("m", "v1", Some("s1"), true, true))
            .unwrap()
            .expect("start+end reservation");
        // In flight it blocks other requests like any closing transition.
        assert_eq!(
            lc.admit(&req("m", "v1", Some("s1"), false, false)).err(),
            Some(SequenceLifecycleError::SequenceInProgress)
        );
        reservation.success();
        assert_eq!(
            lc.admit(&req("m", "v1", Some("s1"), false, false)).err(),
            Some(SequenceLifecycleError::SequenceClosed)
        );
    }

    #[test]
    fn start_failure_rolls_back_and_retries() {
        let lc = lifecycle(LONG_TTL, 8);
        {
            let _failed = lc
                .admit(&req("m", "v1", Some("s1"), true, false))
                .unwrap()
                .expect("start reservation");
            // reservation dropped without success -> entry removed
        }
        assert!(lc.is_empty());
        // A retry starts cleanly.
        lc.admit(&req("m", "v1", Some("s1"), true, false))
            .unwrap()
            .expect("retry reservation")
            .success();
        assert!(lc
            .admit(&req("m", "v1", Some("s1"), false, false))
            .unwrap()
            .is_none());
    }

    #[test]
    fn end_failure_restores_open_and_retries() {
        let lc = lifecycle(LONG_TTL, 8);
        lc.admit(&req("m", "v1", Some("s1"), true, false))
            .unwrap()
            .expect("start reservation")
            .success();
        {
            let _failed = lc
                .admit(&req("m", "v1", Some("s1"), false, true))
                .unwrap()
                .expect("end reservation");
            // dropped without success -> back to open, not closed, not gone
        }
        assert!(lc
            .admit(&req("m", "v1", Some("s1"), false, false))
            .unwrap()
            .is_none());
        lc.admit(&req("m", "v1", Some("s1"), false, true))
            .unwrap()
            .expect("retry end reservation")
            .success();
        assert_eq!(
            lc.admit(&req("m", "v1", Some("s1"), false, false)).err(),
            Some(SequenceLifecycleError::SequenceClosed)
        );
    }

    #[test]
    fn start_end_failure_forgets_the_sequence() {
        let lc = lifecycle(LONG_TTL, 8);
        {
            let _failed = lc
                .admit(&req("m", "v1", Some("s1"), true, true))
                .unwrap()
                .expect("start+end reservation");
        }
        // Nothing was ever observable, so the id is fully unknown again and
        // an end alone is still a conflict.
        assert!(lc.is_empty());
        assert_eq!(
            lc.admit(&req("m", "v1", Some("s1"), false, true)).err(),
            Some(SequenceLifecycleError::SequenceNotOpen)
        );
    }

    #[test]
    fn concurrent_starts_exactly_one_wins() {
        let lc = lifecycle(LONG_TTL, 8);
        let barrier = std::sync::Barrier::new(8);
        let outcomes: Vec<_> = thread::scope(|scope| {
            let handles: Vec<_> = (0..8)
                .map(|_| {
                    let lc = Arc::clone(&lc);
                    let barrier = &barrier;
                    scope.spawn(move || {
                        barrier.wait();
                        lc.admit(&req("m", "v1", Some("s1"), true, false))
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        let winners = outcomes.iter().filter(|r| matches!(r, Ok(Some(_)))).count();
        let in_progress = outcomes
            .iter()
            .filter(|r| matches!(r, Err(SequenceLifecycleError::SequenceInProgress)))
            .count();
        assert_eq!(winners, 1);
        assert_eq!(in_progress, 7);
        // Exactly one entry exists and it belongs to the winning reservation.
        assert_eq!(lc.len(), 1);
        for r in outcomes.into_iter().flatten().flatten() {
            r.success();
        }
        assert!(lc
            .admit(&req("m", "v1", Some("s1"), false, false))
            .unwrap()
            .is_none());
    }

    #[test]
    fn same_id_is_isolated_across_models_and_versions() {
        let lc = lifecycle(LONG_TTL, 8);
        lc.admit(&req("modelA", "v1", Some("s1"), true, false))
            .unwrap()
            .expect("modelA start")
            .success();
        // Same id under another model or version is an independent sequence.
        lc.admit(&req("modelB", "v1", Some("s1"), true, false))
            .unwrap()
            .expect("modelB start")
            .success();
        lc.admit(&req("modelA", "v2", Some("s1"), true, true))
            .unwrap()
            .expect("modelA v2 start+end")
            .success();
        assert_eq!(
            lc.admit(&req("modelA", "v1", Some("s1"), true, false))
                .err(),
            Some(SequenceLifecycleError::SequenceAlreadyOpen)
        );
        // modelB's open sequence admits plain traffic independently, and the
        // closed modelA/v2 id stays closed.
        assert!(lc
            .admit(&req("modelB", "v1", Some("s1"), false, false))
            .unwrap()
            .is_none());
        assert_eq!(
            lc.admit(&req("modelA", "v2", Some("s1"), false, false))
                .err(),
            Some(SequenceLifecycleError::SequenceClosed)
        );
    }

    #[test]
    fn ttl_expiry_permits_a_fresh_sequence() {
        let lc = lifecycle(Duration::from_millis(2), 8);
        lc.admit(&req("m", "v1", Some("s1"), true, false))
            .unwrap()
            .expect("start reservation")
            .success();
        thread::sleep(Duration::from_millis(10));
        // Expired open entry is forgotten: a new start wins and admits.
        lc.admit(&req("m", "v1", Some("s1"), true, false))
            .unwrap()
            .expect("fresh start after TTL")
            .success();
        // Cleanup sees nothing expired while the fresh entry is young.
        assert_eq!(lc.cleanup(), 0);
        thread::sleep(Duration::from_millis(10));
        assert_eq!(lc.cleanup(), 1);
        assert!(lc.is_empty());
    }

    #[test]
    fn capacity_rejects_new_lifecycle_but_never_evicts_live_entries() {
        let lc = lifecycle(LONG_TTL, 2);
        lc.admit(&req("m", "v1", Some("s1"), true, false))
            .unwrap()
            .expect("s1 start")
            .success();
        lc.admit(&req("m", "v1", Some("s2"), true, true))
            .unwrap()
            .expect("s2 start+end")
            .success();
        // At capacity with live entries: a new lifecycle transition is
        // rejected, and both existing entries survive untouched.
        assert_eq!(
            lc.admit(&req("m", "v1", Some("s3"), true, false)).err(),
            Some(SequenceLifecycleError::AtCapacity)
        );
        assert_eq!(lc.len(), 2);
        assert_eq!(
            lc.admit(&req("m", "v1", Some("s1"), true, false)).err(),
            Some(SequenceLifecycleError::SequenceAlreadyOpen)
        );
        assert_eq!(
            lc.admit(&req("m", "v1", Some("s2"), false, false)).err(),
            Some(SequenceLifecycleError::SequenceClosed)
        );
        // Plain unknown traffic is untracked and always admits.
        assert!(lc
            .admit(&req("m", "v1", Some("s3"), false, false))
            .unwrap()
            .is_none());
        assert!(lc
            .admit(&req("m", "v1", None, false, false))
            .unwrap()
            .is_none());
        assert_eq!(lc.len(), 2);
    }

    #[test]
    fn capacity_yields_to_expired_entries() {
        let lc = lifecycle(Duration::from_millis(2), 2);
        lc.admit(&req("m", "v1", Some("s1"), true, false))
            .unwrap()
            .expect("s1 start")
            .success();
        thread::sleep(Duration::from_millis(10));
        // s1 is expired, so its slot is reusable even though the map is
        // nominally at capacity.
        lc.admit(&req("m", "v1", Some("s2"), true, false))
            .unwrap()
            .expect("s2 start after s1 expiry")
            .success();
        assert_eq!(lc.len(), 1);
    }

    #[test]
    fn in_flight_entries_do_not_expire() {
        let lc = lifecycle(Duration::from_millis(2), 8);
        let start = lc
            .admit(&req("m", "v1", Some("s1"), true, false))
            .unwrap()
            .expect("start reservation");
        let end = lc
            .admit(&req("m", "v1", Some("s2"), true, true))
            .unwrap()
            .expect("start+end reservation for s2");
        thread::sleep(Duration::from_millis(10));
        // Both reservations outlived the TTL while in flight; cleanup must
        // not reap them and the commits must still land.
        assert_eq!(lc.cleanup(), 0);
        start.success();
        end.success();
        assert_eq!(lc.len(), 2);
        assert!(lc
            .admit(&req("m", "v1", Some("s1"), false, false))
            .unwrap()
            .is_none());
        assert_eq!(
            lc.admit(&req("m", "v1", Some("s2"), false, false)).err(),
            Some(SequenceLifecycleError::SequenceClosed)
        );
    }

    #[test]
    fn flag_without_id_is_missing_sequence_id() {
        let lc = lifecycle(LONG_TTL, 8);
        assert_eq!(
            lc.admit(&req("m", "v1", None, true, false)).err(),
            Some(SequenceLifecycleError::MissingSequenceId)
        );
        assert_eq!(
            lc.admit(&req("m", "v1", Some(""), false, true)).err(),
            Some(SequenceLifecycleError::MissingSequenceId)
        );
        // Empty id with no flags is an ordinary plain request.
        assert!(lc
            .admit(&req("m", "v1", Some(""), false, false))
            .unwrap()
            .is_none());
        assert!(lc.is_empty());
    }
}
