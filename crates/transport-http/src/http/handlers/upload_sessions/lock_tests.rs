/// Completed/deleted sessions must not accumulate per-session lock entries:
/// the map is swept once it crosses the prune threshold, and released keys
/// are then dropped instead of pinning every historical staging path.
#[tokio::test]
async fn test_complete_locks_stay_bounded_across_sessions() {
    let base = unique_tmp("lockprune");
    for i in 0..(COMPLETE_LOCK_PRUNE_THRESHOLD * 3) {
        drop(complete_lock(&base.join(format!("s{i}"))));
    }
    let len = complete_locks().len();
    assert!(
        len <= COMPLETE_LOCK_PRUNE_THRESHOLD * 2,
        "released session locks accumulated: {len} entries"
    );
}

/// While one request holds the per-session lock, another lookup for the same
/// session must get the SAME `Arc` (not a fresh one that could enter the
/// critical section concurrently). After release the entry is replaced.
#[tokio::test]
async fn test_complete_lock_same_arc_while_held_then_fresh_after_release() {
    let staging = unique_tmp("locksame").join("session");
    let first = complete_lock(&staging);
    let guard = first.clone().lock_owned().await;
    let while_held = complete_lock(&staging);
    assert!(
        Arc::ptr_eq(&first, &while_held),
        "a second lookup must reuse the held session lock"
    );
    let weak_before = Arc::downgrade(&first);
    drop(while_held);
    drop(first);
    drop(guard);
    assert!(
        weak_before.upgrade().is_none(),
        "the released lock must have no strong owners"
    );

    let fresh = complete_lock(&staging);
    let stored = complete_locks()
        .get(&staging)
        .and_then(|weak| weak.upgrade())
        .expect("the fresh lock must be installed in the map");
    assert!(Arc::ptr_eq(&fresh, &stored));
}

/// A sweep must never drop an entry whose lock is still held.
#[tokio::test]
async fn test_complete_lock_prune_keeps_held_entry() {
    let staging = unique_tmp("lockheld").join("session");
    let held = complete_lock(&staging);
    let guard = held.clone().lock_owned().await;
    for i in 0..(COMPLETE_LOCK_PRUNE_THRESHOLD * 2) {
        drop(complete_lock(
            &unique_tmp(&format!("lockdead{i}")).join("session"),
        ));
    }
    drop(guard);
    let again = complete_lock(&staging);
    assert!(
        Arc::ptr_eq(&held, &again),
        "a held lock must survive the prune sweep"
    );
}
