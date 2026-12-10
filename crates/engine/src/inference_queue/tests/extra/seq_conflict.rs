//! Batch-formation guard for conflicting sequence affinities.
//!
//! The registry records the worker that last actually served each
//! `sequence_id`. When the open batch and the next candidate carry registered
//! mappings to two different workers, joining them would dispatch both to a
//! single worker and overwrite one mapping in this very request, forcing a
//! migration the client did not cause. The collector must flush the open
//! batch and let the candidate start a new one. Unregistered sequences and
//! unanimous mappings never conflict, so ordinary affinity traffic still
//! batches.

use super::super::extra::{test_dispatch, BatchResponseTransport};
use super::super::*;

fn meta_with_sequence(sequence_id: &str) -> Arc<pb::RequestMeta> {
    Arc::new(pb::RequestMeta {
        sequence_id: Some(sequence_id.to_string()),
        ..Default::default()
    })
}

/// Run the real collector over two fake workers with a short batch timeout.
/// Both handles are returned so the test controls the channel lifetime.
fn spawn_seq_collector(dispatch: BatchDispatch) -> (PrioritySender, tokio::task::JoinHandle<()>) {
    let (tx, rx) = priority_channel(8);
    let collector = tokio::spawn(batch_collector(
        rx,
        BatchTunables {
            max_batch_size: 8,
            base_timeout: Duration::from_millis(30),
            adaptive: false,
            min_timeout: Duration::ZERO,
            queue_threshold: 0,
            request_timeout: Duration::from_secs(30),
            max_retries: 0,
        },
        Arc::new(dispatch),
        mk_inflight(&[0, 0]),
    ));
    (tx, collector)
}

/// seq-a is sticky on worker 0 and seq-b on worker 1. Joining them into one
/// batch would send both to a single worker and overwrite one mapping in this
/// request; the collector must flush the open batch so each request is served
/// alone by its recorded worker.
#[tokio::test]
async fn collector_splits_batch_on_conflicting_sequence_workers() {
    let t0 = Arc::new(BatchResponseTransport::default());
    let t1 = Arc::new(BatchResponseTransport::default());
    let dispatch = test_dispatch(vec![t0.clone(), t1.clone()], "seq_split");
    dispatch
        .sequence_registry
        .record("seq-a", "seq_split", "1", 0);
    dispatch
        .sequence_registry
        .record("seq-b", "seq_split", "1", 1);
    let registry = dispatch.sequence_registry.clone();
    let (tx, collector) = spawn_seq_collector(dispatch);

    let (a, ra) = hint_item_rx("seq-a-item", meta_with_sequence("seq-a"));
    let (b, rb) = hint_item_rx("seq-b-item", meta_with_sequence("seq-b"));
    tx.try_send(a, 0).unwrap();
    tx.try_send(b, 0).unwrap();

    for (rx, uid) in [(ra, "seq-a-item"), (rb, "seq-b-item")] {
        let resp = tokio::time::timeout(Duration::from_secs(5), rx)
            .await
            .expect("conflicting sequences must still be answered promptly")
            .expect("response channel must be answered");
        assert_eq!(resp.uid, uid);
    }

    // Each sequence reaches its recorded worker as a Single — a joined batch
    // would appear on exactly one transport with both items inside.
    {
        let seen0 = t0.seen.lock().unwrap();
        assert_eq!(
            seen0.len(),
            1,
            "seq-a must be served alone by worker 0, got: {seen0:?}"
        );
        assert!(
            matches!(seen0[0].payload, Some(pb::request::Payload::Single(_))),
            "seq-a must dispatch as a Single request"
        );
        assert_eq!(
            seen0[0]
                .meta
                .as_ref()
                .and_then(|m| m.sequence_id.as_deref()),
            Some("seq-a")
        );
    }
    {
        let seen1 = t1.seen.lock().unwrap();
        assert_eq!(
            seen1.len(),
            1,
            "seq-b must be served alone by worker 1, got: {seen1:?}"
        );
        assert!(
            matches!(seen1[0].payload, Some(pb::request::Payload::Single(_))),
            "seq-b must dispatch as a Single request"
        );
        assert_eq!(
            seen1[0]
                .meta
                .as_ref()
                .and_then(|m| m.sequence_id.as_deref()),
            Some("seq-b")
        );
    }

    drop(tx);
    tokio::time::timeout(Duration::from_secs(2), collector)
        .await
        .expect("collector must exit after the channel closes")
        .expect("collector must not panic");

    // Serving the requests must not migrate either sequence: the batchmate
    // must not overwrite the other sequence's recorded handler.
    assert_eq!(
        registry.lookup("seq-a", "seq_split", "1"),
        Some(0),
        "seq-a must stay on worker 0"
    );
    assert_eq!(
        registry.lookup("seq-b", "seq_split", "1"),
        Some(1),
        "seq-b must stay on worker 1"
    );
}

/// Mixed sequence traffic without registered disagreement still batches: an
/// unregistered sequence and two sequences mapped to the same worker join the
/// open batch into one request.
#[tokio::test]
async fn collector_keeps_batching_sequences_without_conflicts() {
    let t0 = Arc::new(BatchResponseTransport::default());
    let t1 = Arc::new(BatchResponseTransport::default());
    let dispatch = test_dispatch(vec![t0.clone(), t1.clone()], "seq_mix");
    dispatch
        .sequence_registry
        .record("seq-a", "seq_mix", "1", 0);
    dispatch
        .sequence_registry
        .record("seq-c", "seq_mix", "1", 0);
    let registry = dispatch.sequence_registry.clone();
    let (tx, collector) = spawn_seq_collector(dispatch);

    let (a, ra) = hint_item_rx("mix-a", meta_with_sequence("seq-a"));
    let (u, ru) = hint_item_rx("mix-u", meta_with_sequence("seq-u"));
    let (c, rc) = hint_item_rx("mix-c", meta_with_sequence("seq-c"));
    tx.try_send(a, 0).unwrap();
    tx.try_send(u, 0).unwrap();
    tx.try_send(c, 0).unwrap();

    for rx in [ra, ru, rc] {
        tokio::time::timeout(Duration::from_secs(5), rx)
            .await
            .expect("non-conflicting sequences must be answered promptly")
            .expect("response channel must be answered");
    }

    {
        let seen0 = t0.seen.lock().unwrap();
        assert_eq!(
            seen0.len(),
            1,
            "non-conflicting sequences must batch into one request, got: {seen0:?}"
        );
        let Some(pb::request::Payload::Batch(batch_req)) = &seen0[0].payload else {
            panic!("expected the three items to dispatch as one Batch");
        };
        let uids: Vec<&str> = batch_req.items.iter().map(|i| i.uid.as_str()).collect();
        assert_eq!(uids, ["mix-a", "mix-u", "mix-c"]);
    }
    assert!(
        t1.seen.lock().unwrap().is_empty(),
        "the unanimous affinity is worker 0 — worker 1 must see nothing"
    );

    drop(tx);
    tokio::time::timeout(Duration::from_secs(2), collector)
        .await
        .expect("collector must exit after the channel closes")
        .expect("collector must not panic");

    // The batch records every served sequence to its actual worker (0).
    for seq in ["seq-a", "seq-c", "seq-u"] {
        assert_eq!(
            registry.lookup(seq, "seq_mix", "1"),
            Some(0),
            "{seq} must be recorded on the worker that served the batch"
        );
    }
}

#[test]
fn registered_sequence_worker_maps_only_the_items_own_live_sequence() {
    let reg = SequenceRegistry::new(Duration::from_secs(60), 16);
    reg.record("seq-a", "m", "1", 0);
    reg.record("seq-b", "m", "1", 1);
    reg.record("seq-d", "other-model", "1", 1);

    let seq_item = |uid: &str, seq: &str| hint_item(uid, meta_with_sequence(seq));
    let check = |item: &QueueItem| registered_sequence_worker(item, &reg, "m", "1");

    // A registered sequence votes for its recorded worker.
    assert_eq!(check(&seq_item("a", "seq-a")), Some(0));
    assert_eq!(check(&seq_item("b", "seq-b")), Some(1));
    // No sequence_id, the proto3 zero value, and unregistered sequences all
    // abstain — they never flush an open batch.
    assert_eq!(check(&hint_item("p", meta_with_headers(&[]))), None);
    assert_eq!(check(&seq_item("e", "")), None);
    assert_eq!(check(&seq_item("u", "seq-u")), None);
    // A mapping registered under another (model, version) does not vote here.
    assert_eq!(check(&seq_item("d", "seq-d")), None);
}

/// Multi-item dispatch metadata: an item's own meta rides the wire only when
/// the item carries sequence identity or a lifecycle marker; every item's
/// payload is stripped exactly like a single request; the outer batch meta
/// stays first-item so workers on the old contract see no change.
#[tokio::test]
async fn batch_items_carry_only_their_own_sequence_meta() {
    let transport = Arc::new(BatchResponseTransport::default());
    let dispatch = Arc::new(test_dispatch(vec![transport.clone()], "seq_meta"));
    let inflight = mk_inflight(&[0]);

    let (a, ra) = hint_item_rx(
        "meta-a",
        Arc::new(pb::RequestMeta {
            sequence_id: Some("seq-a".to_string()),
            payload: Bytes::from_static(b"legacy-payload"),
            ..Default::default()
        }),
    );
    let (b, rb) = hint_item_rx(
        "meta-b",
        Arc::new(pb::RequestMeta {
            sequence_start: Some(true),
            sequence_end: Some(false),
            ..Default::default()
        }),
    );
    let (c, rc) = hint_item_rx("meta-c", meta_with_headers(&[]));

    send_batch_with_retry(
        vec![a, b, c],
        &dispatch,
        &inflight,
        Duration::from_secs(30),
        0,
    )
    .await;
    for (rx, uid) in [(ra, "meta-a"), (rb, "meta-b"), (rc, "meta-c")] {
        let resp = rx
            .await
            .unwrap_or_else(|_| panic!("{uid} waiter must be answered"));
        assert!(matches!(
            resp.payload,
            Some(pb::response::Payload::Single(ref s)) if s.status_code == 200
        ));
    }

    let seen = transport.seen.lock().unwrap();
    assert_eq!(seen.len(), 1, "the three items dispatch as one batch");
    let Some(pb::request::Payload::Batch(batch_req)) = &seen[0].payload else {
        panic!("expected a Batch payload");
    };
    // Outer meta: first-item compatibility, payload stripped.
    let outer = seen[0].meta.as_ref().expect("outer batch meta present");
    assert_eq!(outer.sequence_id.as_deref(), Some("seq-a"));
    assert!(
        outer.payload.is_empty(),
        "outer meta payload must be stripped"
    );

    let item_meta = |uid: &str| {
        batch_req
            .items
            .iter()
            .find(|item| item.uid == uid)
            .unwrap_or_else(|| panic!("{uid} in the batch"))
            .meta
            .clone()
    };
    let a_meta = item_meta("meta-a").expect("sequenced item carries its meta");
    assert_eq!(a_meta.sequence_id.as_deref(), Some("seq-a"));
    assert!(
        a_meta.payload.is_empty(),
        "item meta payload must be stripped like a single request"
    );
    let b_meta = item_meta("meta-b").expect("lifecycle-marked item carries its meta");
    assert_eq!(b_meta.sequence_start, Some(true));
    assert_eq!(b_meta.sequence_end, Some(false));
    assert_eq!(b_meta.sequence_id, None);
    assert!(
        item_meta("meta-c").is_none(),
        "an unsequenced item keeps meta=None (the historical batch shape)"
    );
}
