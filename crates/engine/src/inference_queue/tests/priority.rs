//! Priority-channel behavior tests, split out of the inline
//! `inference_queue` test module to keep the parent file under the size
//! ratchet. Included by the `priority` mod declared there.

use super::*;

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
        sequence_reservation: None,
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
