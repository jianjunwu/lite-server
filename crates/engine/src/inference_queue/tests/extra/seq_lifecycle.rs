//! Terminal worker responses drive the lifecycle reservation exactly once.

use super::super::extra::{test_dispatch, BatchResponseTransport};
use super::super::*;
use crate::sequence_lifecycle::{SequenceLifecycleError, SequenceRequest};

fn boundary_item(
    dispatch: &BatchDispatch,
    uid: &str,
    start: bool,
    end: bool,
) -> (QueueItem, oneshot::Receiver<pb::Response>) {
    let (mut item, rx) = hint_item_rx(
        uid,
        Arc::new(pb::RequestMeta {
            sequence_id: Some("seq-terminal".to_string()),
            sequence_start: Some(start),
            sequence_end: Some(end),
            ..Default::default()
        }),
    );
    let reservation = dispatch
        .sequence_registry
        .lifecycle()
        .admit(&SequenceRequest {
            model: &dispatch.model_name,
            version: &dispatch.version,
            sequence_id: Some("seq-terminal"),
            start,
            end,
        })
        .expect("boundary admission")
        .expect("boundary reservation");
    item.sequence_reservation = Some(reservation);
    (item, rx)
}

#[tokio::test]
async fn unary_success_commits_start_and_end() {
    let transport = Arc::new(BatchResponseTransport::default());
    let dispatch = Arc::new(test_dispatch(vec![transport], "seq_terminal"));
    let inflight = mk_inflight(&[0]);

    let (start, start_rx) = boundary_item(&dispatch, "start", true, false);
    send_batch_with_retry(
        vec![start],
        &dispatch,
        &inflight,
        Duration::from_secs(30),
        0,
    )
    .await;
    start_rx.await.expect("start response");
    assert_eq!(
        dispatch
            .sequence_registry
            .lifecycle()
            .admit(&SequenceRequest {
                model: "seq_terminal",
                version: "1",
                sequence_id: Some("seq-terminal"),
                start: true,
                end: false,
            })
            .err(),
        Some(SequenceLifecycleError::SequenceAlreadyOpen),
        "the successful single response must commit the start"
    );

    let (end, end_rx) = boundary_item(&dispatch, "end", false, true);
    send_batch_with_retry(vec![end], &dispatch, &inflight, Duration::from_secs(30), 0).await;
    end_rx.await.expect("end response");
    assert_eq!(
        dispatch
            .sequence_registry
            .lifecycle()
            .admit(&SequenceRequest {
                model: "seq_terminal",
                version: "1",
                sequence_id: Some("seq-terminal"),
                start: false,
                end: false,
            })
            .err(),
        Some(SequenceLifecycleError::SequenceClosed),
        "the successful single response must commit the end"
    );
}
