// Unary/batch cancellation tests: drive `RuntimeState::handle` directly so the
// registry, the dispatch arm, and the pipeline races are all exercised without
// a socket or a port. Included by the `tests` module in cancel.rs.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::Notify;
use worker_backend::backend::StageOutcome;
use worker_backend::callbacks::{Callback, CallbackFlow};
use worker_protocol::CapabilitySet;
use worker_sdk::context::{RequestContext, WorkerConfig};
use worker_sdk::error::BackendError;
use worker_sdk::metrics::MetricsHandle;
use worker_sdk::wire::{InboundRequest, WorkerResponse};

use super::super::Outcome;
use super::*;
use crate::pb::liteserver as pb;

fn test_state<B: Backend>(
    backend: B,
    callbacks: Vec<Arc<dyn Callback<B>>>,
) -> Arc<RuntimeState<B>> {
    Arc::new(RuntimeState {
        backend: Arc::new(tokio::sync::RwLock::new(backend)),
        callbacks: Arc::new(callbacks),
        metrics: MetricsHandle::default(),
        config: WorkerConfig::default(),
        streams: Mutex::new(HashMap::new()),
        inflight: Mutex::new(HashMap::new()),
        pending_commands: Mutex::new(HashMap::new()),
        opening: Mutex::new(HashMap::new()),
        cb: tokio::sync::Mutex::new(None),
        openai: None,
    })
}

fn single_request(uid: &str) -> pb::Request {
    pb::Request {
        uid: uid.to_string(),
        meta: None,
        payload: Some(pb::request::Payload::Single(pb::SingleRequest {
            data: Bytes::from_static(b"{}"),
        })),
    }
}

fn cancel_request(uid: &str) -> pb::Request {
    pb::Request {
        uid: uid.to_string(),
        meta: None,
        payload: Some(pb::request::Payload::Cancel(pb::CancelRequest {
            reason: Some("deadline".to_string()),
        })),
    }
}

fn single_of(outcome: Outcome) -> pb::SingleResponse {
    let Outcome::Reply(response) = outcome else {
        panic!("expected a reply, got Consumed/Shutdown");
    };
    let Some(pb::response::Payload::Single(single)) = response.payload else {
        panic!("expected a single response");
    };
    single
}

fn batch_of(outcome: Outcome) -> Vec<pb::BatchItemResponse> {
    let Outcome::Reply(response) = outcome else {
        panic!("expected a reply, got Consumed/Shutdown");
    };
    let Some(pb::response::Payload::Batch(batch)) = response.payload else {
        panic!("expected a batch response");
    };
    batch.items
}

fn error_code_and_message(item: &pb::BatchItemResponse) -> (String, String) {
    let body: serde_json::Value = serde_json::from_slice(&item.data).expect("error body JSON");
    (
        body["error"]["code"].as_str().unwrap_or_default().to_string(),
        body["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .to_string(),
    )
}

/// Unary backend whose first `predict` blocks forever; later predicts answer
/// immediately. `entered` fires (once) when the blocking predict starts.
struct BlockingProbe {
    calls: Arc<AtomicUsize>,
    entered: Arc<Notify>,
}

impl Backend for BlockingProbe {
    type Input = serde_json::Value;
    type Output = serde_json::Value;
    type BatchedInput = ();
    type BatchedOutput = ();
    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        ..CapabilitySet::none()
    };

    async fn decode_request(
        &self,
        _request: InboundRequest,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Input>, BackendError> {
        Ok(StageOutcome::Value(serde_json::Value::Null))
    }

    async fn predict(
        &self,
        _input: Self::Input,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Output>, BackendError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if call == 1 {
            self.entered.notify_one();
            std::future::pending::<()>().await;
        }
        Ok(StageOutcome::Value(serde_json::json!({"ok": true})))
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        WorkerResponse::json(&output).map_err(|error| BackendError::internal(error.to_string()))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_during_predict_answers_504_and_the_next_request_succeeds() {
    let calls = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(Notify::new());
    let state = test_state(
        BlockingProbe {
            calls: Arc::clone(&calls),
            entered: Arc::clone(&entered),
        },
        Vec::new(),
    );
    let (outbound, frames, _zmq) = crate::runtime::outbound::test_channel(8);

    let drive = {
        let state = Arc::clone(&state);
        let outbound = outbound.clone();
        tokio::spawn(async move { state.handle(&outbound, single_request("req-1")).await })
    };

    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("predict must start before the cancel is sent");

    let outcome = state.handle(&outbound, cancel_request("req-1")).await;
    assert!(
        matches!(outcome, Outcome::Consumed),
        "a cancel frame is consumed and never replies"
    );

    let outcome = tokio::time::timeout(Duration::from_secs(5), drive)
        .await
        .expect("cancel must drop the blocked pipeline")
        .expect("dispatch task");
    let single = single_of(outcome);
    assert_eq!(single.status_code, 504);
    assert_eq!(
        single.status.as_ref().map(|status| status.message.as_str()),
        Some("504")
    );
    let body: serde_json::Value = serde_json::from_slice(&single.data).expect("error body JSON");
    assert_eq!(body["error"]["code"], "cancelled");
    assert_eq!(body["error"]["message"], "request cancelled");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "the backend predict was entered"
    );
    assert!(
        state
            .inflight
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .is_empty(),
        "the guard reclaims the registration"
    );

    // The worker keeps serving: the dropped predict must not poison the next
    // request.
    let next = state.handle(&outbound, single_request("req-2")).await;
    let single = single_of(next);
    assert_eq!(single.status_code, 200);
    assert_eq!(single.status.as_ref().map(|s| s.code.as_str()), Some("Ok"));

    // Unary replies travel through `Outcome`, never the outbound queue, so
    // the cancel frame itself wrote nothing.
    assert!(frames.try_recv().is_err());
}

#[tokio::test]
async fn cancelling_an_unknown_uid_is_a_noop() {
    let state = test_state(
        BlockingProbe {
            calls: Arc::new(AtomicUsize::new(0)),
            entered: Arc::new(Notify::new()),
        },
        Vec::new(),
    );
    let (outbound, frames, _zmq) = crate::runtime::outbound::test_channel(8);

    let outcome = state.handle(&outbound, cancel_request("never-seen")).await;
    assert!(matches!(outcome, Outcome::Consumed));
    assert!(
        state
            .inflight
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .is_empty()
    );
    assert!(frames.try_recv().is_err(), "an unknown uid sends nothing");
}

/// Immediate batch backend: predict echoes the decoded input.
struct BatchProbe;

impl Backend for BatchProbe {
    type Input = serde_json::Value;
    type Output = serde_json::Value;
    type BatchedInput = ();
    type BatchedOutput = ();
    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        ..CapabilitySet::none()
    };

    async fn decode_request(
        &self,
        request: InboundRequest,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Input>, BackendError> {
        Ok(StageOutcome::Value(match request.payload {
            worker_sdk::wire::InboundPayload::Json(value) => value,
            _ => serde_json::Value::Null,
        }))
    }

    async fn predict(
        &self,
        input: Self::Input,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Output>, BackendError> {
        Ok(StageOutcome::Value(input))
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        WorkerResponse::json(&output).map_err(|error| BackendError::internal(error.to_string()))
    }
}

/// Blocks `item-a`'s preprocessing until released, so the test can cancel it
/// mid-preprocess.
struct BatchGate {
    entered: Notify,
    release: Notify,
    blocked: AtomicBool,
}

#[async_trait]
impl Callback<BatchProbe> for BatchGate {
    async fn before_decode_request(
        &self,
        _request: &mut InboundRequest,
        ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        if ctx.meta.request_id == "item-a" && !self.blocked.swap(true, Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(CallbackFlow::Continue)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_one_batch_item_does_not_fail_its_sibling() {
    let gate = Arc::new(BatchGate {
        entered: Notify::new(),
        release: Notify::new(),
        blocked: AtomicBool::new(false),
    });
    let state = test_state(BatchProbe, vec![gate.clone()]);
    let (outbound, _frames, _zmq) = crate::runtime::outbound::test_channel(8);

    let request = pb::Request {
        uid: "batch-uid".to_string(),
        meta: None,
        payload: Some(pb::request::Payload::Batch(pb::BatchRequest {
            items: vec![
                pb::BatchItem {
                    uid: "item-a".to_string(),
                    data: Bytes::from_static(b"{\"id\":\"a\"}"),
                    meta: None,
                },
                pb::BatchItem {
                    uid: "item-b".to_string(),
                    data: Bytes::from_static(b"{\"id\":\"b\"}"),
                    meta: None,
                },
            ],
        })),
    };

    let drive = {
        let state = Arc::clone(&state);
        let outbound = outbound.clone();
        tokio::spawn(async move { state.handle(&outbound, request).await })
    };

    tokio::time::timeout(Duration::from_secs(5), gate.entered.notified())
        .await
        .expect("item-a preprocessing must start");

    assert!(matches!(
        state.handle(&outbound, cancel_request("item-a")).await,
        Outcome::Consumed
    ));
    gate.release.notify_one();

    let outcome = tokio::time::timeout(Duration::from_secs(5), drive)
        .await
        .expect("the batch must finish")
        .expect("dispatch task");
    let items = batch_of(outcome);
    assert_eq!(items.len(), 2);

    assert_eq!(items[0].uid, "item-a");
    assert_eq!(items[0].status_code, 504);
    assert_eq!(
        error_code_and_message(&items[0]),
        ("cancelled".to_string(), "request cancelled".to_string())
    );

    assert_eq!(items[1].uid, "item-b");
    assert_eq!(
        items[1].status_code, 0,
        "the sibling keeps its successful result"
    );
    let body: serde_json::Value = serde_json::from_slice(&items[1].data).expect("item body");
    assert_eq!(body["id"], "b");

    assert!(
        state
            .inflight
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .is_empty(),
        "every per-item registration is reclaimed"
    );
}
