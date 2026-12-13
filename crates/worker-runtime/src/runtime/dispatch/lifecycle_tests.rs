// Continuous-batching add parse failure tests: a malformed body must drive
// on_error on the request's own ctx, an on_error replacement is observed but
// never applied (the add stays an error), and no sequence registers. Python
// reference: `CBLoop._handle_add` (worker/cb_loop.py) — `run_on_error`'s
// result is discarded and the error response ships. Included by `mod tests`
// in lifecycle.rs.

use super::*;
use serde_json::{json, Value};
use worker_protocol::CapabilitySet;
use worker_sdk::wire::WorkerResponse;

/// Minimal CB backend: the parse-failure tests never reach prefill, so the
/// default (unsupported) step methods are never exercised.
struct CbProbe;

impl Backend for CbProbe {
    type Input = Value;
    type Output = Value;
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
            InboundPayload::Json(value) => {
                if value
                    .get("decode_fail")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                {
                    return Err(BackendError::internal("decode failed"));
                }
                value
            }
            _ => Value::Null,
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

/// Error hook: records `on_error`, and an armed `override_body` returns a
/// canned replacement so the tests can prove the CB add path observes but
/// discards it.
struct CbErrorHook {
    events: Arc<Mutex<Vec<String>>>,
    override_body: Option<Value>,
}

#[async_trait::async_trait]
impl Callback<CbProbe> for CbErrorHook {
    async fn on_error(
        &self,
        _ctx: &RequestContext,
        _error: &BackendError,
    ) -> Result<Option<WorkerResponse>, BackendError> {
        self.events.lock().unwrap().push("on_error".to_string());
        let Some(body) = &self.override_body else {
            return Ok(None);
        };
        WorkerResponse::json(body)
            .map(Some)
            .map_err(|error| BackendError::internal(error.to_string()))
    }
}

struct CbHarness {
    state: Arc<RuntimeState<CbProbe>>,
    events: Arc<Mutex<Vec<String>>>,
}

fn cb_harness(override_body: Option<Value>) -> CbHarness {
    let events = Arc::new(Mutex::new(Vec::new()));
    let state = Arc::new(RuntimeState {
        backend: Arc::new(tokio::sync::RwLock::new(CbProbe)),
        callbacks: Arc::new(vec![Arc::new(CbErrorHook {
            events: Arc::clone(&events),
            override_body,
        })]),
        metrics: MetricsHandle::default(),
        config: worker_sdk::context::WorkerConfig {
            continuous_batching: true,
            ..Default::default()
        },
        streams: Mutex::new(HashMap::new()),
        inflight: Mutex::new(HashMap::new()),
        cancel_tombstones: Default::default(),
        pending_commands: Mutex::new(HashMap::new()),
        opening: Mutex::new(HashMap::new()),
        grace_tasks: Default::default(),
        cb: tokio::sync::Mutex::new(Some(CbState::default())),
        openai: None,
    });
    CbHarness { state, events }
}

fn recorded_cb(events: &Arc<Mutex<Vec<String>>>) -> Vec<String> {
    events.lock().unwrap().clone()
}

fn cb_single_of(outcome: Outcome) -> pb::SingleResponse {
    let Outcome::Reply(response) = outcome else {
        panic!("expected a reply");
    };
    let Some(pb::response::Payload::Single(single)) = response.payload else {
        panic!("expected a single response");
    };
    single
}

async fn cb_active_len(h: &CbHarness) -> usize {
    h.state
        .cb
        .lock()
        .await
        .as_ref()
        .expect("cb state")
        .active
        .len()
}

#[tokio::test]
async fn cb_add_malformed_body_fires_on_error_and_stays_an_error() {
    let h = cb_harness(None);

    let outcome = h
        .state
        .handle_cb_add(
            "cb-1".to_string(),
            None,
            pb::SingleRequest {
                data: Bytes::from_static(b"{oops"),
            },
        )
        .await;

    let single = cb_single_of(outcome);
    assert_eq!(single.status_code, 400);
    let body: Value = serde_json::from_slice(&single.data).expect("error body JSON");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("invalid JSON"),
        "{body}"
    );
    assert_eq!(body["error"]["code"], "invalid_json");
    assert_eq!(
        recorded_cb(&h.events),
        vec!["on_error"],
        "Python parity: CBLoop._handle_add drives run_on_error for a malformed \
         body before the error response ships"
    );
    assert_eq!(
        cb_active_len(&h).await,
        0,
        "a parse-rejected add never registers a sequence"
    );
}

#[tokio::test]
async fn cb_add_malformed_body_on_error_override_is_observed_but_not_applied() {
    let h = cb_harness(Some(json!({"custom": "cb"})));

    let outcome = h
        .state
        .handle_cb_add(
            "cb-1".to_string(),
            None,
            pb::SingleRequest {
                data: Bytes::from_static(b"{oops"),
            },
        )
        .await;

    let single = cb_single_of(outcome);
    assert_eq!(
        single.status_code, 400,
        "Python discards the CB replacement: the add stays an error"
    );
    let body: Value = serde_json::from_slice(&single.data).expect("error body JSON");
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert_eq!(
        recorded_cb(&h.events),
        vec!["on_error"],
        "the hook still runs for observation"
    );
    assert_eq!(cb_active_len(&h).await, 0);
}

#[tokio::test]
async fn cb_add_decode_failure_on_error_override_is_observed_but_not_applied() {
    let h = cb_harness(Some(json!({"custom": "cb"})));

    let outcome = h
        .state
        .handle_cb_add(
            "cb-1".to_string(),
            None,
            pb::SingleRequest {
                data: Bytes::from_static(br#"{"decode_fail": true}"#),
            },
        )
        .await;

    let single = cb_single_of(outcome);
    assert_eq!(single.status_code, 500);
    let body: Value = serde_json::from_slice(&single.data).expect("error body JSON");
    assert_eq!(body["error"]["message"], "decode failed");
    assert_eq!(recorded_cb(&h.events), vec!["on_error"]);
    assert_eq!(cb_active_len(&h).await, 0);
}

#[tokio::test]
async fn cb_add_expired_deadline_precedes_the_health_probe() {
    let h = cb_harness(None);
    let meta = pb::RequestMeta {
        deadline_unix_ns: Some(1),
        headers: [(
            worker_sdk::wire::HEALTH_PROBE_HEADER.to_string(),
            worker_sdk::wire::HEALTH_PROBE_VALUE.to_string(),
        )]
        .into_iter()
        .collect(),
        ..Default::default()
    };

    let outcome = h
        .state
        .handle_cb_add(
            "cb-probe".to_string(),
            Some(&meta),
            pb::SingleRequest { data: Bytes::new() },
        )
        .await;

    assert!(
        matches!(outcome, Outcome::Consumed),
        "an expired add is dropped without a frame — even a probe"
    );
    assert_eq!(cb_active_len(&h).await, 0);
}

#[tokio::test]
async fn cb_add_health_probe_without_a_deadline_answers_ok() {
    let h = cb_harness(None);
    let meta = pb::RequestMeta {
        headers: [(
            worker_sdk::wire::HEALTH_PROBE_HEADER.to_string(),
            worker_sdk::wire::HEALTH_PROBE_VALUE.to_string(),
        )]
        .into_iter()
        .collect(),
        ..Default::default()
    };

    let outcome = h
        .state
        .handle_cb_add(
            "cb-probe".to_string(),
            Some(&meta),
            pb::SingleRequest { data: Bytes::new() },
        )
        .await;

    let single = cb_single_of(outcome);
    assert_eq!(single.status_code, 200);
    assert_eq!(single.data.as_ref(), b"{}");
    assert_eq!(
        cb_active_len(&h).await,
        0,
        "a probe must not prefill a fake CB sequence"
    );
}

// ===== Prefill failure resilience =====

/// Backend whose `prefill` panics or errors when the body asks for it, so
/// the tests can prove a failed prefill never leaves a half-registered
/// sequence in `cb.active`.
struct CbPrefillFault;

impl Backend for CbPrefillFault {
    type Input = Value;
    type Output = Value;
    type BatchedInput = ();
    type BatchedOutput = ();
    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        continuous_batching: true,
        ..CapabilitySet::none()
    };

    async fn decode_request(
        &self,
        request: InboundRequest,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Input>, BackendError> {
        Ok(StageOutcome::Value(match request.payload {
            InboundPayload::Json(value) => value,
            _ => Value::Null,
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

    async fn prefill(
        &mut self,
        _seq: SequenceId,
        input: &Self::Input,
        _ctx: &RequestContext,
    ) -> Result<(), BackendError> {
        if input
            .get("prefill_panic")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            panic!("prefill panicked");
        }
        if input
            .get("prefill_fail")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            return Err(BackendError::internal("prefill failed"));
        }
        Ok(())
    }
}

fn cb_prefill_fault_harness() -> (
    Arc<RuntimeState<CbPrefillFault>>,
    crate::runtime::Outbound,
    std::sync::mpsc::Receiver<Vec<u8>>,
) {
    let (outbound, rx, _zmq) = crate::runtime::outbound::test_channel(4);
    let state = Arc::new(RuntimeState {
        backend: Arc::new(tokio::sync::RwLock::new(CbPrefillFault)),
        callbacks: Arc::new(Vec::new()),
        metrics: MetricsHandle::default(),
        config: worker_sdk::context::WorkerConfig {
            continuous_batching: true,
            ..Default::default()
        },
        streams: Mutex::new(HashMap::new()),
        inflight: Mutex::new(HashMap::new()),
        cancel_tombstones: Default::default(),
        pending_commands: Mutex::new(HashMap::new()),
        opening: Mutex::new(HashMap::new()),
        grace_tasks: Default::default(),
        cb: tokio::sync::Mutex::new(Some(CbState::default())),
        openai: None,
    });
    (state, outbound, rx)
}

#[tokio::test]
async fn cb_add_prefill_panic_leaves_no_sequence_behind() {
    let (state, _outbound, rx) = cb_prefill_fault_harness();

    // The socket loop contains a request-task panic into exactly one
    // internal-error frame; simulate that containment at the same boundary.
    let outcome = std::panic::AssertUnwindSafe(state.handle_cb_add(
        "cb-prefill-panic".to_string(),
        None,
        pb::SingleRequest {
            data: Bytes::from_static(br#"{"prefill_panic": true}"#),
        },
    ))
    .catch_unwind()
    .await;
    assert!(
        outcome.is_err(),
        "the prefill panic reaches the request boundary"
    );

    let active = state
        .cb
        .lock()
        .await
        .as_ref()
        .expect("cb state")
        .active
        .len();
    assert_eq!(
        active, 0,
        "a panicking prefill must not leave an unprefilled sequence in cb.active"
    );
    assert!(
        !rx.try_recv().is_ok(),
        "the panicking add must not emit a stray frame"
    );

    // A follow-up healthy add is unaffected: it registers exactly once,
    // proving the panicked uid left nothing behind.
    let outcome = state
        .handle_cb_add(
            "cb-healthy".to_string(),
            None,
            pb::SingleRequest {
                data: Bytes::from_static(br#"{"max_tokens": 1}"#),
            },
        )
        .await;
    assert!(matches!(outcome, Outcome::Consumed));
    let guard = state.cb.lock().await;
    let cb = guard.as_ref().expect("cb state");
    assert_eq!(cb.active.len(), 1);
    assert!(
        cb.active.contains_key("cb-healthy"),
        "only the healthy sequence may be registered: {:?}",
        cb.active.keys().collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn cb_add_prefill_error_replies_once_and_leaves_no_sequence() {
    let (state, _outbound, rx) = cb_prefill_fault_harness();

    let outcome = state
        .handle_cb_add(
            "cb-prefill-fail".to_string(),
            None,
            pb::SingleRequest {
                data: Bytes::from_static(br#"{"prefill_fail": true}"#),
            },
        )
        .await;

    let single = cb_single_of(outcome);
    assert_eq!(single.status_code, 500);
    let body: Value = serde_json::from_slice(&single.data).expect("error body JSON");
    assert_eq!(body["error"]["message"], "prefill failed");
    assert_eq!(
        state
            .cb
            .lock()
            .await
            .as_ref()
            .expect("cb state")
            .active
            .len(),
        0,
        "a rejected prefill never registers a sequence"
    );
    assert!(
        !rx.try_recv().is_ok(),
        "the error travels as the single add reply, never as a loop frame"
    );
}

#[tokio::test]
async fn cb_add_duplicate_uid_is_rejected_and_keeps_the_live_sequence() {
    let (state, _outbound, _rx) = cb_prefill_fault_harness();

    let first = state
        .handle_cb_add(
            "cb-dup".to_string(),
            None,
            pb::SingleRequest {
                data: Bytes::from_static(br#"{"max_tokens": 1}"#),
            },
        )
        .await;
    assert!(matches!(first, Outcome::Consumed), "first add registers");

    // A second add for the same uid must not replace the live sequence: the
    // overwrite would drop its backend prefill state with no teardown path.
    let outcome = state
        .handle_cb_add(
            "cb-dup".to_string(),
            None,
            pb::SingleRequest {
                data: Bytes::from_static(br#"{"max_tokens": 2}"#),
            },
        )
        .await;
    let single = cb_single_of(outcome);
    assert_eq!(single.status_code, 400);
    let body: Value = serde_json::from_slice(&single.data).expect("error body JSON");
    assert_eq!(body["error"]["code"], "duplicate_sequence");

    let guard = state.cb.lock().await;
    let cb = guard.as_ref().expect("cb state");
    assert_eq!(cb.active.len(), 1, "the live sequence must survive");
    assert!(
        cb.active.get("cb-dup").expect("live sequence").prefilled,
        "the surviving sequence keeps its prefilled state"
    );
}

#[tokio::test]
async fn file_changed_busy_backend_falls_back_without_waiting() {
    let h = cb_harness(None);
    // Uni-streams retain this guard for their whole lifetime. The reload
    // path must choose the core's restart fallback instead of waiting for
    // the stream and tripping the notification timeout first.
    let _active_stream = h.state.backend.read().await;

    let outcome = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        h.state.handle_file_changed(
            "file-changed".to_string(),
            pb::FileChangedRequest {
                paths: vec!["weights.safetensors".to_string()],
            },
        ),
    )
    .await
    .expect("a busy backend must not park the file-change reply");

    let single = cb_single_of(Outcome::Reply(outcome));
    assert_eq!(single.status_code, 200);
    let body: Value = serde_json::from_slice(&single.data).expect("file-change body JSON");
    assert_eq!(body["handled"], false);
}
