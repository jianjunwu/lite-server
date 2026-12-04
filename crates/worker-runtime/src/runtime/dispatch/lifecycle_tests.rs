// Continuous-batching add parse failure tests: a malformed body must drive
// on_error on the request's own ctx, a map_error replacement is observed but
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
    ) -> Result<Self::Input, BackendError> {
        Ok(match request.payload {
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
        })
    }

    async fn predict(
        &self,
        input: Self::Input,
        _ctx: &RequestContext,
    ) -> Result<Self::Output, BackendError> {
        Ok(input)
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        WorkerResponse::json(&output).map_err(|error| BackendError::internal(error.to_string()))
    }
}

/// Error hook: records `on_error`, and an armed `override_body` answers
/// `map_error` with a canned replacement so the tests can prove the CB add
/// path observes but discards it.
struct CbErrorHook {
    events: Arc<Mutex<Vec<String>>>,
    override_body: Option<Value>,
}

#[async_trait::async_trait]
impl Callback<CbProbe> for CbErrorHook {
    async fn on_error(&self, _ctx: &RequestContext, _error: &BackendError) {
        self.events.lock().unwrap().push("on_error".to_string());
    }

    async fn map_error(
        &self,
        _ctx: &RequestContext,
        _error: &BackendError,
    ) -> Result<Option<WorkerResponse>, BackendError> {
        let Some(body) = &self.override_body else {
            return Ok(None);
        };
        self.events.lock().unwrap().push("map_error".to_string());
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
        pending_commands: Mutex::new(HashMap::new()),
        opening: Mutex::new(HashSet::new()),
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
async fn cb_add_malformed_body_map_error_override_is_observed_but_not_applied() {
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
        vec!["on_error", "map_error"],
        "the hooks still run for observation"
    );
    assert_eq!(cb_active_len(&h).await, 0);
}

#[tokio::test]
async fn cb_add_decode_failure_map_error_override_is_observed_but_not_applied() {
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
    assert_eq!(recorded_cb(&h.events), vec!["on_error", "map_error"]);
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
