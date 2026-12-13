// Continuous-batching step-loop tests: every CBSequence handed to
// `Backend::step` must carry its own ctx/meta/state and its own generated
// history (restored across steps, moved — never cloned — into the active
// view), and the loop must not attribute one sequence's context to the
// whole batch. Python reference: `CBSequence` in worker/cb_loop.py, whose
// `ctx`/`meta`/`state`/`output` are per sequence. Included by `mod tests`
// in mod.rs.

use serde_json::{json, Value};
use worker_protocol::CapabilitySet;
use worker_sdk::wire::WorkerResponse;

/// Per-sequence state label written by `prefill` and read back by `step`,
/// proving the state bag is attributed per sequence (Python
/// `CBSequence.state`).
struct CbLabel(String);

/// One `step` observation: (state label, x-cb-probe header, generated-so-far).
type StepRow = (String, Option<String>, usize);

struct CbStepBackend {
    limits: HashMap<SequenceId, usize>,
    rows: Arc<Mutex<Vec<StepRow>>>,
}

impl Backend for CbStepBackend {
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
        seq: SequenceId,
        input: &Self::Input,
        ctx: &RequestContext,
    ) -> Result<(), BackendError> {
        self.limits.insert(
            seq,
            input.get("max_tokens").and_then(Value::as_u64).unwrap_or(3) as usize,
        );
        if let Some(label) = input.get("label").and_then(Value::as_str) {
            ctx.state.insert(CbLabel(label.to_string()));
        }
        Ok(())
    }

    async fn step(
        &mut self,
        active_sequences: &mut [CBSequence<Self::Input>],
    ) -> Result<Vec<Bytes>, BackendError> {
        let mut tokens = Vec::with_capacity(active_sequences.len());
        for sequence in active_sequences.iter() {
            let label = sequence
                .state()
                .get::<CbLabel>()
                .map(|label| label.0.clone())
                .unwrap_or_default();
            let header = sequence
                .meta()
                .headers
                .get("x-cb-probe")
                .map(str::to_string);
            self.rows
                .lock()
                .unwrap()
                .push((label, header, sequence.output.len()));
            tokens.push(Bytes::from_static(b"tok"));
        }
        Ok(tokens)
    }

    fn has_finished(
        &self,
        seq: &SequenceId,
        _token: Option<&Bytes>,
        generated_sequence: &[Bytes],
        _ctx: &RequestContext,
    ) -> bool {
        generated_sequence.len() >= self.limits.get(seq).copied().unwrap_or(3)
    }

    async fn encode_sequence(
        &self,
        tokens: Vec<Bytes>,
        ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        let label = ctx.state.get::<CbLabel>().map(|label| label.0.clone());
        WorkerResponse::json(&json!({
            "count": tokens.len(),
            "label": label,
        }))
        .map_err(|error| BackendError::internal(error.to_string()))
    }
}

fn cb_step_harness(rows: Arc<Mutex<Vec<StepRow>>>) -> Arc<RuntimeState<CbStepBackend>> {
    Arc::new(RuntimeState {
        backend: Arc::new(tokio::sync::RwLock::new(CbStepBackend {
            limits: HashMap::new(),
            rows,
        })),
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
    })
}

fn cb_probe_meta(header_value: &str) -> pb::RequestMeta {
    pb::RequestMeta {
        headers: [("x-cb-probe".to_string(), header_value.to_string())]
            .into_iter()
            .collect(),
        ..Default::default()
    }
}

/// Decode the next frame the step loop emitted, keyed by uid. Fails after
/// a timeout so a dead step loop surfaces as a test failure instead of a
/// hang.
async fn recv_cb_frame(rx: &Arc<Mutex<std::sync::mpsc::Receiver<Vec<u8>>>>) -> pb::Response {
    tokio::task::spawn_blocking({
        let rx = Arc::clone(rx);
        move || {
            let frame = rx
                .lock()
                .unwrap()
                .recv_timeout(std::time::Duration::from_secs(10))
                .expect("a cb frame from the step loop");
            pb::Response::decode(frame.as_slice()).expect("response protobuf")
        }
    })
    .await
    .expect("frame receiver")
}

/// Decode the terminal single frames the loop emits, keyed by uid.
async fn recv_cb_responses(
    rx: std::sync::mpsc::Receiver<Vec<u8>>,
    count: usize,
) -> HashMap<String, Value> {
    tokio::task::spawn_blocking(move || {
        let mut bodies = HashMap::new();
        for _ in 0..count {
            let frame = rx
                .recv_timeout(std::time::Duration::from_secs(10))
                .expect("cb completion frame");
            let response = pb::Response::decode(frame.as_slice()).expect("response protobuf");
            let Some(pb::response::Payload::Single(single)) = response.payload else {
                panic!("expected a single response");
            };
            assert_eq!(
                single.status.as_ref().map(|status| status.code.as_str()),
                Some("Ok"),
                "cb sequence failed: {:?}",
                single.data
            );
            bodies.insert(
                response.uid,
                serde_json::from_slice(&single.data).expect("response body JSON"),
            );
        }
        bodies
    })
    .await
    .expect("frame collector")
}

#[tokio::test]
async fn cb_step_observes_per_sequence_ctx_meta_state_and_generated() {
    let rows: Arc<Mutex<Vec<StepRow>>> = Arc::new(Mutex::new(Vec::new()));
    let state = cb_step_harness(Arc::clone(&rows));
    let (outbound, rx, _zmq) = crate::runtime::outbound::test_channel(8);
    let loop_task = tokio::spawn(run_cb_loop(Arc::clone(&state), outbound));

    // Two sequences with different metadata, state labels, and generation
    // limits, so their generated histories diverge step by step.
    let first = state
        .handle_cb_add(
            "cb-a".to_string(),
            Some(&cb_probe_meta("alpha")),
            pb::SingleRequest {
                data: Bytes::from_static(br#"{"max_tokens": 3, "label": "a"}"#),
            },
        )
        .await;
    assert!(
        matches!(first, Outcome::Consumed),
        "a successful add emits no frame yet"
    );
    let second = state
        .handle_cb_add(
            "cb-b".to_string(),
            Some(&cb_probe_meta("beta")),
            pb::SingleRequest {
                data: Bytes::from_static(br#"{"max_tokens": 2, "label": "b"}"#),
            },
        )
        .await;
    assert!(matches!(second, Outcome::Consumed));

    let bodies = recv_cb_responses(rx, 2).await;
    loop_task.abort();

    assert_eq!(
        bodies["cb-a"],
        json!({"count": 3, "label": "a"}),
        "encode_sequence saw the full moved-out history and its own state"
    );
    assert_eq!(bodies["cb-b"], json!({"count": 2, "label": "b"}));

    let rows = rows.lock().unwrap().clone();
    for (label, header, _) in &rows {
        // Attribution: a row never mixes one sequence's state label with the
        // other sequence's request metadata — the synthetic first-sequence
        // batch ctx would pair every "b" row with "alpha".
        let expected = match label.as_str() {
            "a" => "alpha",
            "b" => "beta",
            other => panic!("step saw an unknown state label: {other}"),
        };
        assert_eq!(
            header.as_deref(),
            Some(expected),
            "per-sequence meta must ride the sequence's own ctx: {rows:?}"
        );
    }
    // History restoration: each sequence's generated count starts at zero
    // and grows by exactly one per step it participates in.
    for (label, expected_len) in [("a", 3usize), ("b", 2usize)] {
        let lens: Vec<usize> = rows
            .iter()
            .filter(|(row_label, _, _)| row_label == label)
            .map(|(_, _, len)| *len)
            .collect();
        assert_eq!(
            lens,
            (0..expected_len).collect::<Vec<_>>(),
            "sequence {label} generated history must persist across steps"
        );
    }
}

#[tokio::test]
async fn cb_step_without_probe_state_sees_default_views() {
    let rows: Arc<Mutex<Vec<StepRow>>> = Arc::new(Mutex::new(Vec::new()));
    let state = cb_step_harness(Arc::clone(&rows));
    let (outbound, rx, _zmq) = crate::runtime::outbound::test_channel(8);
    let loop_task = tokio::spawn(run_cb_loop(Arc::clone(&state), outbound));

    // No label, no probe header: the sequence still gets a working (empty)
    // state bag and its own metadata view.
    let outcome = state
        .handle_cb_add(
            "cb-plain".to_string(),
            None,
            pb::SingleRequest {
                data: Bytes::from_static(br#"{"max_tokens": 1}"#),
            },
        )
        .await;
    assert!(matches!(outcome, Outcome::Consumed));

    let bodies = recv_cb_responses(rx, 1).await;
    loop_task.abort();
    assert_eq!(bodies["cb-plain"], json!({"count": 1, "label": null}));
    assert_eq!(
        rows.lock().unwrap().as_slice(),
        &[("".to_string(), None, 0)],
        "the unlabeled sequence observes its own empty state and meta"
    );
}

// ===== Step-panic resilience =====

/// Backend whose `step` panics for sequences whose input sets
/// `"panic": true`, so the tests can prove a panicking step fails the
/// taken batch without killing the only step loop.
struct CbPanicStepBackend {
    limits: HashMap<SequenceId, usize>,
}

impl Backend for CbPanicStepBackend {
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
        seq: SequenceId,
        input: &Self::Input,
        _ctx: &RequestContext,
    ) -> Result<(), BackendError> {
        self.limits.insert(
            seq,
            input.get("max_tokens").and_then(Value::as_u64).unwrap_or(1) as usize,
        );
        Ok(())
    }

    async fn step(
        &mut self,
        active_sequences: &mut [CBSequence<Self::Input>],
    ) -> Result<Vec<Bytes>, BackendError> {
        let mut tokens = Vec::with_capacity(active_sequences.len());
        for sequence in active_sequences.iter() {
            if sequence
                .input
                .get("panic")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                panic!("step panicked");
            }
            tokens.push(Bytes::from_static(b"tok"));
        }
        Ok(tokens)
    }

    fn has_finished(
        &self,
        seq: &SequenceId,
        _token: Option<&Bytes>,
        generated_sequence: &[Bytes],
        _ctx: &RequestContext,
    ) -> bool {
        generated_sequence.len() >= self.limits.get(seq).copied().unwrap_or(1)
    }

    async fn encode_sequence(
        &self,
        tokens: Vec<Bytes>,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        WorkerResponse::json(&json!({ "count": tokens.len() }))
            .map_err(|error| BackendError::internal(error.to_string()))
    }
}

fn cb_panic_step_harness() -> Arc<RuntimeState<CbPanicStepBackend>> {
    Arc::new(RuntimeState {
        backend: Arc::new(tokio::sync::RwLock::new(CbPanicStepBackend {
            limits: HashMap::new(),
        })),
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
    })
}

#[tokio::test]
async fn cb_step_panic_fails_the_batch_and_keeps_the_loop_alive() {
    let state = cb_panic_step_harness();
    let (outbound, rx, _zmq) = crate::runtime::outbound::test_channel(8);
    let rx = Arc::new(Mutex::new(rx));
    let loop_task = tokio::spawn(run_cb_loop(Arc::clone(&state), outbound));

    // The add itself succeeds (prefill is fine); the panic strikes inside
    // the step loop, which is the only place tokens are produced.
    let added = state
        .handle_cb_add(
            "cb-panic".to_string(),
            None,
            pb::SingleRequest {
                data: Bytes::from_static(br#"{"panic": true}"#),
            },
        )
        .await;
    assert!(matches!(added, Outcome::Consumed));

    // The panicking sequence's client gets exactly one internal-error frame
    // and the batch state is cleared.
    let failed = recv_cb_frame(&rx).await;
    assert_eq!(failed.uid, "cb-panic");
    let Some(pb::response::Payload::Single(single)) = &failed.payload else {
        panic!("expected a single response");
    };
    assert_eq!(
        single.status.as_ref().map(|status| status.code.as_str()),
        Some("Error")
    );
    assert_eq!(single.status_code, 500);
    let body: Value = serde_json::from_slice(&single.data).expect("error body JSON");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("panicked"),
        "{body}"
    );

    // The step loop survived the panic: a healthy request still runs to
    // completion — this is what keeps the worker's liveness meaningful.
    let added = state
        .handle_cb_add(
            "cb-ok".to_string(),
            None,
            pb::SingleRequest {
                data: Bytes::from_static(br#"{"max_tokens": 2}"#),
            },
        )
        .await;
    assert!(matches!(added, Outcome::Consumed));
    let done = recv_cb_frame(&rx).await;
    assert_eq!(done.uid, "cb-ok");
    let Some(pb::response::Payload::Single(single)) = &done.payload else {
        panic!("expected a single response");
    };
    assert_eq!(
        single.status.as_ref().map(|status| status.code.as_str()),
        Some("Ok"),
        "the healthy sequence must complete after the panic"
    );
    let body: Value = serde_json::from_slice(&single.data).expect("response body JSON");
    assert_eq!(body["count"], 2);

    loop_task.abort();
}
