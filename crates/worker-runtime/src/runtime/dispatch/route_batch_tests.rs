// Batch-item pipeline tests and their harness helpers, split out of
// route_callback_tests.rs to keep it under the line ratchet. Included by
// `mod tests` in unary.rs alongside the route tests.

#[tokio::test]
async fn batch_item_error_merges_the_item_ctx_headers() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let tagging = Arc::new(RouteHook {
        label: "a",
        events: Arc::clone(&events),
        respond: false,
        fail_before_decode: false,
        tag_item: true,
    });
    let h = route_harness(&events, vec![tagging]);

    let batch = pb::BatchRequest {
        items: vec![
            pb::BatchItem {
                uid: "item-ok".to_string(),
                data: Bytes::from_static(br#"{"id": "ok"}"#),
                ..Default::default()
            },
            pb::BatchItem {
                uid: "item-bad".to_string(),
                data: Bytes::from_static(br#"{"id": "bad", "fail_encode": true}"#),
                ..Default::default()
            },
        ],
    };
    let response = h
        .state
        .handle_batch(
            "batch-uid".to_string(),
            Some(&route_meta("POST", "/v2/models/probe/infer", &[])),
            batch,
        )
        .await;

    let Some(pb::response::Payload::Batch(batch)) = response.payload else {
        panic!("expected a batch response");
    };
    assert_eq!(batch.items.len(), 2);
    let ok = &batch.items[0];
    assert_eq!(ok.status_code, 0);
    assert!(
        !ok.headers.contains_key("x-item"),
        "successful batch items keep their existing wire shape"
    );
    let bad = &batch.items[1];
    assert_eq!(bad.status_code, 500);
    assert_eq!(
        bad.headers.get("x-item").map(String::as_str),
        Some("bad"),
        "the failed item carries the headers its own ctx accumulated"
    );
}

/// Terminal probe that tags every item's ctx, so the batch regression can
/// prove a successful item still ships without those headers.
struct BatchTerminalCtx;

#[async_trait::async_trait]
impl Callback<RouteProbe> for BatchTerminalCtx {
    async fn after_encode_response(
        &self,
        _response: &mut WorkerResponse,
        ctx: &mut RequestContext,
    ) -> Result<(), BackendError> {
        ctx.response_headers
            .insert("x-terminal-ctx".to_string(), "1".to_string());
        Ok(())
    }
}

#[tokio::test]
async fn batch_success_items_do_not_merge_terminal_hook_ctx_headers() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let h = route_harness(&events, vec![Arc::new(BatchTerminalCtx)]);

    let batch = drive_batch(&h, vec![batch_item("ok", br#"{"id": "ok"}"#)]).await;

    assert_eq!(batch.items.len(), 1);
    assert_eq!(batch.items[0].status_code, 0);
    assert!(
        !batch.items[0].headers.contains_key("x-terminal-ctx"),
        "Python parity: a successful batch item keeps only its explicit headers"
    );
}

/// Records every `on_error` with the ctx's request id (the batch item uid)
/// so the tests can attribute notifications to item contexts. Can fail the
/// `after_batch` batch hook on demand, and can replace any error with a
/// canned response through `on_error`.
struct ErrorProbe {
    events: Arc<Mutex<Vec<String>>>,
    fail_after_batch: bool,
    override_body: Option<Value>,
}

#[async_trait::async_trait]
impl Callback<RouteProbe> for ErrorProbe {
    async fn after_batch(
        &self,
        _ctxs: &mut [RequestContext],
        _batched: &mut Vec<Value>,
    ) -> Result<(), BackendError> {
        if self.fail_after_batch {
            return Err(BackendError::internal("after_batch rejected"));
        }
        Ok(())
    }

    async fn on_error(
        &self,
        ctx: &RequestContext,
        _error: &BackendError,
    ) -> Result<Option<WorkerResponse>, BackendError> {
        self.events
            .lock()
            .unwrap()
            .push(format!("on_error:{}", ctx.meta.request_id));
        let Some(body) = &self.override_body else {
            return Ok(None);
        };
        WorkerResponse::json(body)
            .map(Some)
            .map_err(|error| BackendError::internal(error.to_string()))
    }
}

fn error_probe_harness(events: &Arc<Mutex<Vec<String>>>, fail_after_batch: bool) -> RouteHarness {
    route_harness(
        events,
        vec![Arc::new(ErrorProbe {
            events: Arc::clone(events),
            fail_after_batch,
            override_body: None,
        })],
    )
}

fn error_override_harness(events: &Arc<Mutex<Vec<String>>>, override_body: Value) -> RouteHarness {
    route_harness(
        events,
        vec![Arc::new(ErrorProbe {
            events: Arc::clone(events),
            fail_after_batch: false,
            override_body: Some(override_body),
        })],
    )
}

fn batch_item(uid: &str, data: &'static [u8]) -> pb::BatchItem {
    pb::BatchItem {
        uid: uid.to_string(),
        data: Bytes::from_static(data),
        ..Default::default()
    }
}

/// Multi-item metadata: an item carrying its own wire meta builds its ctx
/// from it (sequence identity + lifecycle markers), an item without one
/// inherits the outer batch meta, and the item uid always wins as the request
/// id — the meta's own request_id names the logical request, not the item.
#[tokio::test]
async fn batch_items_use_their_own_meta_else_the_outer_base() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let h = route_harness(&events, vec![]);

    let mut outer = route_meta("POST", "/v2/models/probe/infer", &[]);
    outer.sequence_id = Some("outer-seq".to_string());
    let mut own_meta = route_meta("POST", "/v2/models/probe/infer", &[]);
    own_meta.sequence_id = Some("item-seq".to_string());
    own_meta.sequence_start = Some(true);
    own_meta.request_id = "logical-request-id".to_string();

    let mut with_meta = batch_item("item-1", br#"{"include_meta": true}"#);
    with_meta.meta = Some(own_meta);
    let without_meta = batch_item("item-2", br#"{"include_meta": true}"#);

    let response = h
        .state
        .handle_batch(
            "batch-uid".to_string(),
            Some(&outer),
            pb::BatchRequest {
                items: vec![with_meta, without_meta],
            },
        )
        .await;
    let Some(pb::response::Payload::Batch(batch)) = response.payload else {
        panic!("expected a batch response");
    };
    assert_eq!(batch.items.len(), 2);

    let body = |item: &pb::BatchItemResponse| -> Value {
        serde_json::from_slice(&item.data).expect("item body JSON")
    };
    let first = body(&batch.items[0]);
    assert_eq!(first["request_id"], "item-1", "item uid wins as request id");
    assert_eq!(first["sequence_id"], "item-seq");
    assert_eq!(first["sequence_start"], true);
    assert_eq!(first["sequence_end"], Value::Null, "absent marker stays absent");

    let second = body(&batch.items[1]);
    assert_eq!(second["request_id"], "item-2", "item uid wins as request id");
    assert_eq!(
        second["sequence_id"], "outer-seq",
        "a meta-less item inherits the outer batch meta"
    );
    assert_eq!(second["sequence_start"], Value::Null);
}

async fn drive_batch(h: &RouteHarness, items: Vec<pb::BatchItem>) -> pb::BatchResponse {
    let response = h
        .state
        .handle_batch(
            "batch-uid".to_string(),
            Some(&route_meta("POST", "/v2/models/probe/infer", &[])),
            pb::BatchRequest { items },
        )
        .await;
    let Some(pb::response::Payload::Batch(batch)) = response.payload else {
        panic!("expected a batch response");
    };
    batch
}
