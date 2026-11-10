use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt;
use tokio::sync::mpsc;

use lite_server_worker_spike::testkit::echo::{EchoBackend, EchoInput, EchoOutput};
use lite_server_worker_spike::{
    AcceleratorReading, Backend, BackendError, BidiChunk, BidiSender, BidiSession, Callback,
    CallbackFlow, Cancellation, ChangeContext, ChangeOutcome, DecoupledSender, Headers,
    InboundPayload, InboundRequest, Method, MetricsHandle, RequestContext, RequestMeta,
    RouteContext, RouteRequest, ServerProxy, WorkerResponse,
};

struct NoopCallback;

#[async_trait::async_trait]
impl Callback<EchoBackend> for NoopCallback {}

struct RespondCallback;

#[async_trait::async_trait]
impl Callback<EchoBackend> for RespondCallback {
    async fn before_decode_request(
        &self,
        _request: &mut InboundRequest,
        _ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        Ok(CallbackFlow::Respond(
            WorkerResponse::json(&serde_json::json!({"short": "circuit"})).unwrap(),
        ))
    }
}

struct EchoSession;

#[async_trait::async_trait]
impl BidiSession<EchoOutput> for EchoSession {
    async fn on_chunk(
        &mut self,
        chunk: BidiChunk,
        out: &BidiSender<EchoOutput>,
    ) -> Result<(), BackendError> {
        out.send(EchoOutput(chunk.data.len() as i64)).await
    }
}

fn context() -> RequestContext {
    RequestContext::new(RequestMeta::default())
}

fn route_request() -> RouteRequest {
    RouteRequest {
        method: Method::Post,
        path: "/model/echo/ping".to_string(),
        path_params: BTreeMap::new(),
        query: BTreeMap::new(),
        headers: Headers::default(),
        body: Bytes::new(),
        meta: RequestMeta::default(),
    }
}

fn route_context() -> RouteContext {
    RouteContext {
        meta: RequestMeta::default(),
        path_params: BTreeMap::new(),
        query: BTreeMap::new(),
        headers: Headers::default(),
        server: ServerProxy::new("http://127.0.0.1:8080"),
        metrics: MetricsHandle::new(),
        cancellation: Cancellation::default(),
    }
}

#[tokio::test]
async fn optional_surface_defaults_to_unsupported() {
    let mut backend = EchoBackend;
    let ctx = context();

    let (tx, _rx) = mpsc::channel(1);
    let sender = DecoupledSender::new(tx, Cancellation::default());
    let err = backend
        .predict_decoupled(EchoInput(1), &ctx, sender)
        .await
        .unwrap_err();
    assert_eq!(err.status_code(), Some(501));

    // `Box<dyn BidiSession>` is not Debug, so go through `.err()`.
    assert_eq!(backend.bidi(&ctx).err().unwrap().status_code(), Some(501));
    assert_eq!(
        backend
            .prefill(Default::default(), EchoInput(1), &ctx)
            .await
            .unwrap_err()
            .status_code(),
        Some(501)
    );
    assert_eq!(
        backend.step(&mut [], &ctx).await.unwrap_err().status_code(),
        Some(501)
    );
    assert_eq!(
        backend
            .handle_route(route_request(), &route_context())
            .await
            .err()
            .unwrap()
            .status_code(),
        Some(501)
    );

    assert!(backend.routes().is_empty());
    assert!(backend.has_finished(&Default::default(), None, &[], &ctx));
}

#[tokio::test]
async fn stream_default_yields_one_unsupported_error() {
    let backend = EchoBackend;
    let ctx = context();
    let mut stream = backend.stream(EchoInput(1), &ctx);
    let item = stream.next().await.unwrap();
    assert_eq!(item.unwrap_err().status_code(), Some(501));
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn file_change_defaults_to_restart() {
    let mut backend = EchoBackend;
    let metrics = MetricsHandle::new();
    let changed = [std::path::PathBuf::from("weights.bin")];
    let ctx = ChangeContext {
        changed: &changed,
        metrics: &metrics,
    };
    assert_eq!(
        backend.on_file_changed(&changed, &ctx).await.unwrap(),
        ChangeOutcome::RestartRequired
    );
}

#[test]
fn dynamic_edges_are_object_safe() {
    let _callback: Arc<dyn Callback<EchoBackend>> = Arc::new(NoopCallback);
    let _session: Box<dyn BidiSession<EchoOutput>> = Box::new(EchoSession);
}

#[tokio::test]
async fn callback_chain_can_short_circuit() {
    let callback: Arc<dyn Callback<EchoBackend>> = Arc::new(RespondCallback);
    let mut request = InboundRequest {
        payload: InboundPayload::Json(serde_json::json!({"input": 1})),
        meta: RequestMeta::default(),
    };
    let mut ctx = context();

    match callback
        .before_decode_request(&mut request, &mut ctx)
        .await
        .unwrap()
    {
        CallbackFlow::Respond(response) => {
            let body: serde_json::Value = serde_json::from_slice(&response.data).unwrap();
            assert_eq!(body, serde_json::json!({"short": "circuit"}));
        }
        CallbackFlow::Continue => panic!("callback did not short-circuit"),
    }
}

#[tokio::test]
async fn decoupled_sender_respects_cancel() {
    let (tx, mut rx) = mpsc::channel(1);
    let cancellation = Cancellation::default();
    let sender = DecoupledSender::new(tx, cancellation.clone());

    sender.send(EchoOutput(1)).await.unwrap();
    assert_eq!(rx.recv().await, Some(EchoOutput(1)));

    sender.cancel();
    assert!(sender.is_cancelled());
    assert!(sender.send(EchoOutput(2)).await.is_err());
}

#[tokio::test]
async fn bidi_sender_sends_and_errors() {
    let (tx, mut rx) = mpsc::channel(1);
    let sender = BidiSender::new(tx, Cancellation::default());

    sender.send(EchoOutput(7)).await.unwrap();
    assert_eq!(rx.recv().await, Some(EchoOutput(7)));
    assert!(sender
        .error(BackendError::internal("model failed"))
        .await
        .is_err());
}

#[test]
fn metrics_handle_is_available_in_contexts() {
    let metrics = MetricsHandle::new();
    let _ = metrics.register("tokens", lite_server_worker_spike::MetricKind::Counter);
    metrics.report_tokens(2);
    metrics.report_accelerator(AcceleratorReading {
        utilization: 0.5,
        memory_used_bytes: 1024,
    });
    metrics.flush();
    assert_eq!(metrics.specs().len(), 1);
}
