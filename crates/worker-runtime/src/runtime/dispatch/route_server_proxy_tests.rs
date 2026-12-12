// Route-handler ServerProxy availability and RequestContext shared-state
// tests, split out of route_callback_tests.rs to keep it under the line
// ratchet. Included by `mod tests` in unary.rs, so it shares that module's
// imports and the route harness helpers (`route_meta`, `single_of`,
// `single_body`).

/// Route backend exposing the runtime-built `RouteContext`, so the tests can
/// observe the loopback proxy and the shared state bag without a live core.
struct ServerProxyProbe;

impl Backend for ServerProxyProbe {
    type Input = ();
    type Output = ();
    type BatchedInput = ();
    type BatchedOutput = ();
    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        custom_routes: true,
        ..CapabilitySet::none()
    };

    async fn decode_request(
        &self,
        _request: InboundRequest,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Input>, BackendError> {
        Ok(StageOutcome::Value(()))
    }

    async fn predict(
        &self,
        _input: Self::Input,
        _ctx: &RequestContext,
    ) -> Result<StageOutcome<Self::Output>, BackendError> {
        Ok(StageOutcome::Value(()))
    }

    async fn encode_response(
        &self,
        _output: Self::Output,
        _ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        WorkerResponse::json(&serde_json::json!({}))
            .map_err(|error| BackendError::internal(error.to_string()))
    }

    async fn handle_route(
        &self,
        request: RouteRequest,
        ctx: &RouteContext,
    ) -> Result<RouteResponse, BackendError> {
        let body = match request.path.as_str() {
            // Report the loopback proxy's availability and the failure a
            // registry call produces, so the test sees the runtime's proxy
            // construction without a live server.
            "/probe/server" => serde_json::json!({
                "available": ctx.server.is_available(),
                "error": ctx
                    .server
                    .registry()
                    .list_loaded()
                    .await
                    .err()
                    .map(|error| error.detail().to_string()),
            }),
            // Echo the typed state entry a callback inserted, proving the
            // handler shares the request's state bag with the callback chain.
            "/probe/state" => serde_json::json!({
                "state": ctx.state.get::<String>().map(|value| (*value).clone()),
            }),
            other => return Err(BackendError::not_found(format!("no route {other}"))),
        };
        let response = WorkerResponse::json(&body)
            .map_err(|error| BackendError::internal(error.to_string()))?;
        Ok(RouteResponse::Unary(response))
    }
}

/// Inserts a typed state entry during `before_decode_request`; the route
/// handler must see it through the shared bag.
struct StateHook;

#[async_trait::async_trait]
impl Callback<ServerProxyProbe> for StateHook {
    async fn before_decode_request(
        &self,
        _request: &mut InboundRequest,
        ctx: &mut RequestContext,
    ) -> Result<CallbackFlow, BackendError> {
        ctx.state.insert(String::from("from-hook"));
        Ok(CallbackFlow::Continue)
    }
}

struct ProxyHarness {
    state: Arc<RuntimeState<ServerProxyProbe>>,
    outbound: Outbound,
    _frames: std::sync::mpsc::Receiver<Vec<u8>>,
    _zmq: zmq::Context,
}

fn proxy_harness(
    callbacks: Vec<Arc<dyn Callback<ServerProxyProbe>>>,
    config: worker_sdk::context::WorkerConfig,
) -> ProxyHarness {
    let state = Arc::new(RuntimeState {
        backend: Arc::new(tokio::sync::RwLock::new(ServerProxyProbe)),
        callbacks: Arc::new(callbacks),
        metrics: MetricsHandle::default(),
        config,
        streams: Mutex::new(HashMap::new()),
        inflight: Mutex::new(HashMap::new()),
        cancel_tombstones: Default::default(),
        pending_commands: Mutex::new(HashMap::new()),
        opening: Mutex::new(HashMap::new()),
        grace_tasks: Default::default(),
        cb: tokio::sync::Mutex::new(None),
        openai: None,
    });
    let (outbound, frames, zmq_context) = crate::runtime::outbound::test_channel(64);
    ProxyHarness {
        state,
        outbound,
        _frames: frames,
        _zmq: zmq_context,
    }
}

async fn proxy_drive_route(h: &ProxyHarness, method: &str, path: &str) -> Outcome {
    h.state
        .handle_route(
            "route-uid".to_string(),
            Some(&route_meta(method, path, &[])),
            pb::SingleRequest {
                data: Bytes::new(),
            },
            &h.outbound,
        )
        .await
}

#[tokio::test]
async fn route_server_proxy_is_explicitly_unavailable_without_server_http() {
    let h = proxy_harness(Vec::new(), worker_sdk::context::WorkerConfig::default());
    let single = single_of(proxy_drive_route(&h, "GET", "/probe/server").await);
    assert_eq!(single.status_code, 200);
    let body = single_body(&single);
    assert_eq!(body["available"], serde_json::json!(false));
    let error = body["error"].as_str().expect("the registry call fails");
    assert!(
        error.contains("--server-http"),
        "the error names the missing flag: {error}"
    );
}

#[tokio::test]
async fn route_server_proxy_is_available_with_server_http() {
    let config = worker_sdk::context::WorkerConfig {
        server_http_base: Some("http://127.0.0.1:1".to_string()),
        ..worker_sdk::context::WorkerConfig::default()
    };
    let h = proxy_harness(Vec::new(), config);
    let single = single_of(proxy_drive_route(&h, "GET", "/probe/server").await);
    assert_eq!(single.status_code, 200);
    let body = single_body(&single);
    assert_eq!(body["available"], serde_json::json!(true));
    // Nothing listens on the port; the failure is a connect error, not the
    // missing-base rejection.
    let error = body["error"].as_str().expect("the registry call fails");
    assert!(!error.contains("--server-http"), "{error}");
}

#[tokio::test]
async fn route_handler_sees_state_inserted_by_callbacks() {
    let h = proxy_harness(
        vec![Arc::new(StateHook)],
        worker_sdk::context::WorkerConfig::default(),
    );
    let single = single_of(proxy_drive_route(&h, "GET", "/probe/state").await);
    assert_eq!(single.status_code, 200);
    assert_eq!(
        single_body(&single),
        serde_json::json!({"state": "from-hook"})
    );
}
