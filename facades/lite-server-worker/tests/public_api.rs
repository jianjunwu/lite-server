//! Compile-time compatibility check for the published worker facade.
#![allow(clippy::unwrap_used, clippy::expect_used)]

fn _backend<T: lite_server_worker::Backend>() {}
fn _chat_backend<T: lite_server_worker::ChatBackend>() {}

#[test]
fn public_paths_are_stable() {
    let _response: Option<lite_server_worker::WorkerResponse> = None;
    let _error: Option<lite_server_worker::BackendError> = None;
    let _capabilities: Option<lite_server_worker::CapabilitySet> = None;
    let _request: Option<lite_server_worker::ChatRequest> = None;
    let _stop: Option<lite_server_worker::StopSequences> = None;
    let _metrics: Option<lite_server_worker::MetricsHandle> = None;

    // The shared retry vocabulary is reachable at the facade root, and
    // `BackendError::retryable` stays as a shim over `retry_class`.
    let class = lite_server_worker::RetryClass::RetryAfter(2);
    assert_eq!(class.retry_after_secs(), Some(2));
    let err = lite_server_worker::BackendError::unavailable("restarting");
    assert_eq!(err.retry_class(), lite_server_worker::RetryClass::Retryable);
    assert_eq!(err.retryable(), err.retry_class().is_retryable());

    // `SequenceId` and `ErrorKind` are also reachable at the facade root.
    let _sequence: Option<lite_server_worker::SequenceId> = None;
    let _kind = lite_server_worker::ErrorKind::Unavailable;

    // The parsed model-config view rides `WorkerConfig::settings` and is
    // reachable at the facade root.
    let config = lite_server_worker::ModelConfig::new(serde_json::json!({
        "custom": {"threshold": 7},
    }));
    assert_eq!(
        config.get("custom").map(|value| value["threshold"].clone()),
        Some(serde_json::json!(7))
    );
    let worker_config = lite_server_worker::WorkerConfig::default();
    assert!(worker_config.settings.is_empty());

    // The dispatch-scenario marker (Python `ctx.mode`) is reachable at the
    // facade root and defaults to the unary pipeline.
    let context = lite_server_worker::RequestContext::default();
    assert_eq!(context.mode, lite_server_worker::RequestMode::Unary);
    assert_eq!(
        lite_server_worker::RequestMode::Route,
        lite_server_worker::RequestMode::Route
    );
}

/// The `json-schema` opt-in feature exposes the built-in validator callback
/// (Python `lite_server.callbacks.JsonSchemaValidator` parity).
#[cfg(feature = "json-schema")]
#[test]
fn json_schema_validator_is_reachable() {
    let input = serde_json::json!({
        "type": "object",
        "required": ["prompt"],
        "properties": {"prompt": {"type": "string"}},
    });
    let validator = lite_server_worker::JsonSchemaValidator::new(Some(&input), None)
        .expect("a valid schema compiles");
    // The validator is a plain Callback: it registers through the builder's
    // callback list like any other.
    let _callback: std::sync::Arc<dyn lite_server_worker::Callback<PublicApiBackend>> =
        std::sync::Arc::new(validator);

    let bad = serde_json::json!({"type": "not-a-real-type"});
    let error = lite_server_worker::JsonSchemaValidator::new(Some(&bad), None)
        .expect_err("a malformed schema fails at construction");
    assert!(error.to_string().contains("input schema"), "{error}");
}

#[cfg(feature = "json-schema")]
struct PublicApiBackend;

#[cfg(feature = "json-schema")]
impl lite_server_worker::Backend for PublicApiBackend {
    type Input = serde_json::Value;
    type Output = serde_json::Value;
    type BatchedInput = ();
    type BatchedOutput = ();
    const CAPABILITIES: lite_server_worker::CapabilitySet =
        lite_server_worker::CapabilitySet::none();

    async fn decode_request(
        &self,
        _request: lite_server_worker::InboundRequest,
        _ctx: &lite_server_worker::RequestContext,
    ) -> Result<lite_server_worker::StageOutcome<Self::Input>, lite_server_worker::BackendError>
    {
        Ok(lite_server_worker::StageOutcome::Value(
            serde_json::Value::Null,
        ))
    }

    async fn predict(
        &self,
        _input: Self::Input,
        _ctx: &lite_server_worker::RequestContext,
    ) -> Result<lite_server_worker::StageOutcome<Self::Output>, lite_server_worker::BackendError>
    {
        Ok(lite_server_worker::StageOutcome::Value(
            serde_json::Value::Null,
        ))
    }

    async fn encode_response(
        &self,
        _output: Self::Output,
        _ctx: &lite_server_worker::RequestContext,
    ) -> Result<lite_server_worker::WorkerResponse, lite_server_worker::BackendError> {
        Ok(lite_server_worker::WorkerResponse::new(
            bytes::Bytes::new(),
            200,
        ))
    }
}

#[test]
fn response_helpers_are_reachable() {
    // Response shortcuts mirror Python's PlainTextResponse / HTMLResponse /
    // RedirectResponse and `encode_tensor`.
    let text = lite_server_worker::WorkerResponse::text("hello");
    assert_eq!(text.status_code, 200);
    assert_eq!(text.media_type.as_deref(), Some("text/plain"));

    let html = lite_server_worker::WorkerResponse::html("<p>hi</p>");
    assert_eq!(html.media_type.as_deref(), Some("text/html"));

    let redirect = lite_server_worker::WorkerResponse::redirect("/login")
        .with_status(307)
        .with_header("x-custom", "val");
    assert_eq!(redirect.status_code, 307);
    assert_eq!(redirect.headers.get("location"), Some("/login"));
    assert_eq!(redirect.headers.get("x-custom"), Some("val"));

    let tensor = lite_server_worker::encode_tensor(vec![0u8, 159, 255, 128], "|u1", &[2, 2])
        .expect("tensor response");
    assert_eq!(
        tensor.media_type.as_deref(),
        Some("application/octet-stream")
    );
    assert_eq!(
        tensor.headers.get(lite_server_worker::TENSOR_DTYPE_HEADER),
        Some("|u1")
    );
    assert_eq!(
        tensor.headers.get(lite_server_worker::TENSOR_SHAPE_HEADER),
        Some("2,2")
    );
    assert_eq!(tensor.content.as_ref(), &[0u8, 159, 255, 128]);

    assert!(lite_server_worker::encode_tensor(Vec::new(), "<f4", &[]).is_err());
}

#[test]
fn batch_ops_are_reachable() {
    // The Vec impl mirrors Python's non-tensor list fallback: an ordered
    // passthrough in both directions, reusable from `Backend::batch` /
    // `Backend::unbatch`.
    use lite_server_worker::BatchOps;

    let batched = Vec::<u32>::stack(vec![1, 2]).expect("stack");
    assert_eq!(batched, vec![1, 2]);
    assert_eq!(batched.unbatch().expect("unbatch"), vec![1, 2]);

    let empty = Vec::<u32>::stack(Vec::new()).expect("empty stack");
    assert!(empty.unbatch().expect("unbatch").is_empty());

    // The trait path is also stable under the `batch` module.
    fn _stack<T: lite_server_worker::batch::BatchOps<Item = u32>>(items: Vec<u32>) {
        let _ = T::stack(items);
    }
}

/// The `ndarray` opt-in feature adds `numpy.stack` / `list(output)` parity
/// for `ArrayD` and re-exports the crate so downstream impls pin the same
/// version.
#[cfg(feature = "ndarray")]
#[test]
fn ndarray_batch_ops_are_reachable() {
    use lite_server_worker::ndarray::{ArrayD, IxDyn};
    use lite_server_worker::BatchOps;

    let items = vec![
        ArrayD::from_elem(IxDyn(&[2]), 1.0f32),
        ArrayD::from_elem(IxDyn(&[2]), 2.0f32),
    ];
    let batched = ArrayD::stack(items.clone()).expect("stack");
    assert_eq!(batched.shape(), &[2, 2]);
    assert_eq!(batched.unbatch().expect("unbatch"), items);

    // Structured errors, never a panic: shape mismatch on stack and a 0-d
    // unbatch both fail with an internal BackendError.
    let mismatched = vec![
        ArrayD::from_elem(IxDyn(&[2]), 1.0f32),
        ArrayD::from_elem(IxDyn(&[3]), 2.0f32),
    ];
    assert!(ArrayD::stack(mismatched).is_err());
    assert!(ArrayD::from_elem(IxDyn(&[]), 1.0f32).unbatch().is_err());
}

#[test]
fn kserve_tensor_helpers_are_reachable() {
    // Type and function paths, both flat and under `kserve`.
    let _datatype: Option<lite_server_worker::TensorDatatype> = None;
    let _view: Option<lite_server_worker::TensorView> = None;
    let _output: Option<lite_server_worker::TensorOutput> = None;

    let head = serde_json::json!({
        "inputs": [{"name": "a", "shape": [1], "datatype": "FP32"}],
    });
    let mut inputs = std::collections::BTreeMap::new();
    inputs.insert("a".to_string(), bytes::Bytes::from(vec![0u8; 4]));
    let views = lite_server_worker::kserve::parse_inputs(&head, &inputs).unwrap();
    assert_eq!(
        views["a"].datatype(),
        lite_server_worker::TensorDatatype::Fp32
    );

    let output = lite_server_worker::TensorOutput::typed("o", vec![1], [1.0f32]).unwrap();
    let envelope = lite_server_worker::build_response(&[output], Some("r1"));
    assert_eq!(envelope["id"], "r1");

    // The additive error-code builder used by the helpers.
    let err = lite_server_worker::BackendError::bad_request("bad head")
        .with_code(lite_server_worker::kserve::INVALID_TRITON_BINARY_HEAD);
    assert_eq!(err.code(), Some("invalid_triton_binary_head"));
}
