// Fixture sources for worker_parity_e2e.rs, moved out of the test file to
// keep it under the size ratchet. Compiled via include! — not a test target.

/// Custom config keys both echo models read in setup and echo back on
/// `include_config`; written to each version's config.yaml so the Python
/// (`self.config`) and Rust (`WorkerConfig::settings`) views must agree.
const CUSTOM_CONFIG_YAML: &str = "custom:\n  label: parity\n  nested:\n    threshold: 7\n    enabled: true\n  tags: [alpha, beta]\n";

/// Both runtimes must echo the same nested string/number/bool/list values
/// parsed from their version config.yaml.
async fn assert_custom_config_parity(client: &reqwest::Client, base: &str) {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/custom_config.json"))
        .expect("custom_config fixture is valid JSON");
    let request = fixture["request"]["body"].clone();
    for model in ["py_echo", "rust_echo"] {
        let body = unary(
            client,
            base,
            &format!("/v2/models/{model}/infer"),
            request.clone(),
        )
        .await;
        assert_eq!(body, fixture["expect"], "{model} custom config diverged");
    }
}

/// POST a JSON body without following redirects and return the raw response
/// parts the response-helper and tensor fixtures compare: status, headers,
/// and body bytes.
async fn raw_unary(
    base: &str,
    model: &str,
    body: &Value,
) -> (u16, reqwest::header::HeaderMap, bytes::Bytes) {
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("no-redirect client");
    let response = client
        .post(format!("{base}/v2/models/{model}/infer"))
        .json(body)
        .send()
        .await
        .expect("raw unary request");
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    let bytes = response.bytes().await.expect("raw unary body");
    (status, headers, bytes)
}

/// Check one fixture case against both echo models: every `expect` header
/// and the exact body bytes must match, so the Python and Rust runtimes are
/// pinned to the same wire by construction.
async fn assert_raw_cases(base: &str, fixture: &Value) {
    for case in fixture["cases"].as_array().expect("fixture cases") {
        let name = case["name"].as_str().unwrap_or("<unnamed>");
        let body = &case["request"]["body"];
        let expected_status = case["expect"]["status"].as_u64().expect("expect status") as u16;
        let expected_headers = case["expect"]["headers"]
            .as_object()
            .expect("expect headers");
        let expected_body: Vec<u8> = if let Some(text) = case["expect"]["body_text"].as_str() {
            text.as_bytes().to_vec()
        } else {
            case["expect"]["body_bytes"]
                .as_array()
                .expect("expect body_bytes")
                .iter()
                .map(|byte| u8::try_from(byte.as_u64().expect("byte")).expect("byte in 0..=255"))
                .collect()
        };
        for model in ["py_echo", "rust_echo"] {
            let (status, headers, bytes) = raw_unary(base, model, body).await;
            assert_eq!(status, expected_status, "{model}/{name} status");
            for (header, expected) in expected_headers {
                assert_eq!(
                    headers.get(header).and_then(|value| value.to_str().ok()),
                    expected.as_str(),
                    "{model}/{name} header {header}"
                );
            }
            assert_eq!(
                bytes.as_ref(),
                expected_body.as_slice(),
                "{model}/{name} body"
            );
        }
    }
}

/// Both runtimes must turn `respond` probe requests into the same raw
/// text/html/redirect wire: status, content-type, location, and body bytes.
async fn assert_response_helpers_parity(base: &str) {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/response_helpers.json"))
        .expect("response_helpers fixture is valid JSON");
    assert_raw_cases(base, &fixture).await;
}

/// Both runtimes must turn `tensor` probe requests into the same raw binary
/// wire: octet-stream body bytes plus the dtype/shape headers.
async fn assert_tensor_raw_parity(base: &str) {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/tensor_raw.json"))
        .expect("tensor_raw fixture is valid JSON");
    assert_raw_cases(base, &fixture).await;
}

/// Built-in JSON Schema validator parity: both echo runtimes register the
/// same conditional schemas (Python `JsonSchemaValidator` on the model,
/// `worker_backend::JsonSchemaValidator` compiled into the echo-worker), so
/// every fixture case must produce the same status and the same stable error
/// fields (`type`/`code`/`param`) on both. `error.message` is runtime-
/// specific wording — the fixture's normalize list records that — so the
/// shared `message_contains` substrings pin it instead of ignoring it.
async fn assert_json_schema_parity(client: &reqwest::Client, base: &str) {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/json_schema.json"))
        .expect("json_schema fixture is valid JSON");
    for case in fixture["cases"].as_array().expect("fixture cases") {
        let name = case["name"].as_str().unwrap_or("<unnamed>");
        let body = &case["request"]["body"];
        let expect = &case["expect"];
        let expected_status = expect["status"].as_u64().expect("expect status") as u16;
        for model in ["py_echo", "rust_echo"] {
            let response = client
                .post(format!("{base}/v2/models/{model}/infer"))
                .json(body)
                .send()
                .await
                .expect("json schema request");
            let status = response.status().as_u16();
            let headers = response.headers().clone();
            let text = response.text().await.expect("json schema response body");
            assert_eq!(status, expected_status, "{model}/{name} status: {text}");
            if let Some(expected_headers) = expect["headers"].as_object() {
                for (header, expected) in expected_headers {
                    assert_eq!(
                        headers.get(header).and_then(|value| value.to_str().ok()),
                        expected.as_str(),
                        "{model}/{name} header {header}"
                    );
                }
            }
            if let Some(expected_body) = expect.get("body") {
                let wire: Value = serde_json::from_str(&text).expect("JSON response body");
                assert_eq!(&wire, expected_body, "{model}/{name} body");
            }
            if let Some(expected_text) = expect["body_text"].as_str() {
                assert_eq!(text, expected_text, "{model}/{name} body");
            }
            if let Some(expected_error) = expect.get("error") {
                let wire: Value = serde_json::from_str(&text).expect("error JSON body");
                let error = &wire["error"];
                for field in ["type", "code", "param"] {
                    assert_eq!(
                        error[field], expected_error[field],
                        "{model}/{name} error.{field}: {text}"
                    );
                }
                let message = error["message"]
                    .as_str()
                    .unwrap_or_else(|| panic!("{model}/{name} error.message missing: {text}"));
                for needle in expect["message_contains"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                {
                    assert!(
                        message.contains(needle),
                        "{model}/{name} error.message {message:?} misses {needle:?}"
                    );
                }
            }
        }
    }
}

/// Error vocabulary parity: each `error` selector in the fixture drives the
/// matching Python exception or Rust constructor, and the wire status plus
/// `error.type`/`code`/`message` must match exactly on both runtimes.
async fn assert_error_matrix_parity(client: &reqwest::Client, base: &str) {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/error_matrix.json"))
        .expect("error_matrix fixture is valid JSON");
    for case in fixture["cases"].as_array().expect("fixture cases") {
        let name = case["name"].as_str().unwrap_or("<unnamed>");
        let body = &case["request"]["body"];
        let expect = &case["expect"];
        let expected_status = expect["status"].as_u64().expect("expect status") as u16;
        for model in ["py_echo", "rust_echo"] {
            let response = client
                .post(format!("{base}/v2/models/{model}/infer"))
                .json(body)
                .send()
                .await
                .expect("error matrix request");
            let status = response.status().as_u16();
            let text = response.text().await.expect("error matrix response body");
            assert_eq!(status, expected_status, "{model}/{name} status: {text}");
            let wire: Value = serde_json::from_str(&text)
                .unwrap_or_else(|error| panic!("{model}/{name} error JSON {error}: {text}"));
            let error = &wire["error"];
            assert_eq!(
                error["type"], expect["error_type"],
                "{model}/{name} error.type: {text}"
            );
            assert_eq!(
                error["code"], expect["code"],
                "{model}/{name} error.code: {text}"
            );
            assert_eq!(
                error["message"], expect["message"],
                "{model}/{name} error.message: {text}"
            );
        }
    }
}

/// ctx.stage / ctx.stream_stats parity: both echo models expose the stage
/// tags (`include_stage`) and the last closed uni-stream's stats
/// (`include_stream_stats`) through opt-in probes, so the fixture pins the
/// exact values each runtime must produce.
async fn assert_context_stage_stats_parity(client: &reqwest::Client, base: &str, grpc_port: u16) {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/context_stage_stats.json"))
        .expect("context_stage_stats fixture is valid JSON");

    // Unary: predict and encode_response observe their own stage tags.
    let unary_case = &fixture["unary"];
    for model in ["py_echo", "rust_echo"] {
        let body = unary(
            client,
            base,
            &format!("/v2/models/{model}/infer"),
            unary_case["request"].clone(),
        )
        .await;
        assert_eq!(
            body, unary_case["expect"],
            "{model} unary stage probe diverged"
        );
    }

    // Batch: the native batch stage tags every item through predict and
    // encode.
    let batch_case = &fixture["batch"];
    let items: Vec<bytes::Bytes> = batch_case["items"]
        .as_array()
        .expect("batch items")
        .iter()
        .map(|item| bytes::Bytes::from(serde_json::to_vec(item).expect("batch item JSON")))
        .collect();
    let python = grpc_batch_items(grpc_port, "py_echo", items.clone()).await;
    let rust = grpc_batch_items(grpc_port, "rust_echo", items).await;
    assert_eq!(python, rust, "batch stage wire diverged");
    for item in &python {
        assert_eq!(
            item["predict_stage"], batch_case["expect_predict_stage"],
            "batch predict stage diverged: {item}"
        );
        assert_eq!(
            item["encode_stage"], batch_case["expect_encode_stage"],
            "batch encode stage diverged: {item}"
        );
    }

    // Uni-stream: on_stream_close observes the chunk/byte totals. The close
    // hook runs after the terminal frame, so poll the probe until the stats
    // land instead of assuming an ordering the wire does not guarantee.
    let stream_case = &fixture["stream"];
    for model in ["py_echo", "rust_echo"] {
        let chunks = stream(
            client,
            base,
            &format!("/v2/models/{model}/events"),
            stream_case["request"].clone(),
        )
        .await;
        assert_eq!(chunks.len(), 3, "{model} probe stream chunk count");
        let stats = poll_stream_stats(client, base, model).await;
        assert_eq!(
            stats, stream_case["expect_stats"],
            "{model} stream stats diverged"
        );
    }
}

/// CB per-sequence context parity: the fixture's sequences run concurrently
/// against each CB model with different labels, `x-cb-probe` metadata
/// headers, and generation limits, so they share steps in the CB loop while
/// each must observe only its own state label, request metadata, and
/// generated-token history (Python `CBSequence` vs Rust `CBSequence`).
async fn assert_cb_sequence_context_parity(client: &reqwest::Client, base: &str) {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/cb_sequence_context.json"))
        .expect("cb_sequence_context fixture is valid JSON");
    let sequences = fixture["sequences"].as_array().expect("fixture sequences");
    for model in ["py_cb", "rust_cb"] {
        let requests = sequences.iter().map(|case| {
            let mut request = client
                .post(format!("{base}/v2/models/{model}/infer"))
                .json(&case["request"]["body"]);
            for (name, value) in case["request"]["headers"]
                .as_object()
                .expect("fixture request headers")
            {
                request = request.header(name, value.as_str().expect("header value"));
            }
            request.send()
        });
        let responses = futures::future::join_all(requests).await;
        for (case, response) in sequences.iter().zip(responses) {
            let name = case["name"].as_str().unwrap_or("<unnamed>");
            let response = response.expect("cb sequence request");
            assert_eq!(response.status(), 200, "{model}/{name} cb sequence");
            let body: Value = response.json().await.expect("cb sequence JSON");
            assert_eq!(
                body, case["expect"],
                "{model}/{name} cb sequence context diverged"
            );
        }
    }
}

/// Triton sequence-lifecycle parity: the KServe `parameters` markers
/// (`sequence_start` / `sequence_end`, plus `sequence_id`) ride the envelope
/// meta to the worker wire meta and surface through both echo models' typed
/// `include_meta` probe — start, middle, end, and a marker-less request each
/// pin their exact values on both runtimes. The dynamic multi-item batch
/// case is pinned by the engine/worker-runtime/Python unit tests: with
/// `max_batch_size` at 1 there is no deterministic way to force two unary
/// requests into one batch frame here.
async fn assert_sequence_lifecycle_parity(client: &reqwest::Client, base: &str) {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/sequence_lifecycle.json"))
        .expect("sequence_lifecycle fixture is valid JSON");
    let envelope = fixture["envelope"].clone();
    for case in fixture["cases"].as_array().expect("fixture cases") {
        let name = case["name"].as_str().expect("case name");
        let mut body = envelope.clone();
        // An empty parameters object is omitted: the marker-less case must
        // not send a parameters key the echo would reflect back.
        if let Some(parameters) = case["parameters"].as_object().filter(|p| !p.is_empty()) {
            body["parameters"] = Value::Object(parameters.clone());
        }
        for model in ["py_echo", "rust_echo"] {
            let response = client
                .post(format!("{base}/v2/models/{model}/infer"))
                .json(&body)
                .send()
                .await
                .expect("sequence lifecycle request");
            assert_eq!(
                response.status(),
                200,
                "{model}/{name}: {:?}",
                response.text().await
            );
            let wire: Value = response.json().await.expect("sequence lifecycle JSON");
            assert_eq!(
                wire,
                case["expect"],
                "{model}/{name} sequence lifecycle diverged"
            );
        }
    }
}

/// Poll the `include_stream_stats` probe until the close hook has recorded
/// the last uni-stream's stats.
async fn poll_stream_stats(client: &reqwest::Client, base: &str, model: &str) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let body = unary(
            client,
            base,
            &format!("/v2/models/{model}/infer"),
            json!({"include_stream_stats": true}),
        )
        .await;
        if !body["stream_stats"].is_null() {
            return body["stream_stats"].clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{model} stream stats did not land: {body}"
        );
        sleep(Duration::from_millis(50)).await;
    }
}

/// `grpc_batch` with caller-supplied items (the stage probe needs its own).
async fn grpc_batch_items(port: u16, model: &str, items: Vec<bytes::Bytes>) -> Vec<Value> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut client = loop {
        match LiteServerClient::connect(format!("http://127.0.0.1:{port}")).await {
            Ok(client) => break client,
            Err(error) if tokio::time::Instant::now() < deadline => {
                let _ = error;
                sleep(Duration::from_millis(100)).await;
            }
            Err(error) => panic!("connect gRPC: {error}"),
        }
    };
    let request = tonic::Request::new(BatchInferRequest {
        model_name: model.to_string(),
        version: "1".to_string(),
        items,
        headers: Default::default(),
    });
    let response = client
        .batch_infer(request)
        .await
        .expect("batch infer")
        .into_inner();
    response
        .items
        .into_iter()
        .map(|item| serde_json::from_slice(&item.data).expect("batch item JSON"))
        .collect()
}

/// Hook-level early return: both runtimes must stop the callback chain at the
/// selected hook and return the same wire response. The fixture pins each
/// shape (unary, stream, route, batch) on both runtimes.
async fn assert_early_return_parity(client: &reqwest::Client, base: &str, grpc_port: u16) {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/early_return.json"))
        .expect("early_return fixture is valid JSON");
    for case in fixture["cases"].as_array().expect("fixture cases") {
        let name = case["name"].as_str().expect("case name");
        let expect = &case["expect"];
        let expected_status = expect["status"].as_u64().expect("expect status") as u16;
        match case["shape"].as_str().expect("case shape") {
            "unary" => {
                for model in ["py_echo", "rust_echo"] {
                    let response = with_probe_headers(
                        client
                            .post(format!("{base}/v2/models/{model}/infer"))
                            .json(&case["request"]["body"]),
                        &case["request"]["headers"],
                    )
                    .send()
                    .await
                    .expect("early unary request");
                    assert_eq!(
                        response.status().as_u16(),
                        expected_status,
                        "{model}/{name} status"
                    );
                    assert_probe_headers(&response, &expect["headers"], model, name);
                    let body: Value = response.json().await.expect("early unary body");
                    assert_eq!(body, expect["body"], "{model}/{name} body");
                }
            }
            "stream" => {
                for model in ["py_echo", "rust_echo"] {
                    let chunks = probe_stream(
                        client,
                        base,
                        &format!("/v2/models/{model}/events"),
                        &case["request"]["body"],
                        &case["request"]["headers"],
                    )
                    .await;
                    assert_eq!(
                        Value::Array(chunks),
                        expect["chunks"],
                        "{model}/{name} stream chunks"
                    );
                }
            }
            "route" => {
                for model in ["py_routes", "rust_routes"] {
                    let path = case["request"]["path"]
                        .as_str()
                        .expect("route path")
                        .replace("{model}", model);
                    let response = with_probe_headers(
                        client.get(format!("{base}{path}")),
                        &case["request"]["headers"],
                    )
                    .send()
                    .await
                    .expect("early route request");
                    assert_eq!(
                        response.status().as_u16(),
                        expected_status,
                        "{model}/{name} status"
                    );
                    assert_probe_headers(&response, &expect["headers"], model, name);
                    let body: Value = response.json().await.expect("early route body");
                    assert_eq!(body, expect["body"], "{model}/{name} body");
                }
            }
            "batch" => {
                let items: Vec<bytes::Bytes> = case["items"]
                    .as_array()
                    .expect("batch items")
                    .iter()
                    .map(|item| bytes::Bytes::from(serde_json::to_vec(item).expect("item JSON")))
                    .collect();
                let mut headers = std::collections::HashMap::new();
                for (header, value) in case["headers"].as_object().expect("batch headers") {
                    headers.insert(
                        header.clone(),
                        value.as_str().expect("header value").to_string(),
                    );
                }
                for model in ["py_echo", "rust_echo"] {
                    let responses = grpc_batch_items_raw(
                        grpc_port,
                        model,
                        items.clone(),
                        headers.clone(),
                    )
                    .await;
                    assert_eq!(responses.len(), items.len(), "{model}/{name} item count");
                    for item in responses {
                        // Batch items carry the pipeline status ("Ok"); the
                        // HTTP-shaped status_code stays proto3-zero for a
                        // normal item on both runtimes.
                        assert_eq!(
                            item.status.as_ref().map(|status| status.code.as_str()),
                            Some("Ok"),
                            "{model}/{name} item status: {:?}",
                            item.status
                        );
                        let body: Value =
                            serde_json::from_slice(&item.data).expect("early batch item JSON");
                        assert_eq!(body, expect["body"], "{model}/{name} item body");
                        for (header, value) in expect["headers"].as_object().expect("headers") {
                            let actual = item
                                .headers
                                .iter()
                                .find(|(key, _)| key.eq_ignore_ascii_case(header))
                                .map(|(_, value)| value.as_str());
                            assert_eq!(
                                actual,
                                value.as_str(),
                                "{model}/{name} item header {header}: {:?}",
                                item.headers
                            );
                        }
                        for header in expect["absent_headers"]
                            .as_array()
                            .into_iter()
                            .flatten()
                        {
                            let header = header.as_str().expect("absent header name");
                            assert!(
                                !item
                                    .headers
                                    .iter()
                                    .any(|(key, _)| key.eq_ignore_ascii_case(header)),
                                "{model}/{name} item unexpectedly carries {header}: {:?}",
                                item.headers
                            );
                        }
                    }
                }
            }
            other => panic!("unknown early_return shape {other}"),
        }
    }
}

fn with_probe_headers(
    mut request: reqwest::RequestBuilder,
    headers: &Value,
) -> reqwest::RequestBuilder {
    for (name, value) in headers.as_object().into_iter().flatten() {
        request = request.header(name, value.as_str().expect("header value"));
    }
    request
}

fn assert_probe_headers(
    response: &reqwest::Response,
    expected: &Value,
    model: &str,
    case: &str,
) {
    for (name, value) in expected.as_object().expect("expect headers") {
        assert_eq!(
            response.headers().get(name).and_then(|value| value.to_str().ok()),
            value.as_str(),
            "{model}/{case} header {name}"
        );
    }
}

async fn probe_stream(
    client: &reqwest::Client,
    base: &str,
    path: &str,
    body: &Value,
    headers: &Value,
) -> Vec<Value> {
    let response = with_probe_headers(client.post(format!("{base}{path}")).json(body), headers)
        .send()
        .await
        .expect("early stream request");
    let status = response.status();
    let text = response.text().await.expect("early stream body");
    assert_eq!(status, 200, "{path}: {text}");
    text.lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .filter(|data| *data != "[DONE]")
        .map(|data| serde_json::from_str(data).expect("SSE JSON frame"))
        .collect()
}

async fn grpc_batch_items_raw(
    port: u16,
    model: &str,
    items: Vec<bytes::Bytes>,
    headers: std::collections::HashMap<String, String>,
) -> Vec<pb::InferResponse> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut client = loop {
        match LiteServerClient::connect(format!("http://127.0.0.1:{port}")).await {
            Ok(client) => break client,
            Err(_) if tokio::time::Instant::now() < deadline => {
                sleep(Duration::from_millis(100)).await;
            }
            Err(error) => panic!("connect gRPC: {error}"),
        }
    };
    let request = tonic::Request::new(BatchInferRequest {
        model_name: model.to_string(),
        version: "1".to_string(),
        items,
        headers,
    });
    client
        .batch_infer(request)
        .await
        .expect("batch infer")
        .into_inner()
        .items
}

/// Write the main echo model pair (Python + Rust), including the shared
/// custom-config block each runtime parses from its version config.yaml.
fn write_echo_models(repo: &std::path::Path) {
    let python_version = repo.join("py_echo").join("1");
    std::fs::create_dir_all(&python_version).unwrap();
    std::fs::write(python_version.join("model.py"), MODEL_PY).unwrap();
    std::fs::write(python_version.join("config.yaml"), CUSTOM_CONFIG_YAML).unwrap();
    write_rust_model(
        repo,
        "rust_echo",
        &format!("max_batch_size: 1\nbatch_timeout: 0.0\nstream: true\n{CUSTOM_CONFIG_YAML}"),
    );
}

const MODEL_PY: &str = r#"
import numpy as np

from lite_server import Callback, ChatAPI, CompletionAPI, EmbeddingAPI, LitAPI
from lite_server.callbacks import JsonSchemaValidator
from lite_server.exceptions import (
    BadRequestError, ForbiddenError, HTTPException, InternalServerError,
    NotFoundError, ServiceUnavailableError, UnauthorizedError,
)
from lite_server.response import (
    HTMLResponse, PlainTextResponse, RedirectResponse, encode_tensor,
)
from lite_server.chat import (
    ChatChoice, ChatChunk, ChatChunkChoice, ChatDelta, ChatMessage, ChatResponse,
    ChatUsage, CompletionChoice, CompletionChunk, CompletionResponse,
    EmbeddingObject, EmbeddingResponse, EmbeddingUsage,
)

# Conditional probe schemas shared verbatim with the Rust echo-worker
# (parity_schemas) and tests/parity/fixtures/json_schema.json: they
# constrain only requests that opt in via schema_probe (or carry the probed
# property names), so the other parity probes pass through unvalidated.
SCHEMA_INPUT = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "dependentRequired": {"schema_probe": ["prompt"]},
    "properties": {
        "prompt": {"type": "string", "minLength": 1},
        "probe_nested": {
            "type": "object",
            "properties": {
                "tags": {"type": "array", "items": {"type": "string"}}
            },
        },
    },
}
SCHEMA_OUTPUT = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "properties": {"probe_result": {"type": "string"}},
}


class Audit(Callback):
    # Stats of the last closed uni-stream, echoed by the
    # include_stream_stats probe (parity: the Rust echo-worker's
    # EchoCallbacks records the same into shared state).
    last_stream_stats = None

    def _mark(self, ctx, name):
        events = ctx.state.setdefault("audit", [])
        events.append(name)
        ctx.response_headers["x-callback-events"] = ",".join(events)

    def before_decode_request(self, ctx):
        self._mark(ctx, "before_decode_request")
        if ctx.meta.headers.get("x-early-hook") == "before_decode_request":
            # Hook-level early return (parity: the Rust echo-worker's
            # CallbackFlow::Respond). The probe header keeps it opt-in.
            return ctx.respond(
                {"early": "before_decode_request"},
                headers={"x-early-return": "before_decode_request"},
            )

    def after_decode_request(self, ctx):
        self._mark(ctx, "after_decode_request")

    def after_predict(self, ctx):
        self._mark(ctx, "after_predict")
        if ctx.meta.headers.get("x-early-hook") == "after_predict":
            return ctx.respond(
                {"early": "after_predict"},
                headers={"x-early-return": "after_predict"},
            )

    def after_encode_response(self, ctx):
        self._mark(ctx, "after_encode_response")

    def on_stream_close(self, ctx, reason):
        if ctx.stream_stats is not None:
            type(self).last_stream_stats = dict(ctx.stream_stats)


class Model(ChatAPI, CompletionAPI, EmbeddingAPI, LitAPI):
    callbacks = (
        Audit(),
        JsonSchemaValidator(input_schema=SCHEMA_INPUT, output_schema=SCHEMA_OUTPUT),
    )
    CHAT_CAPABILITIES = {
        "tools": True,
        "structured_outputs": True,
        "logprobs": True,
    }

    def setup(self, device):
        self._hits = self.register_metric("parity_hits", "counter")
        self._custom = self.config.get("custom")

    def decode_request(self, request, ctx=None):
        if ctx is not None and ctx.meta.headers.get("x-early-stage") == "decode_request":
            # Model-stage early return (parity: the Rust echo-worker returns
            # StageOutcome::Early). Opt-in through the probe header.
            return ctx.respond(
                {"early": "decode_request"},
                headers={"x-early-return": "decode_request"},
            )
        return request

    def metadata(self):
        return {
            "inputs": [{"name": "input", "datatype": "INT64", "shape": [-1]}],
            "outputs": [{"name": "output", "datatype": "INT64", "shape": [-1]}],
        }

    def _report(self):
        self.report_metric(self._hits, 1)
        self.report_accelerator_metrics(
            "cpu:0",
            "cpu",
            utilization_percent=50.0,
            memory_used_bytes=1024,
            memory_total_bytes=2048,
        )

    def predict(self, x, ctx=None):
        if (
            ctx is not None
            and not isinstance(ctx, list)
            and ctx.meta.headers.get("x-early-stage") == "predict"
        ):
            # Model-stage early return (parity: the Rust echo-worker returns
            # StageOutcome::Early from predict).
            return ctx.respond(
                {"early": "predict"},
                headers={"x-early-return": "predict"},
            )
        self._report()
        if isinstance(x, list):
            outputs = []
            for index, item in enumerate(x):
                out = {"output": item["input"] * 2, "batch_size": len(x)}
                if item.get("include_stage"):
                    # Batch stage probe: batch_predict injects the per-item
                    # ctx list; the fallback injects a single ctx.
                    item_ctx = ctx[index] if isinstance(ctx, list) else ctx
                    out["predict_stage"] = item_ctx.stage if item_ctx else None
                outputs.append(out)
            return outputs
        err = x.get("error")
        if isinstance(err, str) and err:
            # Error vocabulary probe shared with the Rust echo-worker and
            # tests/parity/fixtures/error_matrix.json.
            if err == "bad_request":
                raise BadRequestError("bad request")
            if err == "unauthorized":
                raise UnauthorizedError("unauthorized")
            if err == "forbidden":
                raise ForbiddenError("forbidden")
            if err == "not_found":
                raise NotFoundError("not found")
            if err == "internal":
                raise InternalServerError("internal")
            if err == "unavailable":
                raise ServiceUnavailableError("unavailable")
            if err == "not_implemented":
                raise HTTPException(
                    501,
                    "capability is not implemented by this backend",
                    error_type="not_implemented",
                )
            if err == "deadline_exceeded":
                raise HTTPException(
                    504,
                    "deadline exceeded",
                    error_type="server_error",
                    code="deadline_exceeded",
                )
            if err == "model_error":
                raise HTTPException(409, "conflict")
            raise HTTPException(
                400, f"unknown error probe {err}", error_type="invalid_request_error"
            )
        if x.get("reject"):
            raise HTTPException(400, "rejected", error_type="invalid_request_error")
        if x.get("probe_invalid_output"):
            # json_schema parity probe: deliberately violates the compiled
            # output schema (the Rust echo backend returns the same).
            return {"probe_result": 42}
        if x.get("respond") or x.get("tensor") is not None:
            # Response-helper probes pass through untouched so
            # encode_response can build the helper response (parity: the
            # Rust echo backend does the same).
            return x
        value = x.get("input")
        if isinstance(value, bool) or not isinstance(value, int):
            # Mirror the Rust echo backend: a non-integer (or missing)
            # `input` echoes the whole request under `output`.
            output = {"output": x}
        else:
            output = {"output": value * 2}
        if x.get("include_config"):
            output["config"] = self._custom
        if x.get("include_meta"):
            # Typed meta probe (parity: the Rust echo backend echoes the same
            # ctx.meta fields): the sequence identity and lifecycle markers
            # come from the wire meta, never from the x-sequence-id header.
            output["sequence_id"] = ctx.meta.sequence_id
            output["sequence_start"] = ctx.meta.sequence_start
            output["sequence_end"] = ctx.meta.sequence_end
            output["header"] = ctx.meta.headers.get("x-parity-meta")
        if x.get("include_stage"):
            # Stage probe (parity: the Rust echo backend echoes ctx.stage);
            # encode_response adds its own tag when it sees this one.
            output["predict_stage"] = ctx.stage
        if x.get("include_stream_stats"):
            output["stream_stats"] = Audit.last_stream_stats
        return output

    def encode_response(self, output, ctx=None):
        # Opt-in response-helper branches driven by the parity fixtures; the
        # default passthrough below is unchanged.
        if isinstance(output, dict):
            kind = output.get("respond")
            if kind == "text":
                return PlainTextResponse(output.get("content", ""))
            if kind == "html":
                return HTMLResponse(output.get("content", ""))
            if kind == "redirect":
                return RedirectResponse(
                    output["location"], status_code=output.get("status", 302)
                )
            spec = output.get("tensor")
            if spec is not None:
                arr = np.frombuffer(
                    bytes(spec["bytes"]), dtype=np.dtype(spec["dtype"])
                ).reshape(spec["shape"])
                return encode_tensor(arr)
        if isinstance(output, dict) and "predict_stage" in output:
            # Stage probe: an output carrying predict_stage opted in via
            # include_stage, so the encode stage tag rides along.
            output["encode_stage"] = ctx.stage
        return output

    def batch(self, inputs):
        return inputs

    def unbatch(self, outputs):
        return outputs

    async def stream_predict(self, x, ctx=None):
        for index in range(3):
            yield {"chunk": index}

    async def predict_decoupled(self, data, sender, ctx=None):
        for index in range(3):
            await sender.send({"chunk": index})
        await sender.close()

    async def chat(self, request, ctx=None):
        text = request.messages[-1].content
        tool_calls = None
        logprobs = None
        if request.extra.get("logprobs"):
            logprobs = {"content": [{"token": "hi", "logprob": -0.1}]}
        if request.extra.get("tools"):
            content = None
            finish = "tool_calls"
            tool_calls = [{
                "id": "call_1",
                "type": "function",
                "function": {"name": "lookup", "arguments": '{"q":"hi"}'},
            }]
        elif (request.extra.get("response_format") or {}).get("type") == "json_object":
            content = '{"answer":"hi"}'
            finish = "stop"
        else:
            content = f"echo:{text}"
            finish = "stop"
        return ChatResponse(
            id="", created=0, model="",
            choices=[ChatChoice(
                index=0,
                message=ChatMessage(
                    role="assistant", content=content, tool_calls=tool_calls
                ),
                finish_reason=finish,
                logprobs=logprobs,
            )],
            usage=ChatUsage.of(1, 1),
        )

    async def chat_stream(self, request, ctx=None):
        logprobs = None
        if request.extra.get("logprobs"):
            logprobs = {"content": [{"token": "hi", "logprob": -0.1}]}
        if request.extra.get("tools"):
            yield ChatChunk(id="", created=0, model="", choices=[ChatChunkChoice(
                index=0,
                delta=ChatDelta(tool_calls=[{
                    "index": 0,
                    "id": "call_1",
                    "type": "function",
                    "function": {"name": "lookup", "arguments": ""},
                }]),
                logprobs=logprobs,
            )])
            yield ChatChunk(id="", created=0, model="", choices=[ChatChunkChoice(
                index=0,
                delta=ChatDelta(tool_calls=[{
                    "index": 0,
                    "function": {"arguments": '{"q":"hi"}'},
                }]),
                finish_reason="tool_calls",
                logprobs=logprobs,
            )], usage=ChatUsage.of(1, 2))
            return
        structured = (
            (request.extra.get("response_format") or {}).get("type")
            == "json_object"
        )
        for index, content in enumerate(
            ['{"answer":"hi"}', ""] if structured else ["a", "b"]
        ):
            yield ChatChunk(id="", created=0, model="", choices=[ChatChunkChoice(
                index=0,
                delta=ChatDelta(content=content),
                finish_reason="stop" if index == 1 else None,
                logprobs=logprobs,
            )], usage=ChatUsage.of(1, 2) if index == 1 else None)

    async def completion(self, request, ctx=None):
        return CompletionResponse(
            id="", created=0, model="",
            choices=[CompletionChoice(
                index=0, text=f"echo:{request.prompt}", finish_reason="stop")],
            usage=ChatUsage.of(1, 2),
        )

    async def completion_stream(self, request, ctx=None):
        yield CompletionChunk(id="", created=0, model="", choices=[
            CompletionChoice(index=0, text="echo", finish_reason="stop")],
            usage=ChatUsage.of(1, 1))

    async def embeddings(self, request, ctx=None):
        return EmbeddingResponse(
            model="",
            data=[EmbeddingObject(index=0, embedding=[0.1, 0.2])],
            usage=EmbeddingUsage(prompt_tokens=1, total_tokens=1),
        )
"#;

const MODEL_BIDI_PY: &str = r#"
from lite_server import BidiStreamHandler, LitAPI


class Handler(BidiStreamHandler):
    def on_open(self, initial, ctx=None):
        return {"open": initial}

    def on_chunk(self, chunk, ctx=None):
        if isinstance(chunk, dict):
            return {"chunk": chunk.get("text")}
        return {"chunk": chunk}

    def on_close(self, ctx=None):
        return {"closed": True}


class Model(LitAPI):
    def predict(self, x):
        return {"output": x}

    def bidi_stream(self, ctx=None):
        return Handler()
"#;

const MODEL_CB_PY: &str = r#"
from lite_server import LitAPI


class Model(LitAPI):
    def setup(self, device):
        self.limits = {}

    def decode_request(self, request, ctx=None):
        return request

    def predict(self, x):
        return {"output": x}

    def prefill(self, uid, decoded_input, ctx=None):
        self.limits[uid] = decoded_input.get("max_tokens", 3)
        if decoded_input.get("probe_sequence"):
            # Per-sequence parity probe (Rust echo-worker: CbProbe in
            # ctx.state). The label lives only in this sequence's state bag,
            # so step reading it back proves per-sequence attribution.
            ctx.state["cb_probe_label"] = decoded_input.get("label", "")
            ctx.state["cb_probe_rows"] = []

    def step(self, active_sequences):
        tokens = []
        for seq in active_sequences:
            label = seq.state.get("cb_probe_label")
            if label is not None:
                # One row per step: the sequence's own state label, its own
                # request metadata, and its own generated-token count.
                seq.state["cb_probe_rows"].append(
                    [label, seq.meta.headers.get("x-cb-probe"), len(seq.output)]
                )
            tokens.append("tok")
        return tokens

    def has_finished(self, uid, token, generated):
        return len(generated) >= self.limits.get(uid, 3)

    async def encode_response(self, output, ctx=None):
        body = {"count": len(output), "text": " ".join(output), "tokens": output}
        rows = ctx.state.get("cb_probe_rows") if ctx else None
        if rows is not None:
            body["probe"] = rows
        return body
"#;

const MODEL_ROUTE_PY: &str = r#"
from lite_server import Callback, LitAPI, route


class Audit(Callback):
    stream_closes = 0

    def before_decode_request(self, ctx):
        # Route hook-level early return. The probe header keeps the status
        # and lifecycle routes on their normal path; the audit header is
        # always attached so route ctx-header merging is observable.
        ctx.response_headers["x-callback-events"] = "before_decode_request"
        if ctx.meta.headers.get("x-early-hook") == "before_decode_request":
            return ctx.respond(
                {"early": "before_decode_request"},
                headers={"x-early-return": "before_decode_request"},
            )

    def on_stream_close(self, ctx, reason):
        # Match the Rust echo-worker's lifecycle counter without relying on
        # per-request state (which is intentionally scoped to one request).
        type(self).stream_closes += 1


class Model(LitAPI):
    callbacks = (Audit(),)

    def setup(self, device):
        self.ready = True
        self.generation = 0

    def on_file_changed(self, changed):
        self.generation += 1
        return "handled"

    def predict(self, x):
        return {"output": x}

    @route.get("/echo/status")
    def status(self, ctx):
        return {"status": "ok"}

    @route.get("/echo/lifecycle")
    def lifecycle(self, ctx):
        return {
            "ready": self.ready,
            "generation": self.generation,
            "stream_closes": Audit.stream_closes,
        }
"#;
