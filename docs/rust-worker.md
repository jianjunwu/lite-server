# Rust Worker Backends

[中文版](zh/rust-worker.md)

lite-server runs one process per model version. The process speaks the same
protobuf/ZMQ wire as the Python worker, so the core does not care which
language implements inference. A Rust backend implements the `Backend` trait
and is launched by the runtime.

## Create a project

```bash
lite-server init --template rust my_project
cd my_project
make build
lite-server serve --config server.yaml
```

`make build` compiles the worker and copies the binary into
`model_repo/<model>/1/bin/`. `backend_executable` must stay inside the version
directory: the core rejects absolute paths and `..` segments so a stale model
config cannot execute an arbitrary path.

The generated version config:

```yaml
backend: rust
backend_manifest: worker.toml
backend_executable: bin/my_model
accelerator: cpu
devices: 1
workers_per_device: 1
max_batch_size: 1
batch_timeout: 0.0
stream: false
```

`backend_manifest` names a metadata file inside the version directory
(typically `worker.toml`); `backend_executable` is the binary the supervisor
spawns and respawns.

## The Backend trait

`Backend` is the request pipeline. Every method is async and returns
`BackendError`:

```rust
use lite_server_worker::{
    Backend, BackendError, CapabilitySet, InboundPayload, InboundRequest,
    ProtocolCapabilities, RequestContext, WorkerResponse,
};

impl Backend for MyModel {
    type Input = serde_json::Value;
    type Output = serde_json::Value;
    type BatchedInput = ();
    type BatchedOutput = ();

    const CAPABILITIES: CapabilitySet = CapabilitySet {
        unary: true,
        protocols: ProtocolCapabilities {
            native: true,
            kserve: true,
            openai: false,
        },
        ..CapabilitySet::none()
    };

    async fn decode_request(
        &self,
        request: InboundRequest,
        _ctx: &RequestContext,
    ) -> Result<Self::Input, BackendError> {
        match request.payload {
            InboundPayload::Json(value) => Ok(value),
            InboundPayload::Raw { bytes, .. } => serde_json::from_slice(&bytes)
                .map_err(|e| BackendError::invalid_request(e.to_string())),
            InboundPayload::TritonBinary { head, .. } => Ok(head),
        }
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
        WorkerResponse::json(&output)
            .map_err(|e| BackendError::internal(e.to_string()))
    }
}
```

The trait also has defaulted methods for batch (`batch`/`predict_batch`/
`unbatch`), streaming (`stream`), decoupled streaming
(`predict_decoupled`), bidi (`bidi`), continuous batching
(`prefill`/`step`/`has_finished`), custom routes (`routes`/`route`),
callbacks, metrics, and lifecycle (`setup`/`teardown`/`on_file_changed`).
A defaulted method returns `BackendError::unsupported` until you implement it.

### Capabilities

`CAPABILITIES` is the single source the core validates at load time and
advertises on `/v2` and `/v1/models`. Declare only what the backend serves:
a request for an unadvertised capability is rejected explicitly (501/400)
instead of failing as a runtime 500.

`ProtocolCapabilities` declares which client protocols the backend accepts;
`CapabilitySet::none()` keeps every other flag off. Start narrow and add flags
as the methods are implemented.

## Typed OpenAI: ChatBackend

Models that serve OpenAI chat can implement `ChatBackend` instead of hand-
building wire dictionaries:

```rust
use lite_server_worker::{ChatBackend, ChatRequest, ChatResponse, OpenAiFuture};

impl ChatBackend for MyModel {
    fn chat(
        &self,
        request: ChatRequest,
        _ctx: Option<&RequestContext>,
    ) -> OpenAiFuture<'_, ChatResponse> {
        Box::pin(async move {
            // request.messages / request.model are typed; return typed values.
            Ok(ChatResponse::default())
        })
    }
}
```

`ChatBackend` declares its own `capabilities()` (`stream`, `tools`,
`structured_outputs`, `logprobs`, ...). The runtime merges that declaration
into the handshake, so an adapter that does not parse tools cannot advertise
them. Register it with `WorkerBuilder::new(backend).openai(Arc::new(adapter))`.

The Python equivalent is `lite_server.ChatAPI`; the parity matrix is in
[worker-parity.md](worker-parity.md).

## Errors

Return `BackendError`; the runtime maps it to the protobuf response status. Use
the constructors (`invalid_request`, `not_found`, `unavailable`, `internal`,
`unsupported`, `model_error`) rather than free-form messages so the core can
map the kind to HTTP/gRPC. Panics are contained at the request boundary and
surface as an internal error, but they are not a control-flow mechanism.

## See also

- [Model Authoring](model-authoring.md) — the Python `LitAPI` counterpart.
- [Worker Parity Matrix](worker-parity.md) — every capability and its test tier.
- [Protocol](protocol.md) — the KServe/Triton wire surface.
