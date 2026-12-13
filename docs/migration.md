# Migration Guide

[中文版](zh/migration.md)

This major release is **deliberately breaking** (D30): no deprecated compatibility
switches, no cross-version migration window. This guide is the per-item old → new
reference. At startup the server runs a **config preflight** that detects legacy
config shapes and logs `warn` lines pointing at the M-entries below
(`config-check` prints them too). Rollback = roll back to the previous tag
(proto is additive-only, so wire compatibility holds in both directions).

| Entry | Phase | Breaking change |
|---|---|---|
| M1 | P-XFF | Client `X-Forwarded-For` / `X-Real-IP` no longer trusted by default |
| M2 | P-CORS | Per-model CORS ACAO single-valued; preflight strictly validated |
| M3 | P5-2 | `x-lite-version` header ignored unless `canary_override` enabled |
| M4 | P7-1 | Admin endpoints are loopback-only when `access_control` is unconfigured |
| M5 | P-TRACE | tonic 0.13 upgrade; OTel requires the `telemetry` cargo feature |
| M6 | P-TRACE | `telemetry.protocol: http` fails at startup; inbound baggage dropped by default |
| M7 | P-WARM | `policies.warmup.dummy_input_ref`/`iterations` removed → `samples` list (config fails to load) |
| M8 | 0.8.0 | `features.*` toggles now enforced; 3 reserved fields removed; `custom_metrics` now opt-in |
| M9 | 0.8.0 | Callback lifecycle hooks renamed (`on_*` → positional `before_*`/`after_*`); duck-typed `pre_setup` removed |
| M10 | 0.8.3 | WebSocket Binary first frame is now raw bytes (was: lossy UTF-8 decoded as JSON) — send JSON as a Text frame |
| M11 | 0.9.0 | Ensemble config schema denies unknown fields (new 0.9.0 fields fail to load on older servers — rolling back 0.9.0→0.8.5 requires rolling back the config too); `$inputs` is a reserved request key on legacy configs; streaming-DAG semantics (see M11 below) |
| M12 | 0.9.0 | `lite_server.helpers.openai` is deprecated; implement the typed `ChatAPI` / `CompletionAPI` / `EmbeddingAPI` surface (see M12 below) |
| M13 | 0.9.0 | `server.max_inflight` defaults to 4096 (was 0 = unlimited); an already-expired deadline fails with 504 BEFORE model dispatch; worker handshake v1 accepted with a deprecation warning (v2 required in 0.10) |
| M14 | 0.9.0 | Rust public API: typed IDs (`SequenceId` has a private field and `new`/`as_u64`; `RequestId`, `ModelId`, `VersionId`, `StreamId`, and `RouteId` have private fields with `try_new`/`as_str`; `WorkerId` has a private `u32` field with `new`/`as_u32`; request context, execution context, and resolved-request fields are typed); no `From<String>`, no public tuple fields; no HTTP/gRPC wire change |
| M15 | 0.9.0 | Rust public API: `CanonicalError` fields are private (construct with `new` + builder, read with accessors); `ApiProtocol`, `ErrorKind`, and `WorkerStatus` are `#[non_exhaustive]` so their matches need a `_` arm; no HTTP/gRPC wire change |
| M16 | 0.9.0 | Rust public API: the engine's internal ports (`WorkerTransport`, `MetricsSink`, `ModelRepository`, `WorkerStreamPort`/`WorkerStreamSession`/`WorkerStreamHandle`) are sealed — only the engine crate may implement them; `HealthReporter` stays open (its implementation lives in transport-grpc); `Backend`/`ChatBackend` stay open to model authors; no HTTP/gRPC wire change |
| M17 | 0.9.0 | Rust public API (additive): `ServerConfig::builder()`/`ServerConfigBuilder` with a validating `build()`; the crate-private `WorkerLaunchSpec` and the request-part structs (`ResolvedRequestParts`, `ExecutionContextParts`) gain checked builders; public fields and `Default` still work; `ServerConfig`/`CorsPolicy` gain `PartialEq`; no HTTP/gRPC wire change |
| M18 | 0.9.0 | Rust public API: `AppError::VersionNotFound`/`VersionAlreadyLoaded` are struct variants with typed `{ model: ModelId, version: VersionId }` fields; the public `AppError`, `QueueError`, `PickError`, `LpmError`, `ConfigPatchError`, `CanaryWeightsError`, `CodecError`, `HandshakeParseError`, and `ArgsError` enums are `#[non_exhaustive]` so their matches need a `_` arm; no HTTP/gRPC wire change |
| M19 | 0.9.0 | Rust public API: `run_server` returns `Result<(), AppError>` instead of a boxed `dyn Error`; `anyhow` stays at the CLI/binary boundary and is no longer a dependency of the engine library; no HTTP/gRPC wire change |
| M20 | 0.9.0 | Rust public API: `RetryClass` moved to the dependency-free `ids` crate and is re-exported unchanged at `client_protocol::RetryClass`; `BackendError` gains `retry_class()` with `retryable()` kept as a shim; the ensemble step retry policy is named `ensemble_step_retry_class`; no retry behavior or HTTP/gRPC wire change |
| M21 | 0.9.0 | Rust public API: accessor renames drop the `get_` prefix (`InferenceQueue::get_outlier_state` → `outlier_state`, `ModelRegistry::get_active_version` → `active_version`, `ModelRegistry::get_strategy` → `strategy`; `WorkerManager::get_outlier_state` → `outlier_state` likewise); common types are re-exported at the `engine` crate root and `AppError` at the `lite_server` root; `Headers::get`/`get_all` keep their names to mirror `http::HeaderMap`; no HTTP/gRPC wire change |
| M22 | 0.9.0 | Rust API documentation: every public fallible item documents `# Errors`, public panic paths document `# Panics`, and `clippy::missing_errors_doc`/`missing_panics_doc` are denied workspace-wide; generated tonic stubs are the only lint exception; no runtime or wire change |
| M23 | 0.9.0 | Rust worker authoring API: `WorkerConfig` gains `settings: ModelConfig` and `RequestContext` gains `mode: RequestMode` (update struct literals); response/tensor helpers, `BatchOps`, and opt-in `json-schema`/`ndarray` features are added; no HTTP/gRPC/worker wire change |
| M24 | 0.9.0 | Rust worker authoring API: `Backend::step` loses its batch-level `_ctx: &RequestContext` parameter (Python parity: `step` takes no ctx); `ActiveSequence` gains per-sequence `ctx`, `meta()`/`state()` accessors, and the `generated` token history; no HTTP/gRPC/worker wire change |
| M25 | 0.9.0 | Rust worker authoring API aligned with Python: `stream`→`stream_predict`, `bidi`→`bidi_stream`/`BidiStreamHandler`, `DecoupledSender`→`ResponseSender`, `ActiveSequence`→`CBSequence`, `RouteSpec`→`RouteDef`, `WorkerResponse.data`→`content`, `Headers::get_all`→`getlist`, `register`/`report`/`report_accelerator`→`*_metric(s)`, `map_error` removed (`on_error` returns `Option<WorkerResponse>`), `ctx.config` is the parsed YAML, and modules move to Python-shaped paths; no protobuf/HTTP/gRPC schema change, but Rust 404/503/501 wire error types change |
| M26 | 0.9.1 | Rust worker authoring API: `decode_request`/`predict` return `Result<StageOutcome<T>, BackendError>` (`Ok(x)` → `Ok(x.into())`); an `Early(WorkerResponse)` skips the remaining stages/hooks; `after_encode_response` takes `&mut RequestContext` and runs before ctx header merge; no protobuf/HTTP/gRPC schema change |
| M27 | 0.9.3 | Prometheus metric prefix unified on `liteserver_` (see M27 below) |
| M28 | 0.9.3 | Worker protocol v3 adds the unary cancel control frame; custom workers must advertise v3 to receive it (see M28 below) |
| M29 | 0.9.3 | Worker error frames carry `error_origin`; an unexpected model exception is sanitized and no longer retried or scored, and a model-authored error is retried only for the transient statuses (see M29 below) |
| M30 | 0.9.3 | Rust typed OpenAI containers gain a flattened `extra` map; `ChatUsage` is no longer `Copy`/`Eq` and `ChatUsage::new` is no longer `const` (see M30 below) |

Non-breaking phases (no action needed): P-MW, P-ENSEMBLE-GRPC, P-FLOW, P-DEADLINE,
P-WARM (pure additions; defaults preserve prior behavior). P-OAI is deferred to 0.9
(not part of this release).

> **Semantics note (P-DEADLINE):** an expired request budget returns **HTTP `504`
> (not `408`)** / gRPC `DEADLINE_EXCEEDED`. `408` would mean "the client was too
> slow sending", which is not the case here — the request was fully received and
> the server-side budget (client-specified via `x-lite-timeout` / `grpc-timeout`,
> or the `server.timeout` fallback) expired while waiting on the worker. The
> existing `InferenceTimeout → 504` mapping is kept deliberately so clients
> alerting on 504 do not silently break. Distinct neighbours: queue-wait timeout
> REJECT → `503` / `Unavailable`; rate limiting → `429` / `RESOURCE_EXHAUSTED`.
> See architecture.md "Deadline Propagation".

> **Semantics note (stream idle reclaim):** `decoupled_idle_timeout_secs`
> defaults to `300` and applies to EVERY streaming mode (regular stream / bidi
> / SSE / WS / custom-route / gRPC). A stream that produces no chunk for that
> long is closed and reclaimed, where previously a stalled stream with no
> client deadline could hang unbounded. This is on by design (a stuck stream
> is recovered instead of leaking). Set `decoupled_idle_timeout_secs: 0` to
> restore the old unbounded-idle behavior.

## M1 — XFF/X-Real-IP no longer trusted (P-XFF)

**What changed:** `client_ip` is now derived from the direct peer address. Client
supplied `X-Forwarded-For` / `X-Real-IP` headers are ignored unless the peer is in
`server.trusted_proxies`. This affects IP-keyed rate limiting, access logs and any
risk control keyed on client IP.

**Migrate:**

```yaml
# old (relied on the client/gateway XFF being trusted implicitly)
server:
  trusted_proxies: []        # default / absent

# new (deployments behind a gateway/LB must declare it)
server:
  trusted_proxies: ["10.0.0.0/8", "192.168.0.0/16"]   # CIDRs or bare IPs of your proxies
```

Malformed entries fail fast at startup. The preflight warns (entry M1) when a model
uses `rate_limit: { key: ip }` while `trusted_proxies` is empty — the tell-tale of a
deployment that relied on XFF.

## M2 — CORS single-valued ACAO + strict preflight (P-CORS)

**What changed:**

1. Multiple `allow_origins` used to be joined into a single (invalid)
   `Access-Control-Allow-Origin` header. Now the request `Origin` is matched
   exactly (or via `*.host` subdomain wildcard) and that one origin is echoed.
2. A preflight (`OPTIONS` + `Access-Control-Request-Method`) only receives CORS
   headers when the origin matches **and** the requested method/headers are all in
   `allow_methods` / `allow_headers`; otherwise it is a bare `204`.
3. `Vary: Origin` is attached to all responses under a configured policy
   (including requests without an `Origin` header).
4. WebSocket handshakes validate `Origin` against the effective policy when CORS
   is configured (CSWSH protection); unconfigured CORS leaves WS to `access_control`.
5. New global `server.cors` policy; per-model `policies.cors` still wins on model
   routes. `allow_credentials: true` + wildcard origin `*` is refused.

**Migrate:**

```yaml
# old (multi origins were joined into one broken ACAO value)
policies:
  cors:
    allow_origins: ["https://a.example", "https://b.example"]

# new — same YAML shape, corrected semantics: each request's Origin is matched
# against the list; no config change required, but *verify* your browser clients
# send one of the listed origins exactly (scheme + host + port).
```

The preflight warns (entry M2) for any multi-origin CORS config so operators
re-confirm intent. Browsers previously "working" by luck of the invalid join may
now be correctly rejected — list every legitimate origin explicitly.

## M3 — `x-lite-version` ignored by default (P5-2)

**What changed:** the `x-lite-version` request header (canary pin override) is
ignored unless explicitly enabled.

**Migrate:**

```yaml
# gray / debug environments only — restore the header's effect
features:
  canary_override: true
```

Production deployments should leave it `false` (clients can no longer pin
themselves onto canary versions).

## M4 — Admin endpoints loopback-only when unconfigured (P7-1)

**What changed:** with no `access_control` configured, admin endpoints (HTTP
`/admin/*`, gRPC Admin service) are reachable **only from loopback** (UDS counts
as loopback). Previously, binding a non-loopback address implicitly exposed admin
("bind = open").

**Migrate (pick one):**

```yaml
# a) key-based admin access control (both protocols, or per-protocol)
access_control:
  admin:
    http: { mode: key, key: x-admin-key, value_env: ADMIN_KEY }
    grpc: { mode: key, key: x-admin-key, value_env: ADMIN_KEY }

# b) keep admin local-only and bind it separately (UDS = this host only)
grpc:
  admin_bind: unix:/var/run/lite-admin.sock
```

Prometheus scraping should move to the dedicated `metrics_port` (not affected by
admin control). The preflight warns (entry M4) on a non-loopback bind with
unconfigured admin access control.

## M5 — tonic 0.13 / telemetry cargo feature (P-TRACE)

**What changed:** the gRPC stack moved to tonic 0.13 (wire-compatible — existing
clients, including Python `liteserver_pb2`, need no change). OpenTelemetry export
is now gated behind a **compile-time cargo feature** plus the runtime switch:

```bash
cargo build --features telemetry        # binary must be built with the feature
```

```yaml
telemetry:
  enabled: true                          # runtime switch (default false, zero cost)
  otlp_endpoint: http://collector:4317
```

A binary built without the feature ignores `telemetry.*` silently by design.

## M6 — telemetry protocol / inbound baggage (P-TRACE hardening)

**What changed:**

1. `telemetry.protocol: http` is **reserved** (OTLP/gRPC only this period). It now
   fails config validation at startup instead of disabling telemetry with a warning.
2. Inbound W3C `baggage` is **untrusted** and dropped by default — it no longer
   flows into the worker request headers. Forward only the keys you mean to trust:

```yaml
telemetry:
  baggage_allowlist: ["tenant", "experiment"]   # default [] = drop all inbound baggage
  baggage_max_entries: 16                        # cap on kept entries
  baggage_max_entry_bytes: 128                   # per-entry key+value byte cap
```

3. `health_admin_sample_ratio` is now honored: health/admin endpoint spans are
   sampled at this independent rate (default `0.0`) so probes do not burn
   collector quota; other endpoints use `sample_ratio`.

## M7 — warmup single-sample fields removed (P-WARM)

**What changed:** `policies.warmup.dummy_input_ref` and `policies.warmup.iterations`
were removed in favor of a `samples` list (multi-shape warmup, Triton
ModelWarmup style). A config.yaml using the old keys **fails to load** with an
error naming this entry — it never silently skips warmup (a silently skipped
warmup quietly brings back the first-request latency spike).

**Migrate:**

```yaml
# old
policies:
  warmup:
    enabled: true
    iterations: 2
    dummy_input_ref: warmup/input.json

# new — one file per input shape/batch, consumed in order
policies:
  warmup:
    enabled: true
    samples:
      - input_ref: warmup/input.json
        iterations: 2
      - input_ref: warmup/batch8.json   # iterations defaults to 1
```

## M8 — feature toggles enforced; reserved fields removed (0.8.0)

**What changed:** the `features.*` toggles were previously declared but ignored
("(reserved)"). They now control real behavior:

- `system_overview`, `benchmarks`, `playground` were **removed** from the
  schema. They never had any effect; leaving them in an old `server.yaml` is
  harmless (unknown keys are ignored), but they no longer appear in generated
  configs.
- `timeline` / `alerts` / `version_compare` now gate their HTTP routes: when
  off, the routes are unmounted (404) and the timeline background sampler is a
  no-op.
- `streaming` is the master switch for SSE + WebSocket routes; `sse` and
  `websocket_streaming` gate their own transport. Turning `streaming` off truly
  unmounts the routes (previously they were always mounted).
- `grpc_streaming` gates the three streaming RPCs (`stream_infer`,
  `decoupled_infer`, `bidi_stream`); when off they return `UNIMPLEMENTED` before
  admission. `batch_infer` (unary) is unaffected.
- `custom_metrics` is now **opt-in** (default `false`): worker-declared custom
  metrics are registered only when this is `true`. Previously they were always
  registered; if your workers declare metrics, set `custom_metrics: true`.

**Migrate:** no action required unless you relied on custom metrics (set
`features.custom_metrics: true`) or on a streaming route being mounted while its
toggle was `false` (set the relevant toggle to `true`).

## M9 — Callback lifecycle hooks renamed; `pre_setup` removed (0.8.0)

**What changed:** the three Callback lifecycle hooks were renamed to positional
`before_*`/`after_*` names, and a fourth was added:

| old (0.7) | new (0.8) | position |
|---|---|---|
| `on_before_setup(config, device)` | `before_setup(config, device)` | before `LitAPI.setup()` |
| `on_after_setup(lit_api)` | `after_setup(lit_api)` | after `setup()` succeeds |
| `on_teardown(lit_api)` | `before_teardown(lit_api)` | before `LitAPI.teardown()` |
| — | `after_teardown(lit_api)` | after `teardown()` succeeds (new; skipped when teardown raises) |

The naming rule is now consistent: stage wrappers use `before_X`/`after_X`;
event handlers keep `on_*` (`on_error`, `on_stream_close`). A callback that
still defines an old name fails at load time with a `RuntimeError` naming the
exact rename — nothing silently stops running.

Two related changes:

- The undocumented duck-typed `pre_setup()` call on `LitAPI` was **removed
  without a load-time error**: a model defining `pre_setup` simply never has it
  called (it overlapped with `before_setup`, the supported position). Move any
  `pre_setup` logic into `setup()` or a `before_setup` callback.
- `LitAPI.teardown()` and the `before_teardown`/`after_teardown` callbacks now
  actually run in production (previously workers were always SIGKILLed before
  Python could run them): on unload/reload/eviction/graceful shutdown the
  worker gets a stop message and `worker_kill_timeout` to finish teardown
  before the SIGKILL fallback. See model-authoring.md `teardown()` for the
  full trigger matrix.

**Migrate:** rename the three hooks per the table; move `pre_setup` logic into
`setup()` or a `before_setup` callback.

## M10 — WebSocket Binary first frame is raw bytes (0.8.3)

**What changed:** on the WS streaming endpoints (`/stream`,
`/decoupled-stream`, and their versioned variants), how the first frame is
interpreted is now decided by the frame *type* alone. In 0.8.2 a Binary first
frame was lossy UTF-8-decoded and had to contain JSON text; it is now treated
as opaque bytes and forwarded to the worker untouched, with the Content-Type
the worker sees normalized to `application/octet-stream` when the upgrade
request carried none or a JSON one (a non-JSON value, e.g. `image/png`, is
kept as payload metadata).

**Migrate:** if your client sends its JSON payload as a **Binary** WS frame,
switch to a Text frame (`ws.send(JSON.stringify(payload))` in browsers,
`Message::Text(...)` in tungstenite). Text-frame clients are unaffected.

Related 0.8.3 additions (non-breaking): h2 bidi validates `open.initial_data`
JSON at the edge (400 instead of a worker-side failure — raw content types
skip validation), and ensemble models accept a raw-bytes root input (see
[Raw Bytes / Tensor Request](protocol.md) → *Ensemble Models*).

## M11 — Ensemble streaming + enhancements (0.9.0)

The 0.9.0 ensemble release adds streaming DAGs (tail streaming, pipeline
streaming, bidi aggregation), enhancements E1-E9 (nesting, output selection,
params, version elasticity, step timeouts, fault tolerance, multi-sink
outputs, named DAG sets, when-conditions, the Python declaration surface)
and MIMO named multi-input/multi-output. Legacy configs and legacy clients
are byte-identical; the new surface is opt-in via config fields.

**What changed / to know:**

- **Rollback convention (D24):** the ensemble schema denies unknown fields.
  A config using 0.9.0 fields (`stream`, `params`, `timeout_secs`,
  `on_error`, `retries`, `when`, `outputs`, `dags`, `dag_selector`,
  `inputs`, `step.outputs`) **fails to load on a 0.8.x server** (fast
  fail — a swallowed `stream:` would silently disable streaming). Rolling
  back 0.9.0 → 0.8.5 therefore requires rolling back the ensemble configs
  that use these fields; the reverse direction needs no config change.
- **`$inputs` reserved key (D14):** a legacy config (no `inputs`
  declaration) receiving a request body with a top-level `$inputs` key now
  gets **400** (was: passed through as an opaque JSON field). Declared
  multi-input configs speak the KServe-envelope wire instead.
- **Streaming DAGs and endpoints (D1):** a DAG containing a streaming step
  is rejected with **400** on unary endpoints ("DAG contains a streaming
  step; use a streaming endpoint") — declare `stream` only when callers use
  streaming endpoints.
- **Bidi aggregation contract (D17):** for ensemble models on WS/h2/gRPC
  bidi endpoints, all client frames are aggregated into a single root
  input — Binary frames concatenate (Content-Type from the first frame),
  text/JSON frames aggregate into a JSON array (a single frame stays a
  plain value), mixed frames are 400. Declared-input models accept a
  single envelope frame (executes immediately, no close signal needed);
  legacy models need the WS `{"type":"close"}` frame (or h2/gRPC
  half-close) to trigger execution. Session-style multi-turn is rejected.
- **Streaming steps bypass the queue:** unary ensemble steps queue
  (bounded by `max_queue_size`); streaming steps use the direct streaming
  path like every other streaming endpoint. Concurrent streaming DAGs are
  bounded globally by `server.max_concurrent_streaming_dags` (default 128
  — rejections are immediate 429, not queued).
- **Deadline expiry mid-stream (D35):** on **every** streaming endpoint
  (plain model or ensemble, SSE / WS / h2 / gRPC), an overall deadline that
  expires while chunks are flowing now terminates the stream with an
  **Error frame** and a clean close (terminal reason `deadline`) —
  previously the stream simply closed without a terminal error. Ensemble
  streaming steps additionally apply their own `timeout_secs` wall-clock
  cap the same way.

Run `lite-server analyze --model <ensemble-model>` to cross-check config
and the optional `dag.py` declaration (drift → LS112).


## M12 — OpenAI typed API replaces the helper (0.9.0)

`lite_server.helpers.openai` is deprecated. Models that opt into the OpenAI
surface should implement the typed mixins from `lite_server`:

- `ChatAPI.chat` / `ChatAPI.chat_stream` for `/v1/chat/completions`;
- `CompletionAPI.completion` / `CompletionAPI.completion_stream` for
  `/v1/completions`;
- `EmbeddingAPI.embeddings` for `/v1/embeddings`.

The server owns request validation, SSE framing, `[DONE]`, usage accounting,
finish reasons, error envelopes, and capability advertisement. A model declares
extra behavior through `CHAT_CAPABILITIES` (`tools`, `structured_outputs`,
`logprobs`, ...) so the handshake cannot overstate what it handles.

The helper remains functional for models that have not migrated, emits a
`DeprecationWarning` on import, and receives no new fields. A model that does
not implement the typed API keeps the legacy path: the server advertises
`openai.chat` only when the model actually overrides one of the methods.

See `examples/28_openai_typed` for a minimal model.

## M13 — In-flight cap default, pre-dispatch deadline, worker handshake v1 deprecation (0.9.0)

Three behavior changes ship together in 0.9.0:

**(a) `server.max_inflight` default is now 4096 (was 0 = unlimited).**

**What changed:** the global in-flight admission cap (P-FLOW) previously
defaulted to `0` (unlimited). It now defaults to `4096`, so a server that
never set the key rejects inference requests beyond 4096 concurrent with
`503` / gRPC `Unavailable` + `Retry-After`. Health/admin endpoints are exempt.

**Who is affected:** deployments that relied on unbounded concurrency and
regularly exceed 4096 in-flight inference requests. Most deployments never
come close and need no action.

**Migrate (restore the old behavior):**

```yaml
server:
  max_inflight: 0        # 0 = unlimited, the pre-0.9.0 default
```

**(b) Unary and batch dispatch now enforce the worker deadline before model
dispatch.**

**What changed:** when a request's resolved deadline
(`x-lite-timeout` / `grpc-timeout` / `server.timeout` fallback) has already
expired by the time the request reaches dispatch, the server returns
`504 Gateway Timeout` / gRPC `DEADLINE_EXCEEDED` **before** invoking the
model. Previously an already-expired request could still run the model and
only fail afterwards. The Rust worker runtime reports the same condition as
the typed `deadline_exceeded` backend error ("request deadline elapsed before
dispatch"), which the core maps to the same 504 / `DEADLINE_EXCEEDED`.

**Who is affected:** clients that sent tight deadlines and relied on the
model still running (e.g. for a side effect) despite the expired budget.
That was never a contract; treat the 504 as "budget exhausted" per the
P-DEADLINE semantics note above. No configuration restores the old behavior.

**(c) Worker protocol v1 handshake is deprecated.**

**What changed:** the core still accepts the legacy v1 worker handshake
(no `protocol_version` / capabilities declaration) for this one release, but
logs a `warn` at worker startup:

```
worker uses the legacy v1 handshake without capabilities; upgrade the worker
to protocol v2 (v1 support is removed in 0.10)
```

**Who is affected:** custom or pinned worker binaries/images that predate the
v2 handshake. The bundled Python worker and the Rust worker runtime already
speak v2 — stock deployments are unaffected.

**Migrate:** rebuild/repin custom workers against a 0.9.0 SDK
(`lite-server-worker` for Rust, `miraserver` for Python) so the handshake
declares `protocol_version: 2` with capabilities. **0.10 will reject v1
workers at startup**, so migrate before upgrading.

## M14 — Typed Rust IDs: private fields and checked construction (0.9.0)

**What changed:** `worker_sdk::SequenceId` (also reachable as
`worker_sdk::sender::SequenceId`) is now `ids::SequenceId`, a newtype with a
private `u64` field. Construct it with `SequenceId::new(value)` and read it
back with `as_u64()` (or the `From<u64>` / `From<SequenceId> for u64`
conversions). The tuple constructor `SequenceId(n)` and public `.0` field
access no longer compile.

`RequestId` is now `ids::RequestId`, reachable as
`lite_server::request_context::RequestId`. Its `String` field is private;
construct it with `RequestId::try_new(value)`, which returns
`Result<_, ids::IdError>` and keeps the existing rule (non-empty, at most 512
bytes, ASCII only). Read it with `as_str()`, `Display`, `AsRef<str>`, or
`Deref<Target = str>`. There is no `From<String>` / `From<&str>` and no
`DerefMut`. `RequestContext.request_id` and the resolved-request fields are
typed `RequestId`; inbound HTTP and gRPC values are validated at ingress and an
invalid or absent value is replaced by a generated UUID v4.

`ModelId` and `VersionId` follow the same shape, reachable as
`lite_server::ids::ModelId` / `lite_server::ids::VersionId`. Their `String`
field is private; construct with `try_new(value)` (returning
`Result<_, ids::IdError>`) and read with `as_str()`, `Display`, `AsRef<str>`,
or `Deref<Target = str>`. Model names allow only ASCII alphanumerics, `_`, and
`-` (1-64 bytes). Versions allow those plus `.`, but reject `..` and a leading
or trailing `.` (1-64 bytes). The engine's resolved-request fields and registry
entries carry these typed values at their boundaries.

`WorkerId`, `StreamId`, and `RouteId` land in 0.9.0 under the same rules: no
`From<String>`, no public tuple fields. `WorkerId` (`lite_server::ids::WorkerId`)
wraps a `u32` with a private field and has `const new(value: u32)` / `as_u32()`
plus the `From<u32>` / `From<WorkerId> for u32` conversions. `StreamId` and
`RouteId` wrap a private `String`; construct with `try_new(value)`, which keeps
the non-empty, ASCII-only, no-control-characters rule and additionally bounds
the value at 128 bytes (`StreamId`) and 512 bytes (`RouteId`). A route may
start with `/` or not; no leading slash is required. Read either with
`as_str()`, `Display`, `AsRef<str>`, or `Deref<Target = str>`, and convert an
owned value with `From<StreamId> for String` / `From<RouteId> for String`.

These types are carried on the public engine surfaces: `ExecutionContext`
`worker_id` / `stream_id`, `RequestHints.direct_worker_id`,
`ResolvedRequest.route`, `WorkerInfo.worker_id`, and
`WorkerTransport::send_stream` / the stream port identities.
`x-lite-worker-id` is still parsed as a raw `u32`; a malformed or
out-of-range pin stays absent. Stream IDs generated by the server keep their
existing `<prefix>-<uuid>` shape.

The wire does not change: inbound HTTP/gRPC fields, protobuf messages
(worker ids stay `u32`, stream/route ids stay `String`), the codec IR, internal
registry/queue map keys, filesystem paths, the core handshake model, and
internal worker-process/IPC comparisons stay in their raw form. A validated
incoming value is parsed into the typed form once at ingress or generation and
carried internally.

**Who is affected:** Rust worker authors and embedders that constructed
`SequenceId(...)` / `RequestId(...)` or read `.0`, and those that assign raw
`u32` / `String` values to the typed engine fields above.

**Migrate:** replace `SequenceId(n)` with `SequenceId::new(n)` and `id.0` with
`id.as_u64()`; replace `RequestId(s)` with `RequestId::try_new(s)?` and
`id.0`/string comparisons with `id.as_str()` or `Display`. Use
`WorkerId::new(n)` / `as_u32()` where a raw worker index used to be passed, and
`StreamId::try_new(s)?` / `RouteId::try_new(s)?` where a validated string was
assigned to the typed fields; read them with `as_str()`.

The core-side parsed handshake (`engine::worker::protocol::WorkerHandshake`)
now carries `status: WorkerHandshakeStatus` instead of a raw `String`, with
`Ready`, `Error`, and an `Other(String)` catch-all that is never ready. The
`legacy: bool` field is gone; call `is_legacy()` (derived from
`protocol_version`) instead. The worker wire JSON is unchanged: `status` stays
the same `"ready"` / `"error"` strings and the v2 schema is byte-identical.

**Wire impact:** none — the HTTP/gRPC protocol is unchanged and protobuf
fields stay `String` / `u32`.

## M15 — `CanonicalError` fields are private; `ApiProtocol`, `ErrorKind`, and `WorkerStatus` are non-exhaustive (0.9.0)

**What changed:** `CanonicalError` (`lite_server::protocol::CanonicalError`)
fields are now private and the struct is `#[non_exhaustive]`. Construct it with
`CanonicalError::new(status, error_type, message)` and the chainable setters
`with_code` / `with_param` / `with_extra` / `with_headers` / `with_from_model` /
`with_log_detail`; read it with `status()` / `error_type()` / `code()` /
`message()` / `param()` / `extra()` / `headers()` / `from_model()` /
`log_detail()`. Struct literals and direct field access no longer compile.

`ApiProtocol` is `#[non_exhaustive]`: a `match` over its variants needs a
wildcard `_` arm. An unknown future variant falls back to Legacy rendering.

`ErrorKind` (`worker_sdk::ErrorKind`, re-exported by `lite-server-worker`) and
`WorkerStatus` (`lite_server::registry::types::WorkerStatus`) are likewise
`#[non_exhaustive]`: a `match` over either enum needs a wildcard `_` arm. For
`WorkerStatus`, treat an unknown future state as not routable (anything other
than `Ready` already is); for `ErrorKind`, an unknown future class is rendered
by the runtime's own wire mapping, so do not hard-code a status for it.

**Who is affected:** Rust code that built `CanonicalError` with a struct
literal, read its fields directly, or exhaustively matched `ApiProtocol`,
`ErrorKind`, or `WorkerStatus`.

**Migrate:**

```rust
// old
let error = CanonicalError {
    status: ErrorStatus::BAD_REQUEST,
    error_type: "invalid_request_error".into(),
    code: Some("invalid_request".into()),
    message: "bad request".into(),
    param: Some("messages".into()),
    extra: None,
    headers: None,
    from_model: false,
    log_detail: "bad request".into(),
};

// new
let error = CanonicalError::new(
    ErrorStatus::BAD_REQUEST,
    "invalid_request_error",
    "bad request",
)
.with_code("invalid_request")
.with_param("messages")
.with_log_detail("bad request");
```

Add `_ => ...` to any `match` on `ApiProtocol`, `ErrorKind`, or `WorkerStatus`.

**Wire impact:** none — the rendered HTTP/gRPC error body, status, and code
stay byte-identical.

## M16 — The engine's internal ports are sealed (0.9.0)

**What changed:** the engine's internal outbound ports are sealed with a
private supertrait, so only the engine crate may implement them:
`WorkerTransport` (`lite_server::transport`), `MetricsSink`
(`lite_server::application::ports`), `ModelRepository`
(`lite_server::application::model_repository`), and
`WorkerStreamPort`/`WorkerStreamSession`/`WorkerStreamHandle`
(`lite_server::application::stream_port`). A downstream `impl` of any of
these traits no longer compiles; the traits remain public so callers can
name them and hold `Arc<dyn ...>` values.

Three exceptions stay open by design:

- **`HealthReporter`** (`lite_server::worker`) is not sealed: its
  implementation lives in transport-grpc, and sealing it would force the
  engine to depend on tonic — a layering inversion.
- **`Backend` / `ChatBackend`** (worker-backend, re-exported by
  `lite-server-worker`) stay open because model authors implement them. New
  methods on them must ship with a default implementation or be gated on a
  declared capability, so existing backends keep compiling.

**Who is affected:** Rust code that implemented one of the sealed traits
outside the engine crate. In-tree adapters (the ZMQ client, the Prometheus
metrics sink, the filesystem model repository, and the direct stream
adapter) are unaffected.

**Migrate:** remove the downstream implementation and use the engine's
adapter, or wrap the port value behind your own type instead of implementing
the engine trait.

**Wire impact:** none — this is a Rust API visibility change only; the
HTTP/gRPC wire and the worker protocol are unchanged.



## M17 — `ServerConfigBuilder` and checked construction for launch/request parts (0.9.0)

**What changed:** additive builders and checked constructors. Nothing was
privatized:

- `lite_server::config::ServerConfig` keeps its public fields and `Default`
  and gains `ServerConfig::builder()` plus
  `ServerConfigBuilder::from_config`. Setters cover every public field, and
  `build()` runs the same server-side structural checks as
  `Config::validate` — TLS cert/key pairing, mTLS prerequisites, TLS vs.
  `unix:` host exclusivity, `tls_min_version` values, and trusted-proxy CIDR
  parsing — without reading TLS files.
- The engine-internal `WorkerLaunchSpec` gains a crate-private builder whose
  checked `build()` rejects an empty program or an empty argv with a
  structured `LaunchSpecError` instead of a late spawn failure.
- `ResolvedRequestParts` and `ExecutionContextParts`
  (`lite_server::application`) gain builders: the mandatory identity and
  payload fields are constructor arguments, the scheduling fields
  (`ensemble`, `capabilities`, `hints`, deadline, attempt, worker, stream)
  default, and `build()` is infallible because the typed IDs already carry
  their validation.
- `ServerConfig` and `CorsPolicy` now implement `PartialEq`.

**Who is affected:** no one — the change is additive. Existing struct
literals and `ServerConfig::default()` keep working unchanged.

**Migrate:** nothing required. New code may opt into
`ServerConfig::builder()...build()` to fail fast on invalid TLS or CIDR
combinations at construction time.

**Wire impact:** none — the HTTP/gRPC wire and the worker protocol are
unchanged.

## M18 — Structured `VersionNotFound`/`VersionAlreadyLoaded`; public error enums are non-exhaustive (0.9.0)

**What changed:** two related Rust API changes in the engine's error types.

`AppError::VersionNotFound` and `AppError::VersionAlreadyLoaded`
(`lite_server::error::AppError`) changed from tuple variants
(`(String, String)`) to struct variants with typed fields
`{ model: ModelId, version: VersionId }`. The `Display` text
(`model version not found: m/1`, `model version already loaded: m/1`), the
HTTP status/code, and the gRPC mapping are unchanged. Code that constructed
the variants from raw strings can use the new infallible-in-practice helpers
`AppError::version_not_found(model, version)` and
`AppError::version_already_loaded(model, version)`.

The public error enums `AppError` (`lite_server::error`), `QueueError`
(`lite_server::inference_queue`), `PickError` (`lite_server::worker`),
`LpmError` (`lite_server::streaming::lpm`), `ConfigPatchError`
(`lite_server::application::admin`), `CanaryWeightsError`
(`lite_server::application::admin`), `CodecError` (client-protocol),
`HandshakeParseError` (`lite_server::worker::protocol`), and `ArgsError`
(worker-runtime) are now `#[non_exhaustive]`: a `match` over any of them
outside the defining crate needs a wildcard `_` arm. All nine are concrete
`thiserror` errors implementing `std::error::Error`;
`LpmError::Decode` exposes the underlying `prost::DecodeError` and
`ConfigPatchError::App` the wrapped `AppError` through
`std::error::Error::source`, and `QueueError::InvalidWorker` /
`NoLiveWorkers` and the `PickError` variants carry a named `detail: String`
field instead of a positional one. `CodecError::Serialization` and
`HandshakeParseError::Json` expose their `serde_json::Error` causes, and
`ArgsError` uses named `message` / `flag` fields.

Documented exceptions: `AppError::ModelNotFound`, `ModelNotReady`,
`WorkerRecycling`, and the other message-carrying variants keep their
opaque, sanitized `String` payload. Their contents are arbitrary
human-readable context ("m/1", "m has no active version", "upload session
not found"), not identifiers, so they are deliberately NOT narrowed to
`ModelId`/`VersionId` — only variants whose payload is exactly a validated
model/version pair carry typed IDs. `CodecError::Invalid(String)` likewise
stays a tuple carrying the opaque client message because the engine's
`From<CodecError>` bridge destructures it positionally. `BackendError`
(worker-sdk) keeps its hand-written `Display`: it is a
`Clone`/`PartialEq`/`Eq` value type with private fields and no underlying
source.

**Who is affected:** Rust code that constructed or pattern-matched
`AppError::VersionNotFound`/`VersionAlreadyLoaded` positionally, or that
exhaustively matched any of the nine enums outside the defining crate.

**Migrate:**

```rust
// old
AppError::VersionNotFound("m".to_string(), "1".to_string())
match err { AppError::VersionNotFound(m, v) => ... }

// new
AppError::version_not_found("m", "1")
match err {
    AppError::VersionNotFound { model, version } => ...,
    _ => ...,
}
```

Add `_ => ...` to any `match` on `AppError`, `QueueError`, `PickError`,
`LpmError`, `ConfigPatchError`, `CanaryWeightsError`, `CodecError`,
`HandshakeParseError`, or `ArgsError` in downstream crates.

**Wire impact:** none — every `Display` string, HTTP status/error code,
retry classification, and gRPC status mapping is byte-identical; the change
is Rust API shape only.

## M19 — `run_server` returns the concrete `AppError`; `anyhow` is CLI-only (0.9.0)

**What changed:** `lite_server::run_server` changed its return type from
`Result<(), Box<dyn std::error::Error + Send + Sync>>` to
`Result<(), lite_server::error::AppError>`. Configuration-load and
server-run failures use `AppError::Startup`, whose Display is the original
startup text with no added prefix (`Server error: ...` stays byte-identical);
its protocol mapping remains the internal-error row. The blanket
`From<anyhow::Error> for AppError` and
`From<Box<dyn std::error::Error + Send + Sync>> for AppError` bridges were
removed from the engine, and the engine crate no longer depends on
`anyhow`: the library boundary speaks concrete errors, and `anyhow` (or a
boxed error) remains a choice of the CLI/binary process boundary, which is
unaffected.

**Who is affected:** Rust embedders that called `lite_server::run_server`
and matched on, or converted, the boxed error. Callers that only printed or
logged the error (`Display`) keep working unchanged.

**Migrate:**

```rust
// old
let result: Result<(), Box<dyn std::error::Error + Send + Sync>> =
    lite_server::run_server(opts, shutdown_rx);

// new
let result: Result<(), lite_server::error::AppError> =
    lite_server::run_server(opts, shutdown_rx);
```

At a process boundary that still wants a boxed or `anyhow` error, convert
explicitly (`Box::from(err)` / `anyhow::Error::from(err)`) — `AppError`
implements `std::error::Error`.

**Wire impact:** none — the change is Rust API shape only; HTTP/gRPC
responses, status codes, and error text are unchanged.

## M20 — One retry vocabulary: `RetryClass` lives in `ids` (0.9.0)

**What changed:** `RetryClass` (`NotRetryable` / `Retryable` /
`RetryAfter(secs)`) moved from `client-protocol` to the dependency-free
`ids` leaf crate, so the client and worker axes share a single retry
vocabulary. The type is re-exported at its historical path
(`client_protocol::RetryClass` and `client_protocol::error::RetryClass`),
so existing imports keep compiling unchanged. `BackendError` (worker-sdk)
gains `retry_class() -> RetryClass`: a retryable error carrying a parseable
`Retry-After` header classifies as `RetryAfter(seconds)`, any other
retryable error as `Retryable`, and a non-retryable error as
`NotRetryable`; `BackendError::retryable()` remains as a compatibility shim
implemented as `retry_class().is_retryable()`, and `RetryClass` is
re-exported from `worker_sdk` and `lite_server_worker`. The ensemble's step
retry policy is now named `ensemble_step_retry_class` and stays
deliberately narrower than the engine's general `AppError::retry_class`
wire table (only inference timeouts and 5xx model errors retry); the engine
mapping table remains the wire authority.

**Who is affected:** Rust consumers referencing the enum by path — the old
path still resolves, so most code compiles unchanged. Worker authors that
previously read the boolean `retryable()` can call
`BackendError::retry_class()` for the full classification including the
backoff hint.

**Migrate:** no code change required; `use client_protocol::RetryClass`
keeps working, and `ids::RetryClass` is the canonical path going forward.

**Wire impact:** none — retry behavior, backoff hints, and every HTTP/gRPC
response are byte-identical.

## M21 — Accessor renames, crate-root re-exports, and doctest style (0.9.0)

**What changed:** three public engine accessors drop the `get_` prefix per
the Rust API guidelines (`get_` is reserved for cheap interior lookups that
mirror std conventions):

- `InferenceQueue::get_outlier_state` → `InferenceQueue::outlier_state`
- `ModelRegistry::get_active_version` → `ModelRegistry::active_version`
- `ModelRegistry::get_strategy` → `ModelRegistry::strategy`

`WorkerManager::get_outlier_state` (the async streaming-selection variant)
is renamed to `outlier_state` for consistency. `worker_sdk::Headers::get` /
`get_all` deliberately keep their names: they mirror `http::HeaderMap` and
are the one sanctioned exception. There are no deprecated aliases — the old
names are gone.

The `engine` crate root now re-exports the types callers name most often —
`RequestId`, `ModelId`, `VersionId`, `WorkerId`, `StreamId`, `RouteId`,
`SequenceId`, `RetryClass` (all from the `ids` leaf), `AppError`, and
`ServerConfig`/`ServerConfigBuilder` — and the `lite_server` facade
re-exports `AppError` at its root. All module paths stay canonical; the
root paths are additive aliases. The `worker-sdk` root already exported
`SequenceId`, `BackendError`, `ErrorKind`, and `RetryClass`.

The crate-level doctests in `worker-runtime` and `lite-server-worker` now
model the expected style: the `Backend` methods carry small valid echo
bodies instead of `unimplemented!()`, and `main` returns
`Result<(), WorkerError>` and propagates with `?` instead of
`.expect("worker")`. The examples stay `no_run`, so no worker is launched.

**Who is affected:** Rust consumers calling the three renamed accessors —
rename the call sites (behavior is unchanged). The PyO3 test-support method
`PyModelRegistry.get_active_version` keeps its Python-facing name, so
Python callers are unaffected.

**Migrate:**

```rust
// old
let version = registry.get_active_version("m");
let strategy = registry.get_strategy("m");
let outlier = queue.get_outlier_state("m", "1");

// new
let version = registry.active_version("m");
let strategy = registry.strategy("m");
let outlier = queue.outlier_state("m", "1");
```

**Wire impact:** none — method names and re-export paths only; runtime
behavior, the worker protocol, and every HTTP/gRPC response are unchanged.

## M22 — Rustdoc error and panic contracts are enforced (0.9.0)

**What changed:** every public fallible item now documents `# Errors` with
its concrete failure variants/conditions, and public panic paths document
`# Panics` with their exact invariants. Four avoidable engine panics were
replaced with total operations or poison recovery; intentional panics
(signal-handler installation, assertion helpers, infallible serializers)
remain documented. `clippy::missing_errors_doc` and
`clippy::missing_panics_doc` are denied in `[workspace.lints.clippy]`, so CI
rejects regressions. The only lint exception is the generated tonic stub
module, whose methods inherit tonic's `Status` contract.

**Who is affected:** Rust consumers now see the concrete failure and panic
contracts in rustdoc. No API signature or runtime behavior changed.

**Migrate:** nothing required. New public APIs must document their error and
panic conditions to pass clippy.

**Wire impact:** none — documentation and lint policy only.

## M23 — Rust worker authoring parity (0.9.0)

**What changed:** the worker runtime now parses the model `config.yaml`
before setup and exposes it as `WorkerConfig.settings: ModelConfig`.
`RequestContext` also carries a typed `mode: RequestMode` so callbacks can
distinguish unary, batch, route, and streaming payloads. Response/tensor
helpers and `BatchOps` reduce model boilerplate; the built-in JSON Schema
validator and ndarray batching are available through the opt-in
`json-schema` and `ndarray` Cargo features.

**Who is affected:** Rust worker authors who construct `WorkerConfig` or
`RequestContext` with exhaustive struct literals will get a missing-field
compile error. Authors using `Default` or the runtime-provided contexts are
unaffected. Both optional features stay out of the facade's default
dependency tree.

**Migrate:** add `..Default::default()` to existing struct literals, or set
`settings: ModelConfig::default()` and `mode: RequestMode::Unary`
explicitly. See `docs/rust-worker.md` for the new helper APIs. No model
protocol or configuration migration is required.

**Wire impact:** none — SDK/runtime authoring surface only; HTTP, gRPC, and
the worker protobuf contract are unchanged.

## M24 — Rust worker continuous-batching per-sequence context (0.9.0)

**What changed:** `Backend::step` no longer takes the batch-level
`_ctx: &RequestContext` parameter. The value the runtime passed there was
synthesized from the first active sequence, which silently attributed one
sequence's metadata and state to the whole batch. Python has the same rule:
`LitAPI.step(active_sequences)` takes no ctx and the loader rejects a `ctx`
parameter. Instead, `ActiveSequence` now carries the per-sequence view —
`ctx: RequestContext`, `meta()`/`state()` convenience accessors (Python
`CBSequence.meta` / `CBSequence.state`), and `generated: Vec<Bytes>`, the
tokens produced so far (Python `CBSequence.output`). The runtime moves the
generated history into the active view for each step instead of cloning it.

**Who is affected:** Rust worker authors who implement `Backend::step` must
drop the `_ctx` parameter (a compile error points at the exact signature),
and authors who construct `ActiveSequence` literals must use
`ActiveSequence::new(id, input, ctx)` or add the new fields. Backends that
ignore per-sequence context compile unchanged apart from the signature.
`has_finished` and `encode_sequence` keep their signatures and behavior.

**Migrate:** remove the `_ctx: &RequestContext` parameter from `step` and
read per-sequence data from the sequence itself:

```rust
// old
async fn step(&mut self, active: &mut [ActiveSequence<Input>], _ctx: &RequestContext)
    -> Result<Vec<Bytes>, BackendError>
// new
async fn step(&mut self, active: &mut [ActiveSequence<Input>])
    -> Result<Vec<Bytes>, BackendError>
```

**Wire impact:** none — the worker protobuf contract and the client-facing
HTTP/gRPC surfaces are unchanged; only the Rust `Backend` trait signature
and the `ActiveSequence` struct changed.

## M25 — Rust worker authoring API aligned with Python (0.9.0)

**What changed:** Python is the canonical name source for every concept the
two workers share, so the Rust authoring surface now uses Python identifiers
and Python-shaped module paths. The error vocabulary is also corrected to the
shared `tests/parity/error-mapping.json` table. This is folded into the 0.9.0
line (still -rc0) because the Rust authoring surface has no adoption yet, so
no deprecation window is provided.

| Old | New |
|---|---|
| `Backend::stream` | `Backend::stream_predict` |
| `Backend::bidi` → `BidiSession` | `Backend::bidi_stream` → `BidiStreamHandler` |
| `DecoupledSender` | `ResponseSender` (`closed()`/`is_cancelled()`/`cancel()`) |
| `ActiveSequence`, `.id`, `.generated` | `CBSequence`, `.uid`, `.output` |
| `RouteSpec` | `RouteDef` |
| `WorkerResponse.data` | `WorkerResponse.content` |
| `Headers::get_all` | `Headers::getlist` |
| `MetricsHandle::register` / `report` / `report_accelerator` | `register_metric` / `report_metric` / `report_accelerator_metrics` |
| `ChatBackend::capabilities` | `ChatBackend::chat_capabilities` |
| `on_file_changed(changed)` | `on_file_changed(changed_files)` |
| `step(active)` / `has_finished(..., generated)` | `step(active_sequences)` / `has_finished(..., generated_sequence)` |
| `RequestMode` has no string form | `RequestMode::as_str()` (`"unary"`…`"cb"`, `None` for routes) |
| `StreamCloseReason` has no string form | `StreamCloseReason::as_str()` (`"done"`/`"cancel"`/`"error"`) |
| `Callback::on_error()` + `Callback::map_error()` | `on_error(ctx, error) -> Result<Option<WorkerResponse>, BackendError>`; `map_error` is deleted |
| `before_setup(config: &WorkerConfig)` | `before_setup(config: &ModelConfig, device: &str)` |
| `ctx.config.settings` / `ctx.config.device` | `ctx.config` (parsed YAML) / `ctx.device`; launch metadata moves to `ctx.worker` |
| `ChangeContext.changed` | `ChangeContext.changed_files` |
| `ErrorKind::InvalidRequest` / `Unsupported` | `ErrorKind::BadRequest` / `NotImplemented` (plus `Unauthorized`, `Forbidden`, `DeadlineExceeded`) |
| `invalid_request` / `unsupported` constructors | `bad_request` / `not_implemented` (plus `unauthorized`, `forbidden`, `deadline_exceeded`) |
| `BackendError::message()` | `BackendError::detail()` (wire JSON key stays `"message"`) |
| `kind().wire_type()` | `error_type()` (string; `kind()` stays typed) and `with_error_type()` |

Module and proxy moves:

- `lite_server_worker::routes` → `route` (declarations) plus `server_proxy`
  (the loopback client), matching Python's `route.py` / `server_proxy.py`.
- `lite_server_worker::callback` → `callbacks`.
- New Python-named facade modules: `api`, `callbacks`, `context`,
  `exceptions`, `response`, `route`, `server_proxy`, `chat`; Rust-only
  `metrics`, `sender`, `wire`, `scrape`, and `batch` stay. The curated
  `prelude` is the one-line authoring import
  (`use lite_server_worker::prelude::*;`).
- The flat `ServerProxy` methods (`list_models`, `get_model`,
  `query_metric`, `scrape_metrics`, `infer`) are replaced by grouped views:
  `registry().list_loaded()` / `.get(name)`,
  `metrics().query(name, labels)` / `.scrape()`, and
  `inference().infer(model, version, body)`.
- Python's top level now exports `ResponseSender` and the exception classes
  (`HTTPException`, `BadRequestError`, `UnauthorizedError`,
  `ForbiddenError`, `NotFoundError`, `InternalServerError`,
  `ServiceUnavailableError`); module paths still work.

**Who is affected:** Rust worker authors recompile against the new names;
every renamed method, type, field, and module is a compile error, so the
compiler points at each site. Authors that `match` on `ErrorKind` must add
arms for the new variants (`ErrorKind` is `#[non_exhaustive]`, so a wildcard
arm is already required). Python authors are unaffected apart from gaining
top-level imports.

**Migrate:** apply the table above, switch imports to the prelude or the
Python-named modules, move config reads from `ctx.config.settings` to
`ctx.config` (launch metadata to `ctx.worker`, device to `ctx.device`), and
replace `map_error` with an `on_error` override returning
`Some(WorkerResponse)`.

**Wire impact:** no protobuf, HTTP, or gRPC schema change. Observable Rust
worker error types change because they now match the Python/core table:
404 becomes `not_found_error` (was `invalid_request_error`), 503 becomes
`service_unavailable` (was `server_error`), and 501 becomes
`not_implemented` (was `not_implemented_error`); the corresponding stream
gRPC codes follow (`NOT_FOUND`, `UNAVAILABLE`, `FAILED_PRECONDITION`).

## M26 — Rust worker stage early return and terminal hook context (0.9.1)

**What changed:** Python's pipeline lets `decode_request` and `predict`
return a `Response` (or call `ctx.respond()`) to short-circuit the request —
a cache hit is the canonical case. The Rust worker now has the same typed
signal: both stages return `Result<StageOutcome<T>, BackendError>`, where
`StageOutcome::Value(T)` continues the pipeline and
`StageOutcome::Early(WorkerResponse)` ships that response as the result. An
early return is a success, never an error: `on_error` does not fire, and
metrics reported before it still reach the response.

The terminal hook now observes the response before the context headers are
merged: `Callback::after_encode_response` receives `&mut WorkerResponse` and
`&mut RequestContext` and runs ahead of the `ctx.response_headers` merge, so
explicit response headers win. This matches Python's `Pipeline.finalize`.

| Old | New |
|---|---|
| `decode_request(...) -> Result<Self::Input, BackendError>` | `Result<StageOutcome<Self::Input>, BackendError>` |
| `predict(...) -> Result<Self::Output, BackendError>` | `Result<StageOutcome<Self::Output>, BackendError>` |
| `after_encode_response(&mut WorkerResponse, &RequestContext)` | `after_encode_response(&mut WorkerResponse, &mut RequestContext)` |

**Migrate:** a stage that never short-circuits only changes its signature and
wraps the value. `StageOutcome` implements `From<T>`, so `Ok(value)` becomes
`Ok(value.into())` (or `Ok(StageOutcome::Value(value))`):

```rust
// 0.9.0
async fn decode_request(&self, request: InboundRequest, _ctx: &RequestContext)
    -> Result<Self::Input, BackendError>
{
    let input = parse(request.payload)?;
    Ok(input)
}

// 0.9.1
async fn decode_request(&self, request: InboundRequest, ctx: &RequestContext)
    -> Result<StageOutcome<Self::Input>, BackendError>
{
    let input = parse(request.payload)?;
    if let Some(cached) = self.cache.get(&input) {
        return Ok(StageOutcome::Early(cached));
    }
    Ok(input.into())
}
```

A declared `predict_batch` cannot represent an early response, so it must
reject `StageOutcome::Early` explicitly instead of dropping it.

**Semantics:**

- Early from `decode_request` skips the remaining decode hooks, `predict`,
  `encode_response`, and `after_encode_response`; ctx headers still merge.
- Early from `predict` skips `after_predict`, `encode_response`, and
  `after_encode_response`; ctx headers still merge.
- In a batch, an early item is final and skips postprocess. Batch items
  always carry their explicit response headers only; `ctx.response_headers`
  are not merged (Python `_handle_batch` parity).
- In a uni-stream, a decode-stage early ships one chunk and closes with
  `Done` reporting zero generated tokens; a decoupled open counts the
  response as its only chunk.
- Python's `encode_response` can return a `Response` and thereby skip the
  terminal chain; Rust's `encode_response` always returns a
  `WorkerResponse`, so the chain always runs. This is the recorded
  `early_return_encode_response` parity exception (Rust keeps late
  validation/audit hooks effective).

**Who is affected:** Rust worker authors; every `decode_request`/`predict`
implementation and any `after_encode_response` callback that mutates the
context must be updated (compile errors point at each). Python authors are
unaffected.

**Wire impact:** none — the worker protobuf contract, HTTP, and gRPC surfaces
are unchanged.

## M27 — Prometheus metric prefix unified on `liteserver_` (0.9.3)

**What changed:** every native Prometheus family now starts with the
`liteserver_` prefix. The previous `lite_server_` spelling is gone, and no
alias series are emitted.

| Old | New |
|---|---|
| `lite_server_http_request_body_bytes` | `liteserver_http_request_body_bytes` |
| `lite_server_prefill_ms` | `liteserver_prefill_ms` |
| `lite_server_decode_ms` | `liteserver_decode_ms` |
| `lite_server_tokens_generated_total` | `liteserver_tokens_generated_total` |
| `lite_server_tokens_input_total` | `liteserver_tokens_input_total` |
| `lite_server_tokens_output_total` | `liteserver_tokens_output_total` |
| `lite_server_kv_cache_utilization` | `liteserver_kv_cache_utilization` |
| `lite_server_accelerator_utilization_percent` | `liteserver_accelerator_utilization_percent` |
| `lite_server_accelerator_memory_used_bytes` | `liteserver_accelerator_memory_used_bytes` |
| `lite_server_accelerator_memory_total_bytes` | `liteserver_accelerator_memory_total_bytes` |
| `lite_server_accelerator_temperature_celsius` | `liteserver_accelerator_temperature_celsius` |
| `ensemble_streaming_active` | `liteserver_ensemble_streaming_active` |
| `ensemble_autoload_wait_seconds` | `liteserver_ensemble_autoload_wait_seconds` |
| `ensemble_pipeline_chain_depth` | `liteserver_ensemble_pipeline_chain_depth` |
| `ensemble_pipeline_channel_saturation_seconds` | `liteserver_ensemble_pipeline_channel_saturation_seconds` |
| `ensemble_bidi_aggregate_bytes` | `liteserver_ensemble_bidi_aggregate_bytes` |
| `ensemble_bidi_aggregate_seconds` | `liteserver_ensemble_bidi_aggregate_seconds` |

Worker custom metrics follow the same scheme on both the Python and Rust SDK
paths: a metric declared as `<name>` is exported as `liteserver_<name>`, and a
counter exports as `liteserver_<name>_total`. The `_total` suffix is now
idempotent, so a declared name already ending in `_total` is not doubled —
`demo_predictions_total` exports as `liteserver_demo_predictions_total`
(previously `lite_server_demo_predictions_total_total`).

**Migrate:** update every dashboard, Prometheus recording rule, alert rule, and
KEDA/scaler query that referenced a `lite_server_`-prefixed series to the new
`liteserver_` name. The GIE/EPP compatibility namespace `{namespace}:...`
(default namespace `liteserver`) is unchanged and is not part of this rename.
No alias series are emitted, so old queries return no data after the upgrade.

**Who is affected:** operators with dashboards, recording rules, or alerts over
these series, and model authors that declare custom metrics.

**Wire impact:** none — no HTTP, gRPC, or protobuf change; only the Prometheus
series names change.

## M28 — Worker protocol v3: cooperative unary cancellation (0.9.3)

Worker protocol v3 keeps the v2 handshake schema and adds one additive control
frame: `Request.cancel` (`CancelRequest`, field 23). When a unary or batch
waiter is already gone (client disconnect, deadline, or dispatch timeout), the
core sends the in-flight item uid(s) with a reason. The worker marks them and
stops at the next pipeline stage boundary; it never replies to the frame and
never exits.

The core only emits cancel frames to workers whose handshake advertises
`protocol_version >= 3` (the bundled Python worker does). A v2 worker keeps
working unchanged — it simply never receives the frame, so the request runs to
completion. A custom worker that wants the cancellation savings must advertise
v3 and understand the frame; nothing else in the v2 schema changed.

Model-visible behavior is unchanged: a synchronous model call is never
interrupted mid-call, on_error does not run for a cancelled request, and the
cancelled uid's reply is discarded by the core either way.

**Who is affected:** authors of custom workers that hard-code
`protocol_version: 2`; they stay compatible but forgo cancellation until they
move to v3.

**Wire impact:** additive protobuf field and an additive worker-protocol
version; no HTTP or gRPC surface change.

## M29 — Worker error origin classification (0.9.3)

`SingleResponse.error_origin` (field 6) and `BatchItemResponse.error_origin`
(field 7) let a worker say where a failure originated:

- `"model"` — an author-declared `HTTPException` or typed backend error;
- `"internal"` — an unexpected exception in model code;
- `"cancel"` — cooperative cancellation or a deadline;
- `"worker"` — an infrastructure or malformed-response failure.

Absent means legacy behavior. The bundled Python worker and the Rust worker
SDK stamp the field; a custom worker may leave it unset and is unaffected.

The core's retry and outlier-ejection policy follows the origin:

- a 4xx is still forwarded verbatim, unscored, and unretried;
- `"model"` is forwarded verbatim and never scored; it is retried only for
  429/502/503/504 and fails fast otherwise;
- `"internal"` and `"cancel"` are never scored and never retried;
- `"worker"` and an absent 5xx keep today's retry and scoring behavior.

A batch scores the worker only when a failed item has origin `"worker"` or no
origin; model/internal/cancel item failures leave worker health untouched.

Rendering also changes for unexpected model exceptions: they are now
sanitized to HTTP 500 / gRPC `INTERNAL` (streaming already did this), and the
detail plus a full bounded traceback stays in the server log. A
`ValueError`'s text no longer reaches the client; raise an `HTTPException` if
the message is meant for the caller.

**Who is affected:** clients that relied on raw `ValueError` text from unary
or batch failures, and deployments where deterministic model exceptions
previously ejected workers after the configured streak.

**Wire impact:** additive protobuf fields; no HTTP or gRPC schema change.

## M30 — Typed OpenAI extension passthrough (0.9.3)

The typed OpenAI containers now preserve provider extension fields instead of
dropping them. `ChatDelta`, `ChatUsage`, `ChatChunkChoice`, and `ChatChunk`
gain a flattened `extra: Map<String, Value>` (serde `#[serde(flatten)]`);
unknown delta fields (`reasoning_content`, `refusal`, ...) and usage details
(`prompt_tokens_details`, `completion_tokens_details`) now survive the typed
stream and unary response. The Python `ChatDelta`/`ChatUsage`/chunk dataclasses
mirror the map with an empty default.

Because `ChatUsage` can no longer be `Copy`/`Eq` (the map owns `Value`), and
`ChatUsage::new` is no longer `const`, Rust backend authors must:

- construct it with `ChatUsage::new(...)` or
  `ChatUsage { .., ..Default::default() }`;
- replace `Copy` uses with `Clone` and `Eq` comparisons with `PartialEq` or
  field-wise checks.

**Who is affected:** Rust backend authors constructing or copying these typed
containers; typed OpenAI clients that relied on extension fields being dropped
(they now receive them).

**Wire impact:** none — the JSON keys were already legal; this only stops the
typed layer from discarding them. No HTTP, gRPC, or protobuf schema change.
