# W7 SDK spike — findings

Date: 2026-11-10
Status: spike complete; feed the results into W7 and the trait-surface note.

## Exit criteria

| Criterion | Result |
|---|---|
| `Backend` compiles on the pinned toolchain with default methods | yes (1.97.1) |
| Echo backend implements the core pipeline | yes |
| `ScriptedBackend` / `FakeCore` exist | yes (in-process channel) |
| One `unary_json` fixture passes C1 and C2 | yes |
| No `axum` / `tonic` / `zmq` / `lite-server` dependency | yes |
| Dynamic edges (`Callback<B>`, `BidiSession<O>`) are object-safe | yes (compile probes) |

Run it with:

```sh
CARGO_TARGET_DIR=target/w7-spike cargo test --manifest-path spikes/w7-sdk/Cargo.toml
```

## Verified decisions

### 1. `Backend` must be `Send + Sync + 'static`, not `Send + 'static`

The proposed bound is insufficient once the runtime moves a shared backend into
a spawned request task. With `Send` only, `Arc<B>` is not `Send` and the spawned
future fails with `future cannot be sent between threads safely`; the compiler
suggests `B: Sync`. Request tasks need `&B` across awaits, and streaming/bidi
need concurrent requests against the same backend, so requiring `Sync` is the
simpler contract than single-task ownership.

**Decision:** `pub trait Backend: Send + Sync + 'static`.

### 2. Async spelling: RPITIT + `Send`, `async fn` implementations

Every async method returns `impl Future<Output = ...> + Send`; implementations
use plain `async fn` and the compiler checks the future is `Send` against the
trait signature. This keeps the hot path monomorphized (no `#[async_trait]`
boxing) and removes the `async_fn_in_trait` lint concern because the `Send`
bound is explicit.

`#[async_trait]` remains correct for the heterogeneous dynamic edges:
`Callback<B>` and `BidiSession<O>`. Both are object-safe (verified by
`tests/optional_surface.rs::dynamic_edges_are_object_safe`).

### 3. `CAPABILITIES` as a const forces capability variants to be types

`ScriptedBackend` cannot take a runtime capability set without the handshake
contradicting the const. The spike uses marker types (`UnaryOnly`,
`WithCapabilities<const BITS: u32>`) selected at the type level. The parity
suite's negative-capability tests must do the same: instantiate a distinct
backend type, not mutate an instance.

### 4. Default methods with RPITIT work, including borrowed contexts

Default bodies such as `async { Err(BackendError::unsupported("batch")) }`
compile and are `Send` as long as the captured context is `Send + Sync`.
`ChangeContext`/`BatchContext` hold shared references and satisfy this.

### 5. The SDK boundary holds

The crate compiles with `tokio`, `futures`, `bytes`, `serde`, `thiserror`,
`async-trait`, and `tracing` only. No HTTP or transport type leaks into the
trait or the context types.

## Open decisions for W7 / W13-W14

### A. `stream` borrows `&self` but continuous batching needs `&mut self`

`stream<'a>(&'a self, ...) -> BoxStream<'a, ...>` keeps the backend borrowed
for the stream's lifetime, so `prefill` / `step` (`&mut self`) cannot run while
a stream is alive. A backend advertising both `STREAM` and
`CONTINUOUS_BATCHING` needs either:

1. `BoxStream<'static, ...>` and a model that clones/Arc-shares what it needs;
2. interior mutability (`Mutex`/`RefCell`-style) behind `&self`;
3. a documented rule that the two capabilities are mutually exclusive on one
   backend.

**Recommendation:** decide before W13/W14; the spike keeps the proposed
signature so the constraint is visible. The runtime should reject a backend
that advertises both until the choice is made.

### B. `DecoupledSender::close(&self)` cannot synchronously close an mpsc

The spike models `close` as a no-op because the runtime owns the receiver and
drops it when the handler returns. If the SDK needs "close now, fail later
sends", the sender needs interior mutability (`Mutex<Option<Sender>>`) or a
`&mut self` close. **Recommendation:** keep the runtime-owned lifetime and
document `close` as "no further sends expected", or change the signature in
W13; do not box the channel in the hot path.

### C. Headers must preserve insertion order in production

The spike uses `BTreeMap` for determinism. Duplicate/order-sensitive headers
(`set-cookie`) must not be reordered, so the production `Headers` needs an
ordered/duplicate-preserving representation. Not a trait-shape issue, but a
worker-protocol decision for W3.

### D. Fixture kind for C1/C2

The parity suite's `unary_json` example is `kind: "http"`, while C1/C2 consume
worker-protocol requests. The spike feeds the HTTP fixture through the worker
projection (body + headers) and compares the same expected wire response. The
parity note should state that C1/C2 may consume an `http` fixture after
transport decoding, or add a `worker` fixture variant.

### E. Metric registration timing

`MetricsHandle::register` is called during `setup`; the handshake snapshot is
taken afterwards. The spike does not test registration after setup. W7 should
define either "registration after setup is rejected" or "late specs are added
to the next handshake" — the parity suite needs one answer.

## Deliberate spike simplifications

- Handshake is a JSON-adjacent Rust struct; production uses the protobuf v2
  handshake from `lite-server-worker-protocol`.
- `FakeCore` is an in-process `tokio::mpsc` pair, not ZMQ/protobuf.
- `ServerProxy` methods return `unsupported`; production is a pooled loopback
  HTTP client.
- `MetricsHandle` records specs and counters in memory; production owns the
  flush/piggyback channel.
- Only `unary_json` exists; batch/stream/bidi/... fixtures are W8-W19 work.
