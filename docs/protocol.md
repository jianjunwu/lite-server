# Protocol Compatibility

lite-server's HTTP inference surface speaks the **KServe V2 dataplane** and
the **Triton HTTP protocol** (JSON, raw bytes, and the Triton Binary Tensor
Data Extension), plus a compact **OpenAI-compatible** subset under `/v1`.
This document records the request formats and the intentional deviations
from the reference protocols, for ecosystem clients to compare against.

- [Content-Type Dispatch](#content-type-dispatch)
- [Raw Bytes / Tensor Requests](#raw-bytes--tensor-requests)
- [Triton Binary Tensor Data Extension](#triton-binary-tensor-data-extension)
- [Scheduling Parameters](#scheduling-parameters)
- [Sequence Lifecycle](#sequence-lifecycle)
- [openai-compact](#openai-compact)
- [Model Statistics](#model-statistics)
- [Runtime Logging Control](#runtime-logging-control)
- [Repository Index](#repository-index)
- [Known Deviations from KServe V2 / Triton](#known-deviations-from-kserve-v2--triton)
- [Body Size Limit](#body-size-limit)
- [Error Codes](#error-codes)

## Content-Type Dispatch

| Client sends                | Rust extractor           | Worker receives            |
|-----------------------------|--------------------------|----------------------------|
| `Content-Type` missing      | `RequestBody::Json`      | `ctx.request` = parsed JSON |
| `application/json`          | `RequestBody::Json`      | `ctx.request` = parsed JSON |
| `application/*+json`        | `RequestBody::Json`      | `ctx.request` = parsed JSON |
| `application/octet-stream`  | `RequestBody::Raw`       | `ctx.request` = raw `bytes` |
| Any other value (or garbage)| `RequestBody::Raw`       | `ctx.request` = raw `bytes` |
| `Content-Encoding` present  | **415 Unsupported Media**| —                          |
| `Inference-Header-Content-Length` > 0 | `RequestBody::TritonBinary` | `ctx.request` = parsed JSON head; `ctx.binary_data` = tail views |

JSON requests are zero-copy: the original bytes are forwarded to the worker
byte-identical, without a `Value` → `to_vec` round-trip.

## Raw Bytes / Tensor Requests

HTTP inference endpoints accept **raw bytes** requests when the `Content-Type`
is *not* `application/json` (or its `+json` suffix variants) and no
`Inference-Header-Content-Length` is present — the worker receives the raw
`bytes`.

### Client Examples

#### JSON (unchanged)

```python
import requests

resp = requests.post(
    "http://localhost:8000/v2/models/my-model/predict",
    json={"prompt": "hello", "max_tokens": 100},
)
```

#### Raw Tensor Bytes

```python
import numpy as np
import requests

arr = np.random.rand(1, 3, 224, 224).astype(np.float32)
resp = requests.post(
    "http://localhost:8000/v2/models/vision/predict",
    data=arr.tobytes(),
    headers={
        "Content-Type": "application/octet-stream",
        "x-tensor-dtype": arr.dtype.str,      # e.g. "<f4" (little-endian float32)
        "x-tensor-shape": ",".join(map(str, arr.shape)),
    },
)
```

#### Raw Encoded Media (WAV/JPEG/H.264)

```python
with open("audio.wav", "rb") as f:
    audio_bytes = f.read()

resp = requests.post(
    "http://localhost:8000/v2/models/asr/predict",
    data=audio_bytes,
    headers={
        "Content-Type": "audio/wav",
        "x-media-format": "wav",
    },
)
```

### Worker `decode_request` Paradigm

The worker's `decode_request` receives either parsed JSON or raw bytes,
depending on the Content-Type sent by the client. Use `isinstance` to
branch:

```python
import numpy as np
import math

class MyAPI(LitAPI):
    def decode_request(self, request, ctx):
        if isinstance(request, bytes):
            # Raw bytes path: read shape/dtype from headers (set by client).
            h = ctx.meta.headers
            dtype = np.dtype(h["x-tensor-dtype"])
            shape = tuple(int(d) for d in h["x-tensor-shape"].split(","))
            expected = math.prod(shape) * dtype.itemsize
            if len(request) != expected:
                raise ValueError(
                    f"body {len(request)}B != expected {expected}B for {dtype}{shape}"
                )
            # frombuffer creates a **read-only view** — call .copy() if you
            # need a writable array.
            return np.frombuffer(request, dtype=dtype).reshape(shape)

        # JSON path (existing behaviour, unchanged).
        return request["input"]

    def predict(self, x):
        # x is a numpy array from the raw path, or a dict/text/etc. from JSON.
        ...

    def encode_response(self, output):
        return output
```

#### Key Points

- `np.frombuffer` reinterprets bytes — **length must divide evenly** by
  `dtype.itemsize`, or it raises `ValueError`. Guard with the size check
  shown above.
- **Byte-order mismatches are silent data corruption** — always pass dtype
  via a header (e.g. `x-tensor-dtype`). `dtype.str` carries the `"<"`/`">"`
  prefix.
- **Encoded media (WAV/MP3/JPEG/H.264)** must be decoded with a codec
  (ffmpeg, PIL, etc.), not `frombuffer`. The raw bytes path is for
  *unencoded* tensor data; use the `x-media-format` header (or similar)
  to signal the codec.
- **Shape-constant models** can skip header parsing and use
  `self.input_shape` from `setup()` instead — but dtype byte-order should
  still come from headers, not hardcoded.

### Ensemble Models

Ensemble models accept a raw-bytes root input: the bytes flow to the first
layer untouched, with the request's Content-Type forwarded to the step's
worker. The canonical chain — image bytes in, the first step returns JSON
features, later steps stay JSON — works end to end.

Binary flow is deliberately limited to the two outer edges of the DAG:

| Reference | On binary data | Result |
|---|---|---|
| `$request` (whole) | root binary input | passthrough to the step |
| `$request.field` | — | **400** (bytes have no field semantics) |
| `$stepN` (whole or field) | binary step output | **400** (binary must not flow between steps) |

A step consuming the binary input must declare it as its *only* input —
mixed JSON+binary input sets are rejected with 400. A final step may itself
return binary (a non-JSON `media_type` on the worker response): the HTTP
response then carries the bytes and the worker-declared Content-Type
verbatim, exactly like the unary passthrough. On gRPC the bytes are returned
in `InferResponse.data` (the proto carries no content type; the client knows
the model contract).

## Triton Binary Tensor Data Extension

Multi-tensor binary transport, compatible with the KServe V2 dataplane
(Triton HTTP protocol). The body is a **JSON head + concatenated binary
tail**, split by the `Inference-Header-Content-Length` header:

```http
POST /v2/models/:m/infer
Content-Type: application/octet-stream
Inference-Header-Content-Length: 546      ← JSON head byte count

{"id": "req-1", "inputs": [{"name": "a", "shape": [2], "datatype": "FP32",
  "parameters": {"binary_data_size": 8}}, ...]}   ← 0..N bytes
<binary block for input a: 8 bytes>                  ← N..N+Σ bytes
```

Rules (mirroring Triton / KServe):

- Each input declares its block size via `parameters.binary_data_size`
  (total bytes for that tensor, little-endian row-major). The tail is split
  in **declaration order**.
- **Mixed inputs are legal**: inputs with a JSON `data` array and inputs
  with `binary_data_size` may coexist; Σ counts only the binary ones.
- Σ `binary_data_size` must equal the tail length — mismatch is a **400**.
- Duplicate input names, negative / non-integer sizes, size overflow, a
  header exceeding the body length, or a malformed JSON head are **400**.
- `Inference-Header-Content-Length: 0` falls back to the plain
  `Content-Type` dispatch (raw bytes, unchanged behavior).
- Ensemble models reject Triton Binary requests with a **400** (the
  JSON-head + binary-tail container needs a named-slot container first).
- FP16 / BF16 have no JSON representation in the dataplane — binary is
  their only channel (`datatype: "FP16"` + `binary_data_size`).
- Batch requests do not parse this header (batch items share the first
  item's metadata; no per-item headers on the wire).

### Worker paradigm

```python
import numpy as np

class MyModel(LitAPI):
    def decode_request(self, request, ctx):
        # ctx.request = parsed JSON head dict (the envelope, unmodified)
        # ctx.binary_data = {input name: memoryview} — declaration order
        # memoryview is a zero-copy view; np.frombuffer accepts it directly.
        a = np.frombuffer(ctx.binary_data["a"], dtype=np.float32)  # view, no copy
        return {"a": a, "head": ctx.request}

    def predict(self, x):
        return x["a"].sum()

    def encode_response(self, output):
        return {"sum": float(output)}
```

For BYTES datatype tensors, each element is a 4-byte little-endian length
prefix followed by the content (the prefix is *tensor semantics* — the
server only splits by the declared size; parsing is the worker's job):

```python
def parse_bytes_tensor(mv):
    out = []
    while mv:
        (n,) = struct.unpack("<I", mv[:4])
        out.append(bytes(mv[4 : 4 + n]))
        mv = mv[4 + n :]
    return out
```

When the request is not Triton Binary, `ctx.binary_data` is `None` and
`ctx.request` keeps the existing JSON / raw-bytes behavior unchanged.

### tritonclient end-to-end

`binary_data_output` negotiation + response reassembly (request flag →
binary response → client `as_numpy` values match):

```python
import tritonclient.http as httpclient

client = httpclient.InferenceServerClient(url="localhost:8000")
inp = httpclient.InferInput("input0", [2, 2], "FP32")
inp.set_data_from_numpy(arr)  # binary channel automatically (JSON head + tail)
out = httpclient.InferRequestedOutput("output0", binary_data=True)
resp = client.infer("my-model", [inp], outputs=[out])
result = resp.as_numpy("output0")  # reassembled ndarray, values match
```

Workers build the envelope output with the `lite_server.kserve` helper:

```python
from lite_server.kserve import build_response

def encode_response(self, output, ctx):
    return build_response({"output0": output}, request_id=ctx.meta.request_id)
```

## Scheduling Parameters

Unary `/v2/models/{name}/infer` (and the `/generate` alias) honors the
scheduling controls Triton clients place in the request's top-level
`parameters` object — both in a plain JSON envelope and in the JSON head of
a Triton Binary request:

| `parameters` field | Type | Maps to | Semantics |
|---|---|---|---|
| `timeout` | int64, **microseconds** | `x-lite-timeout` (relative seconds, float) | Per-request deadline budget: `1` = 1µs = `0.000001` s. Must be positive; zero/negative values are ignored. |
| `priority` | int64, non-negative | `x-lite-priority` (internal queue priority) | See the mapping below. |
| `sequence_id` | string or uint64 | `x-sequence-id` | Cross-request worker affinity. Empty string and `0` mean absent; a uint64 is rendered to its decimal string. |
| `sequence_start` | boolean | envelope meta (no header) | Sequence-lifecycle marker: `true` opens a sequence for `sequence_id`. Strict JSON boolean; any other type is ignored independently of `sequence_end`. |
| `sequence_end` | boolean | envelope meta (no header) | Sequence-lifecycle marker: `true` closes the sequence for `sequence_id`. Strict JSON boolean; any other type is ignored independently of `sequence_start`. |

Rules:

- **An explicit header always wins.** A parameter is only mapped when the
  corresponding header is absent — headers are the operator-controlled,
  proxy-visible channel and stay authoritative over the request body.
- **Best-effort, never a rejection.** A field of the wrong JSON type, out of
  range, or unrepresentable as a header value is ignored (that hint is
  absent); the request itself is processed normally. For
  `sequence_start`/`sequence_end` this matters twice over: a non-boolean is
  dropped per field, so `"sequence_start": "yes"` with a boolean
  `sequence_end` still applies the end alone.
- **Ingress scope.** The parameters are read only on the unary path,
  exactly where the equivalent headers are read (deadline resolution,
  request hints, and the worker wire metadata), so the body parameter and
  the header behave identically downstream. Streaming endpoints and gRPC
  add no lifecycle flags; a sequenced request that is dynamically batched
  still carries its markers per item downstream (see
  [Sequence Lifecycle](#sequence-lifecycle)).
- The `/v2` server metadata `extensions` list declares `parameters`.
  `schedule_policy` and `sequence` are **not** declared: the queue policy is
  not client-configurable, and the lifecycle markers do not buy Triton's
  ordered per-sequence scheduler or a same-worker guarantee — see
  [Sequence Lifecycle](#sequence-lifecycle).

**Priority mapping (safety deviation).** Triton orders priority with
*smaller = more urgent* and supports multiple levels; the internal queue
dispatches *larger first* and clamps client-supplied values to ≤ 0 so an
unauthenticated client can only deprioritize itself, never preempt default
traffic. The mapping collapses Triton's two highest levels onto the default
and saturates the rest downward:

| Triton `priority` | Internal priority | Effect |
|---|---|---|
| 0 or 1 | 0 (default) | plain FIFO with default traffic |
| 2 | −1 | behind default traffic |
| 3 | −2 | behind priority 2 |
| … | `-(priority - 1)`, saturating at `i32::MIN` | strictly behind smaller values |

Full Triton priority-level semantics are not claimed — the table above is
the contract.

## Sequence Lifecycle

Unary `/v2` inference (and the `/generate` alias) accepts Triton's
`sequence_start` / `sequence_end` markers in the KServe `parameters` object
and enforces a per-sequence lifecycle in the core. Scope is deliberately
narrow:

- **KServe unary only.** There are no lifecycle headers; the native and
  OpenAI surfaces have no new fields, and gRPC exposes no new public
  lifecycle fields. Streaming, bidi, decoupled, and custom `@route` requests
  carry no lifecycle semantics, and ensemble DAG steps are not
  lifecycle-aware.
- **Not Triton sequence batching.** The core does not run an ordered
  per-sequence scheduler and guarantees no same-worker affinity: the
  `sequence_id` sticky-routing hint remains best effort, so the start,
  middle, and end of one sequence can land on different workers. Worker
  delivery can be retried, so a model's transition handling must be
  idempotent by `sequence_id`. The `/v2` extensions list keeps declaring
  `parameters`, not `sequence`.
- **State.** The lifecycle key is `(model, version, sequence_id)`; the same
  id under another model or version is a different sequence. Entries live in
  per-process memory, bounded by `server.sequence_ttl_secs` and
  `server.max_sequences` (both shared with the affinity map's configuration,
  counted separately from it). There is no live eviction: once the map is
  full, new lifecycle sequences are rejected after expired entries have been
  cleaned up, rather than forgetting live or closed state. A restart drops
  everything, and multi-instance deployments do not share state — clients
  must pin a sequence to one instance for its whole lifetime.
- **Dynamic batching.** A sequenced request carries its markers into the
  batch as per-item metadata (`BatchItem.meta`), so a start, middle, or end
  request still sees its own `sequence_id` / `sequence_start` /
  `sequence_end` in `ctx.meta` inside `predict()`; in batch contexts the
  item `uid` is the request id.

Admission is decided before the request reaches the queue; a successful
terminal worker response commits the transition, and failure, cancellation,
or drop rolls it back:

| Request | Admission | Outcome |
|---|---|---|
| `sequence_start`/`sequence_end` true without a non-empty `sequence_id` | **400** `invalid_parameter_value` | — |
| start on an unknown id | admitted | success commits **Open**; failure, cancel, or drop rolls back to forgotten |
| start+end on an unknown id | admitted | a valid one-request sequence: success commits **Closed** directly; failure rolls back to forgotten |
| plain request (no flags) on an Open id | admitted | refreshes the entry's TTL |
| end on an Open id | admitted | success commits **Closed**; failure rolls back to **Open** so the end can be retried |
| start on an already-Open id | **409** `conflict` | — |
| end on an unknown id | **409** `conflict` | — |
| any request while a start/end for the id is in flight | **409** `conflict` | — |
| any unary request on a live Closed id | **409** `conflict` | the id stays reserved until its TTL elapses |
| lifecycle map at capacity | **503** `queue_full` | same path as a full inference queue |

**Ensembles** reject a request whose envelope carries a true
`sequence_start`/`sequence_end` with **400** before the DAG runs; false,
absent, or plain-`sequence_id` requests keep the historical ensemble
behavior unchanged.

## openai-compact

OpenAI API-compatible compact subset, 5 endpoints (root `/v1`):

| Endpoint | Description |
|---|---|
| `POST /v1/chat/completions` | Chat completion (unary JSON or `stream: true` SSE) |
| `POST /v1/completions` | Text completion (thin-forwarded to the worker) |
| `POST /v1/embeddings` | Embeddings (thin-forwarded to the worker) |
| `GET /v1/models` | Registered model names |
| `GET /v1/models/{model}` | Single model object; missing → 404 (OpenAI shape) |

**The translation layer lives on the worker side**: the server
thin-forwards /v1 — the body is parsed only for the `model`/`stream` fields
(routing + demux) plus SSE frame encoding (`data: {json}` + `data: [DONE]`);
chat request parsing / completion·chunk·embeddings construction live in the
worker-side helper [`lite_server/helpers/openai.py`](../python/lite_server/helpers/openai.py)
(chat→tensor is model semantics; the server cannot translate generically).
`/v1/rerank` is not implemented (not an OpenAI API — see
[Known Deviations](#known-deviations-from-kserve-v2--triton)).

### Worker integration paradigm

```python
from lite_server import LitAPI
from lite_server.helpers.openai import (
    parse_chat_request, build_chat_response, build_chat_chunk,
)


class ChatModel(LitAPI):
    def setup(self, device):
        pass

    def decode_request(self, request, ctx):
        return parse_chat_request(request)   # {messages, model, stream, ...}

    def predict(self, x, ctx):               # stream: false → unary JSON
        reply = my_generate(x["messages"])
        return build_chat_response(reply, model=x["model"],
                                   request_id=ctx.meta.request_id)

    async def stream_predict(self, x, ctx):  # stream: true → SSE per chunk
        for token in my_generate_stream(x["messages"]):
            yield build_chat_chunk(token, model=x["model"])
```

- **`stream: true`** → SSE (`data: {json}` per chunk + `data: [DONE]`); the
  HTTP status is fixed by the first SSE response and mid-stream errors arrive
  in later `data: {"error": {...}}` events (OpenAI SSE convention). A
  mid-stream error event is terminal: the stream ends after it with no
  further `[DONE]`, so clients must treat the error event and the following
  EOF as the end.
- **`stream_options.include_usage`** → a final usage-only chunk. The server
  emits that chunk only when the backend reports token usage; it never
  fabricates zero usage to fill it in, so a stream may end after `[DONE]`
  with no usage chunk. Clients must handle `[DONE]` whether or not a usage
  chunk precedes it.
- **`stream: false`** → unary JSON (`chat.completion` shape).
- Typed chat deltas and usage objects forward unknown fields (provider
  extensions such as `reasoning_content`, `refusal`, `prompt_tokens_details`),
  so vendor data survives both unary and streamed responses.
- Error mapping (OpenAI semantics): 400 invalid_request_error (missing
  `model` / malformed body), 404 model_not_found (model does not exist),
  429/503 follow existing semantics.
- Binary (the WS/h2 bidi own channels) and OpenAI SSE do not interfere.
- `model` lives in the body (not the path) → access log classifies /v1 as
  inference with the path as target; no per-model access log.

## Model Statistics

Triton-compatible per-model inference statistics (the paths tritonclient's
statistics calls target):

| Endpoint | Description |
|---|---|
| `GET /v2/models/{name}/stats` | Statistics for **every loaded version** of the model |
| `GET /v2/models/{name}/versions/{v}/stats` | Statistics for one version |

An unknown model or version is the standard **404** (the unversioned form
never answers an unknown model with an empty `model_stats` list). The
response is the Triton envelope:

```json
{"model_stats": [{
  "name": "my-model", "version": "1",
  "last_inference": 1765267200000,
  "inference_count": 12, "execution_count": 12,
  "inference_stats": {
    "success":       {"count": 10, "ns": 812000000},
    "fail":          {"count": 2,  "ns": 90000000},
    "queue":         {"count": 12, "ns": 45000000},
    "compute_input": {"count": 0,  "ns": 0},
    "compute_infer": {"count": 12, "ns": 700000000},
    "compute_output":{"count": 0,  "ns": 0},
    "cache_hit":     {"count": 0,  "ns": 0},
    "cache_miss":    {"count": 0,  "ns": 0}
  },
  "response_stats": {}, "batch_stats": [], "memory_usage": []
}]}
```

Semantics to rely on:

- `success` / `fail` / `queue` / `compute_infer` are **real measurements**
  (terminal-outcome duration split, queue wait, worker round-trip) — see
  [docs/observability.md](observability.md) for the exact metric each number
  is read from. `compute_infer` is counted **per worker attempt**: a retried
  request contributes one sample per attempt, so it is not per-request
  latency.
- **Unobserved fields are not measurements.** `compute_input`,
  `compute_output`, `cache_hit`, `cache_miss` are always
  `{"count": 0, "ns": 0}`, and `response_stats` / `batch_stats` /
  `memory_usage` are always empty — lite-server does not instrument those
  stages. Clients must not read them as actual zero-cost measurements.
- `last_inference` is the epoch-milliseconds timestamp of the most recent
  request end; `0` means no completed request has been recorded for the
  currently loaded version.
- `stats` is a reserved built-in tail under `/v2/models/{name}/`: a custom
  `@route` declared at the same path is shadowed by the built-in route (same
  rule as `generate` / `generate_stream`, deviation ⑧a). Rename the custom
  route (the warmup example uses `/warmup-stats`).
- The endpoints are classified **Admin** in access control: with no
  `access_control` configuration they are loopback-only, like every other
  admin surface.

## Runtime Logging Control

Triton-shaped runtime control over the **Rust core's** log level (the
`logging` extension in the `/v2` server metadata):

| Endpoint | Description |
|---|---|
| `GET /v2/logging` | The full current logging state |
| `POST /v2/logging` | Partial update; the response is the full merged state |

The state speaks the Triton field subset:

```json
{"log_file": "", "log_info": true, "log_warning": true,
 "log_error": true, "log_verbose_level": 0, "log_format": "default"}
```

Each level maps to exactly one field quadruple:

| Level | `log_info` | `log_warning` | `log_error` | `log_verbose_level` |
|---|---|---|---|---|
| trace | true | true | true | 2 |
| debug | true | true | true | 1 |
| info | true | true | true | 0 |
| warn | false | true | true | 0 |
| error | false | false | true | 0 |
| off | false | false | false | 0 |

Semantics to rely on:

- **Partial merge.** A POST may carry any subset of fields; the rest inherit
  the current state. `log_verbose_level` ≥ 2 normalizes onto trace/2 (the
  response reports 2).
- **Unrepresentable combinations are 400**, never approximated: a severity
  gap (e.g. `log_info: true` with `log_warning: false`), verbose logging
  with a severity switched off, a negative verbose level, an unknown field,
  or a field of the wrong JSON type (including an explicit `null`).
- **Startup-only fields.** `log_file` reports the configured
  `logging.info_output` (empty string when logging to stdout only). Any
  network update containing `log_file` is **501**, even when it echoes the
  current value. `log_format` is always `default`; any other value is **501**.
- **A valid `RUST_LOG` locks the endpoint**: both GET and POST answer
  **409**, because the environment variable is the operator's explicit
  authority. An invalid `RUST_LOG` that fell back to the configured level
  leaves the endpoint writable.
- **503** when the process tracing subscriber was not installed by
  lite-server (an embedder's own subscriber owns the process).
- **Runtime-only.** Changes take effect immediately on the core's main and
  info-file filters (the error file stays error-only) and are never
  persisted — a restart returns to the configured `logging.level`. Worker
  (Python) logging is unaffected.
- Every successful POST writes a `logging_update` record to the
  control-plane audit trail (see
  [docs/observability.md](observability.md)); the audit target is pinned to
  `info` in every filter, so even an `off` update cannot erase its own
  record.
- The endpoint is classified **Admin** (fail-closed to loopback when
  `access_control` is unconfigured), and unsafe cross-site requests are
  refused by the same CSRF guard as every admin mutation.

This is **not** full Triton logging semantics — see deviation ⑫.

## Repository Index

`POST /v2/repository/index` lists every servable version and `.lma`
artifact found on disk, joined with the registry lifecycle. The response
keeps lite-server's wrapped shape:

```json
{"models": [
  {"name": "mymodel", "version": "1", "path": "/repo/mymodel/1",
   "has_config": true, "type": "litapi",
   "state": "READY", "reason": ""},
  {"name": "mymodel", "version": null, "path": "/repo/mymodel.lma",
   "has_config": false, "type": "artifact",
   "artifact_source": "/repo/mymodel.lma",
   "state": "UNAVAILABLE", "reason": "not loaded"}
]}
```

`state`/`reason` vocabulary:

- `READY` (reason `""`): the version's registry status `is_serving()` —
  `Ready` **or** `Impaired`. An impaired version still takes traffic (some
  workers ejected, the rest serving); per-worker health detail lives on the
  health endpoints, not here.
- `UNAVAILABLE` with a snake_case lifecycle word (`pending`, `loading`,
  `warming_up`, `degraded`, `failed`, `unloading`): a registered version in
  a non-serving state.
- `UNAVAILABLE` with reason `not loaded`: a version directory present on
  disk but not registered, or an `.lma` artifact. An artifact row never
  inherits a state from a same-named active version — presence on disk is
  not evidence of a loaded, serving version.

The optional request body is Triton's ready filter: an **empty (or
whitespace-only) body means no filter**, exactly like every historical
caller; a non-empty body must be a strict JSON object whose only field is
an optional boolean `ready` (`{"ready": true}` returns only `READY` rows;
`false`/absent returns everything). `null`, bare strings/numbers,
wrong-typed or unknown fields, and malformed JSON are **400**.

The `/v2` server-metadata `extensions` list does **not** declare
`model_repository` — see deviation ⑬.

## Known Deviations from KServe V2 / Triton

Records the **intentional deviations** from the KServe V2 dataplane / Triton
HTTP protocols, for ecosystem clients to compare against.

| # | Deviation | Note |
|---|---|---|
| ① | **KServe binary responses carry no Content-Type** | KServe `encode()` writes only the `Inference-Header-Content-Length` header; we keep `application/octet-stream` (Triton convention) — see [Triton Binary Tensor Data Extension](#triton-binary-tensor-data-extension). |
| ② | **KServe CloudEvents envelope not implemented** | Neither structured nor binary CloudEvents wrapping; the Triton JSON-head + binary-tail channel is the target (tritonclient end-to-end). |
| ③ | **KServe model not ready → 503 (optional alignment)** | KServe checks ready before infer and returns 503; our ready-gate semantics already exist and are not force-aligned. |
| ④ | **Unversioned `/config` resolves the active version; no `/statistics` alias** | Triton model statistics are implemented at `GET /v2/models/:m/stats` and `GET /v2/models/:m/versions/:v/stats` (see [Model Statistics](#model-statistics)) — the only paths Triton and tritonclient use; a `/statistics` alias is a non-goal. The **versioned** `GET /v2/models/:m/versions/:v/config` exists but returns the repository `config.yaml` tree (plus a `PATCH` extension), not Triton's `ModelConfig`. The unversioned `GET /v2/models/:m/config` is mounted and resolves the model's **active version** — the pointer inference routing actually uses — rather than Triton's numerically highest version, a deliberate deviation: under canary/weighted routing the highest-numbered version may receive no traffic, and the unversioned read should describe the config in effect. The response is byte-identical to the versioned GET for the active version (same redacted wrapper, same etag); a model with no active version is the standard 404. There is no unversioned PATCH (405): writes stay on the explicit versioned route. `config` is a reserved built-in tail — a custom `@route` at `/config` is shadowed, same rule as ⑧a. The `/v2` metadata `extensions` list does not declare `model_configuration`: the wrapper is not Triton's `ModelConfig` schema. |
| ⑤ | **Error body duality** | KServe-mode requests (`Inference-Header-Content-Length` present, or a KServe envelope body) get the flat `{"error": "<message>"}` shape for 4xx/5xx; non-KServe requests keep the OpenAI style `{"error":{type,message,code,param}}` — rendered by the `codec-*` crates and dispatched through the codec registry. |
| ⑥ | **bare load does not trigger post-upload loading** | `POST /v2/repository/models/:m/load` aliases the active version (idempotent 200); the post-upload flow must versioned load/activate first. |
| ⑦ | **worker metadata is worker-declared, not introspected** | `/v2/models/:m` (and the versioned form) report `inputs`/`outputs` from the tensor metadata the version's workers declared at handshake — Python `LitAPI.metadata()`, Rust `Backend::metadata()`. The registry caches the declaration per version (the versioned endpoint answers with the requested version's cache), and workers without a declaration keep the empty-list fallback (legal degradation; tritonclient does not require non-empty). The metadata is descriptive, not a validation contract: the core never rejects a request against it. |
| ⑧ | **own SSE format vs `generate_stream`** | `/events` uses the own format (`data: chunk-N` + terminating `data: [DONE]`); `generate_stream` is the Triton-compatible channel (`data: <full JSON>` per chunk, errors carried inside events, connection closes at the end — no `[DONE]`). Both coexist; `generate_stream` rides the `streaming+sse` gate family, `/generate` (unary) is ungated. **Caveat:** the HTTP status is fixed by the first SSE response; mid-stream errors arrive in later `data:` events and clients must check per-event. A mid-stream error event is terminal: the stream ends after it without another `data: [DONE]`, so clients must treat the error event (then EOF) as the end rather than waiting for `[DONE]`. |
| ⑧a | **built-in `generate`/`generate_stream` shadow same-named custom `@route`** | These paths are built-in routes; a model declaring a custom `@route` named `generate` / `generate_stream` no longer reaches the fallback dispatcher on those paths. Rename the custom route if you relied on it. |
| ⑨ | **`/v1/rerank` not implemented** | Not an OpenAI API (KServe's own extension); openai-compact is exactly 5 endpoints (chat/completions/embeddings/models/models/{model}). |
| ⑩ | **translation layer lives on the worker side** | The server thin-forwards /v1 (body parsed only for `model`/`stream` routing+demux and SSE frame encoding); chat request parsing / completion·chunk·embeddings construction live in the worker-side helper `lite_server/helpers/openai.py` (chat→tensor is model semantics; the server cannot translate generically). |
| ⑪ | **request `parameters` priority is a lossy, lower-only mapping** | Triton priority levels collapse onto the internal lower-only client range: 0/1 merge into the default and 2+ saturate to `-(priority-1)`; full Triton priority-level semantics are not claimed. Unary-only; an explicit `x-lite-priority` header wins — see [Scheduling Parameters](#scheduling-parameters). |
| ⑫ | **`/v2/logging` covers a field subset, not full Triton logging semantics** | Only `log_file` (read-only), `log_info`, `log_warning`, `log_error`, `log_verbose_level`, `log_format` (= `default`) are served; combinations a leveled filter cannot express are 400, `log_file`/`log_format` writes are 501, and updates are runtime-only (never persisted) — see [Runtime Logging Control](#runtime-logging-control). |
| ⑬ | **repository index keeps its wrapped shape; no `model_repository` extension** | `POST /v2/repository/index` answers `{"models":[...]}` with lite-server's per-row fields (`path`/`has_config`/`type`/`artifact_source` plus the Triton-style `state`/`reason`), not Triton's bare array of `{name, version, state, reason}`; the ready filter body is supported. Because the extension promises the bare-array shape, the `/v2` metadata `extensions` list does not declare `model_repository` — see [Repository Index](#repository-index). |

## Body Size Limit

Default: **64 MiB**. Controlled by `server.max_request_body_bytes` in the
config. Bodies exceeding the limit return **413 Payload Too Large** with a
structured error body:

```json
{"error": {"type": "invalid_request_error", "code": "payload_too_large",
 "message": "request body exceeds the 67108864 bytes limit",
 "max_size": 67108864, "actual_size": null}}
```

Memory budget: max body size × concurrent in-flight requests. Adjust the
limit for your instance size and expected concurrency.

## Error Codes

| Status | Code                        | Trigger                                      |
|--------|-----------------------------|----------------------------------------------|
| 400    | `invalid_request_body`      | Invalid JSON syntax                          |
| 400    | `invalid_request_body`      | Ensemble: field access on binary data, binary step output referenced downstream, or mixed JSON+binary step inputs |
| 400    | `invalid_triton_binary_head` | Triton Binary: size-sum mismatch / duplicate name / missing name / invalid `binary_data_size` / malformed head structure (worker-side double-check, Python) |
| 400    | `invalid_json`              | Worker-side JSON parse failure of the request payload |
| 400    | `invalid_parameter_value`   | `sequence_start`/`sequence_end` true without a non-empty `sequence_id` |
| 400    | `invalid_parameter_value`   | Ensemble: true `sequence_start`/`sequence_end` on the ensemble envelope |
| 409    | `conflict`                  | Sequence lifecycle conflict: duplicate start, end without an open sequence, a request while a start/end is in flight, or any unary request on a live closed `sequence_id` |
| 413    | `payload_too_large`         | Body exceeds `max_request_body_bytes`        |
| 413    | `payload_too_large`         | Repository upload exceeds `server.max_upload_bytes` (default: unlimited; upload routes are exempt from `max_request_body_bytes`) |
| 415    | `unsupported_media_type`    | `Content-Encoding` header present            |
