# Agent Note: Rust worker authoring parity, parsed config, response helpers, and schema validation

Status: proposed

## Problem

The 0.9.0 Rust worker already matches the Python worker on the request
pipeline ([SDK trait surface](../../implemented/architecture/2026-11-10-rust-worker-sdk-trait-surface.md)),
but the *authoring* surface still has gaps a model author hits on day one.
The first gap is model configuration: a Python model reads every key of its
version `config.yaml` through `LitAPI.config` (including custom keys, see
`docs/model-authoring.md` "Custom Parameters"), while a Rust backend only
receives the launch-derived `WorkerConfig` scalar fields plus the raw
`config_path`. Every Rust model that needs a threshold, a label file, or a
feature flag would have to re-read and re-parse YAML itself, with divergent
error behavior and no parity coverage.

The second gap is response control: a Python model can return
`PlainTextResponse`/`HTMLResponse`/`RedirectResponse` from any hook or use
`encode_tensor` to ship a raw tensor as an octet-stream body with
`x-tensor-dtype`/`x-tensor-shape` headers, while a Rust backend had to
hand-assemble the status/media-type/header triple on `WorkerResponse` and
had no sanctioned raw-tensor convention at all.

The third gap is request/response validation: Python ships a built-in
`JsonSchemaValidator` callback (`lite_server[validation]`) that rejects an
invalid request with a structured 400 before `decode_request` runs and
validates complete responses after `encode_response`. A Rust backend had no
counterpart, so the same model served from both runtimes enforced different
contracts.

The remaining authoring gaps (tensor declarations, batch ergonomics) are
follow-up slices and out of scope here.

## Proposal

### Authoring parity goals and non-goals

Goals:

- A Rust backend can do everything a Python `LitAPI` author can do at the
  authoring surface: read the parsed model config, control the response,
  declare tensor metadata, and use the full pipeline. Each slice lands with
  a `tests/parity/worker-parity.toml` row and C4 coverage in
  `tests/worker_parity_e2e.rs`.
- The parity matrix stays the single source of truth; new authoring rows use
  `flag = "NONE"` (they are not handshake capabilities).

Non-goals for this slice:

- Tensor/schema declarations and batch authoring surfaces (tracked
  separately).
- Same-`model.py` compatibility, dynamic Python loading, and any change to
  the wire protocol, proto, or pb2.
- Python-side features with no worker wiring: `FileResponse`,
  `BackgroundTask`, cookie auto-merge, and `flush_metrics` are deliberately
  not mirrored.

### Parsed model config injection

The runtime reads and parses the `--config` YAML exactly once, before
backend setup, and exposes a read-only view through the SDK:

- `worker-sdk` gains `ModelConfig`, a cheap-to-clone newtype over
  `Arc<serde_json::Value>` with `get(key)`, `as_value()`, `len()`,
  `is_empty()`. It preserves every custom key verbatim; the SDK does not
  interpret core-owned keys.
- `WorkerConfig` gains a `settings: ModelConfig` field next to the existing
  `config_path` (which is kept). `SetupContext`/`TeardownContext` already
  carry `&WorkerConfig`, so backends and `Callback::before_setup` see the
  parsed view without a new context. The facade re-exports `ModelConfig`.
- The top level must be a YAML mapping; a null/empty document normalizes to
  an empty mapping (Python: `yaml.safe_load(...) or {}`). A top-level
  scalar/sequence is a load error; scalar mapping keys are stringified by the
  YAML-to-JSON projection, never silently dropped.
- No `--config` flag keeps working and yields the empty view. A missing
  file, unreadable file, or invalid YAML fails the launch through the
  existing structured error handshake (one `status: "error"` line, nonzero
  exit, no ready line) — the same path as a setup failure. This is
  deliberately stricter than the Python worker's missing-file `{}` fallback:
  the core always passes a `config.yaml` path for Rust-backend versions, so a
  missing file means a broken launch, and serving with silently empty config
  hides that. Invalid YAML already fails the Python worker as well.
- Parsing happens locally in the worker from the path the core already
  passes; no network access and no extra file locations.

Coverage: SDK unit tests (C0), loader unit tests, startup/protocol contract
tests against the real `echo-worker` binary (C2), and a `custom_config`
parity row whose fixture is exercised end to end in
`tests/worker_parity_e2e.rs` (C4), with both reference models echoing the
same nested string/number/bool/list keys.

### Response helpers and raw tensor responses

`WorkerResponse` already carries status/media-type/headers, so the helpers
are pure constructors on the existing type — no HTTP-framework dependency
enters the SDK, and the underlying `new`/`with_*` API stays the escape
hatch:

- `WorkerResponse::text(body)` / `WorkerResponse::html(body)`: 200 with
  `text/plain` / `text/html`, body verbatim — Python's
  `PlainTextResponse`/`HTMLResponse`.
- `WorkerResponse::redirect(url)`: 302, `location` header, empty body,
  `text/plain` — Python's `RedirectResponse`, whose `status_code` parameter
  maps to the new `with_status` builder (301/307/308).
- `worker_sdk::encode_tensor(data, dtype, shape)`: raw bytes as
  `application/octet-stream` with `x-tensor-dtype` (numpy dtype string) and
  `x-tensor-shape` (comma-joined dims) headers — Python's `encode_tensor`
  wire exactly. The caller passes bytes/dtype/shape explicitly, so the
  default build gains no numpy/ndarray/torch dependency and the SDK never
  inspects the payload. An empty shape returns an internal `BackendError`
  carrying Python's 0-d guidance (the comma-separated header cannot express
  it); Python raises `ValueError` at the same point. This is the unary
  binary-passthrough convention, deliberately distinct from the KServe
  `TensorOutput` envelope.

Both are re-exported from the `lite-server-worker` facade root. The helpers
never touch caller-supplied headers: `with_header` appends (duplicate- and
order-preserving `Headers`), so custom and repeated headers survive.

Coverage: SDK unit tests (C0: text/html/redirect defaults, status override,
header preservation, non-UTF-8 bytes, multi-dim/empty shapes, 0-d
rejection), a facade `public_api` compile test, a Python contract test that
rebuilds each fixture case through the Python helpers
(`python/tests/test_parity_contract.py`), and the `response_helpers` /
`tensor_raw` parity rows whose shared fixtures drive the C4 e2e
comparison of body bytes, status, content-type, location, and the tensor
headers for both runtimes (opt-in `respond`/`tensor` request keys on the
paired echo models; default behavior is unchanged).

### Built-in JSON Schema validator

`worker-backend` gains an opt-in `json-schema` Cargo feature exposing
`JsonSchemaValidator`, the Rust counterpart of Python's
`lite_server.callbacks.JsonSchemaValidator`:

- The validator implements the existing `Callback<B>` trait
  (`before_decode_request` / `after_encode_response`) and registers through
  `WorkerBuilder::new(backend).callbacks(vec![Arc::new(validator)])` — the
  same static, compile-time registration style as every other Rust
  callback. Python's `callbacks:` class-path loading from `config.yaml` is
  deliberately not mirrored (dynamic loading is a documented Rust-worker
  non-goal).
- Schemas compile once in `JsonSchemaValidator::new` (the `jsonschema`
  crate, `default-features = false` so no reqwest/rustls/aws-lc-rs enters
  the tree — remote `$ref` resolution stays off, matching the Python
  worker). A malformed schema fails construction, mirroring Python's
  `check_schema`; the draft is detected from `$schema` with Draft 7 as the
  default, exactly like Python's `validator_for(schema,
  default=Draft7Validator)` (the crate would default to 2020-12, so Draft 7
  is pinned explicitly). Python truthiness is preserved: an empty-object or
  `false` schema means "no validation".
- A violation raises the Python wire shape: 400 / `invalid_request_error` /
  `code: null` / `param` = `body` or `body/<pointer>`. The pointer unescapes
  the crate's RFC 6901 segments (`~1` → `/`, `~0` → `~`) before joining,
  because Python joins raw path segments without escaping. Error selection
  mimics `best_match` (shallowest error wins, then lexicographically last
  sibling path); the error *message* text is runtime-specific and is the
  one normalized field in the parity fixture.
- Input validates the parsed JSON body (a Triton binary request validates
  its JSON head, like Python's `ctx.request`); a raw non-JSON body is bytes,
  which fail any schema with a top-level `type` and pass an untyped one
  (type-scoped keywords do not apply to bytes). Output validates only
  complete payloads — unary, batch, and route responses — keyed on the new
  `RequestContext::mode` (below); streaming chunks skip, and a non-JSON
  passthrough body is skipped by object/array schemas while a UTF-8 text
  body validates as a string against other schemas (Python `str`
  passthrough parity).
- `RequestContext` gains `mode: RequestMode`
  (`Unary`/`Batch`/`Stream`/`Bidi`/`Decoupled`/`ContinuousBatching`/`Route`),
  the typed counterpart of Python's `ctx.mode`, set by the runtime at every
  dispatch entry point (the stream predict-fallback is `Stream`, matching
  Python's `mode="stream"`). Without it no callback could distinguish a
  complete response from a partial chunk.
- Feature plumbing: `worker-backend/json-schema` is the leaf;
  `worker-runtime` enables it by default so the internal (publish = false)
  echo-worker can register the validator for the parity suite;
  `lite-server-worker` depends on `worker-runtime` with
  `default-features = false` (declared on the workspace dependency) and
  re-exposes the validator behind its own opt-in `json-schema` feature, so
  the published facade's default dependency tree stays jsonschema-free.

Coverage: feature-gated unit tests (C0: valid/invalid input, invalid
output, nested/array/escaped pointers, streaming-mode skips, non-JSON
passthrough both directions, schema-compile failure, draft selection,
best-match mimicry, header preservation), a facade `public_api` test under
the feature, a Python contract test driving the fixture through the real
`JsonSchemaValidator`, and the `json_schema_validation` parity row whose
`json_schema` fixture drives the C4 e2e. Both echo runtimes register the
validator in their real callback chains (after the audit callback) with
identical *conditional* schemas — they constrain only requests that opt in
via a `schema_probe` key, so the shared echo models' other probes pass
through unvalidated. The fixture compares status and the stable error
fields (`type`/`code`/`param`) exactly and records `error.message` in its
normalize list (wording differs between the two jsonschema implementations;
shared substrings are still asserted via `message_contains`).

## Alternatives considered

**Keep `config_path` only; backends parse YAML themselves.** Rejected: every
model re-implements file I/O and error mapping, behavior diverges across
models, and Python parity (`self.config` just works) is lost.

**Expose `serde_yaml::Value` or a typed config struct.** Rejected: a YAML
type would leak the parser into the SDK and the facade, and a typed struct
cannot preserve arbitrary custom keys. `serde_json::Value` is already the
SDK's dynamic vocabulary (`InboundPayload::Json`).

**Deserialize into `serde_json::Value` inside `WorkerArgs::parse`.**
Rejected: argument parsing must stay pure (no file I/O), and an `ArgsError`
exits before the structured error handshake exists, so the core would see an
opaque crash instead of an actionable setup error.

**Silently fall back to an empty config when the named file is missing, like
Python.** Rejected for the reasons above; the strictness difference is recorded
here and in `docs/rust-worker.md`.

**Give the response helpers Python-style keyword arguments (status/headers
parameters on the constructors).** Rejected: the existing `with_status`/
`with_media_type`/`with_header` builders already compose, and a second
configuration style would fork the API. The constructors set only what the
Python classes own (status, media type, `location`).

**Accept an `ndarray`/tensor value in `encode_tensor`.** Rejected: any typed
array parameter pulls an array crate into the SDK's default build and the
facade's public API, and duck-typing torch tensors is impossible in Rust.
Taking `(bytes, dtype, shape)` keeps the SDK dependency-free; authors with
an array crate pass its contiguous byte view and its dtype string
themselves.

**Load validator schemas from `config.yaml` at launch.** Rejected for this
slice: callbacks register in `main` before the runtime parses `--config`,
so config-driven construction needs either a new builder hook or deferred
(interior-mutability) compilation whose failure could no longer fail the
launch loudly. Compile-time schemas keep the "invalid schema fails at
construction" guarantee; an author who wants config-driven schemas can read
the file themselves before building the validator.

**Validate responses without a `ctx.mode` signal (e.g. by media type).** Rejected:
no response-side property distinguishes a complete unary payload from a
stream chunk — both are JSON frames. Adding the typed `RequestMode` to
`RequestContext` is the faithful port of the Python check and benefits any
future mode-aware callback.

**Re-render validator messages to Python's exact wording.** Rejected: the
two jsonschema implementations phrase every keyword differently (quoting,
`required` vs `dependentRequired` attribution, length messages), so message
parity would mean re-implementing Python's message templates keyword by
keyword. The stable wire fields (status, `type`, `code`, `param`) match
exactly; the fixture normalizes only `error.message` and still asserts
shared substrings.

**Strict schemas on dedicated paired models instead of conditional ones.**
Rejected as the larger change: a strict schema needs per-model schema
delivery to the compiled echo-worker (env/config plumbing that does not
exist), while a probe-conditional schema rides the existing shared binary
and leaves every other parity probe untouched.

## Acceptance criteria

- `ModelConfig` is exported from `worker-sdk` and the `lite-server-worker`
  facade; `WorkerConfig::settings` is populated before `Backend::setup` runs
  and keeps every custom key.
- Launching without `--config` works; a missing file, invalid YAML, or a
  non-mapping document produces one structured error handshake and a nonzero
  exit, with no ready line and no panic.
- The `custom_config` row exists in `tests/parity/worker-parity.toml` with a
  fixture and C0/C2/C4 coverage; `docs/worker-parity.md` is regenerated by
  `python tools/check_worker_parity.py --write`.
- `WorkerResponse::text`/`html`/`redirect`, `with_status`, and
  `encode_tensor` are exported from `worker-sdk` and the
  `lite-server-worker` facade, and produce byte-identical wire output to the
  Python helpers.
- The `response_helpers` and `tensor_raw` rows exist with shared fixtures
  and C0/C4 coverage (plus the Python contract test), with no new parity
  exceptions.
- `JsonSchemaValidator` and `JsonSchemaError` are exported from
  `worker-backend` and (behind the opt-in `json-schema` feature) the
  `lite-server-worker` facade; `cargo tree -p lite-server-worker` without
  the feature contains no `jsonschema`.
- `RequestContext::mode` is populated by every runtime dispatch entry point
  and matches Python's `ctx.mode` per pipeline shape.
- The `json_schema_validation` row exists with the shared `json_schema`
  fixture and C0/C4 coverage; both echo runtimes register the validator in
  their real callback chains, and the C4 e2e compares status plus
  `type`/`code`/`param` exactly with only `error.message` normalized.
- `docs/rust-worker.md` (and the zh mirror) show reading custom config in
  `setup`, the `json-schema` feature flag with the `WorkerBuilder`
  registration, and the static-registration difference;
  `python tools/verify_agent_notes.py` passes.

## Risks

- **Strictness divergence from Python** (a missing file errors instead of
  `{}`): a model repository that relies on the Python fallback cannot be
  switched to a Rust backend unchanged. Accepted: the core always passes the
  path for Rust versions; the failure is loud and actionable.
- **YAML/JSON conversion edges** (top-level sequences, YAML-only tags such
  as timestamps): they become load errors or string projections rather than
  silently lossy values; the error names the file.
- **Public struct growth**: adding a `WorkerConfig` field breaks downstream
  struct literals that do not use `..Default::default()`. Accepted before
  0.9.0 freezes the SDK surface; in-repo constructors are updated in the
  same change.
- **Header multiplicity divergence**: Python's `Response.headers` is a dict,
  so setting `location` twice keeps one value; the SDK's `Headers` preserves
  duplicates, so `redirect(url).with_header("location", other)` emits both
  (first wins on `get`). Accepted: appending is the documented `with_header`
  semantic, and the constructors themselves never create duplicates.
- **Validator error-selection heuristic**: Python's `best_match` is a
  versioned heuristic (its own docstring warns it may change). The Rust port
  mimics the observed rule (shallowest path, then lexicographically last
  sibling) and matches on every fixture case, but exotic multi-error
  payloads (combinator context descent, mixed-type sibling paths) can pick
  a different error — and therefore a different `param` — than a future
  Python release. Accepted: single-violation requests, the overwhelming
  case, are exact.
- **Non-JSON bodies against untyped combinator schemas**: Python rejects a
  raw (bytes) body that fails a root-level `enum`/`const`/combinator even
  without a top-level `type`; the Rust port only rejects on a top-level
  `type` (the case real schemas use) and passes otherwise. Accepted and
  documented: raw-body validation against type-less combinator schemas is a
  pathological configuration.
- **Post-encode error headers**: when `after_encode_response` rejects, the
  Python error response threads every audit event accumulated on
  `ctx.response_headers`, while the Rust runtime can only thread the
  pre-encode ones (`Callback::after_encode_response` takes `&RequestContext`,
  so the Rust audit callback records into the response being built, which
  the rejection discards). Pre-existing pipeline asymmetry surfaced — not
  introduced — by the validator; the fixture documents it and deliberately
  leaves that header outside the parity assertions for the invalid-output case.
- **Public struct growth (again)**: `RequestContext::mode` breaks downstream
  struct literals without `..Default::default()`, same trade as the
  `WorkerConfig` field above.
