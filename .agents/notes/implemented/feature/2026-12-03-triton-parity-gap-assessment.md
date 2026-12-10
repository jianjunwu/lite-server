# Agent Note: Triton parity gap assessment

Status: implemented

## Problem

Clients and operators reasonably ask whether lite-server can stand in for
Triton. The answer differs sharply by transport:

- **HTTP:** the KServe V2 dataplane interoperates. A `tritonclient.http` caller
  can run inference, read metadata, and check readiness against the paths in
  `crates/transport-http/src/http/routes.rs`.
- **gRPC:** it does not interoperate at all. Triton serves
  `inference.GRPCInferenceService`; lite-server serves `liteserver.LiteServer`
  and `liteserver.Admin` (`src/proto/liteserver.proto`). The service name, the
  20 RPCs, and the message model all differ, so `tritonclient.grpc` and the
  KServe gRPC clients cannot call us. Only the standard
  `grpc.health.v1.Health` service is common.

There is no single record of exactly what is equivalent, partial, missing, or
an intentional deviation, so every "are we Triton-compatible?" question
restarts the audit. `docs/protocol.md` also carries a stale deviation claim:
deviation ④ says `/config` is not implemented, while the versioned path
`GET/PATCH /v2/models/{m}/versions/{v}/config` exists.

## Decision

This note is a **report-only** assessment against a pinned Triton reference. No
runtime code changes and no compatibility shims landed. The report classifies
each surface and assigns a severity and a disposition so a future proposal can
pick up the work without re-auditing.

Implementation work, if ever approved, would be a separate L-sized proposal
for a `tritonclient.grpc` compatibility layer; it is explicitly **not** part of
0.9.0. The E4/E5 re-scope is recorded in
[the typed-boundary note](../../implemented/architecture/2026-12-03-typed-boundary-ids-and-sealed-ports.md)
and [the error-contract note](../../implemented/process/2026-12-03-error-and-rustdoc-contracts.md).

## Reference baseline

- Triton Server: **2.76.0dev**, commit **f6b2e138**.
- Triton gRPC service: `inference.GRPCInferenceService`, 20 RPCs.
- Triton HTTP: KServe V2 dataplane plus Triton's repository and observability
  management endpoints.
- lite-server surfaces checked: `src/proto/liteserver.proto` (services
  `LiteServer`, `Admin`), `crates/transport-http/src/http/routes.rs`, and
  [the protocol deviations](../../../../docs/protocol.md#known-deviations-from-kserve-v2--triton).

Classification vocabulary: **equivalent** (a Triton client gets the same
shape/behavior), **partial** (a related capability exists but not the Triton
contract), **missing** (no capability), **intentional deviation** (different
by design). Severity: **S** cheap/small, **M** medium, **L** large.

## gRPC compatibility matrix

| Triton RPC | lite-server surface | Class | Severity | Disposition |
|---|---|---|---|---|
| `ServerLive` | none; closest is `grpc.health.v1.Health/Check("")` and HTTP `/v2/health/live` | missing | S | compat layer (0.9.x) |
| `ServerReady` | none; closest is `grpc.health.v1.Health/Check("")` and HTTP `/v2/health/ready` | missing | S | compat layer (0.9.x) |
| `ModelReady` | `Admin.ModelReady` | partial | S | compat layer |
| `ServerMetadata` | none | missing | S | compat layer |
| `ModelMetadata` | none | missing | M | compat layer |
| `ModelInfer` | `LiteServer.Infer` (opaque `data: bytes`) | partial / intentional | L | compat layer, separate proposal |
| `ModelStreamInfer` | `LiteServer.StreamInfer`, `BidiStream` (opaque) | partial / intentional | L | compat layer, separate proposal |
| `ModelConfig` | `Admin.GetModelConfig` / `UpdateModelConfig` | partial | M | compat layer |
| `RepositoryIndex` | `Admin.ListModels` + `ListVersions` | partial | S/M | compat layer |
| `RepositoryModelLoad` | `Admin.LoadModel` / `ReloadModel` | partial | S | compat layer |
| `RepositoryModelUnload` | `Admin.UnloadModel` / `DeleteVersion` | partial | S | compat layer |
| `ModelStatistics` | `Admin.GetModelStats` | partial | M | compat layer |
| `TraceSetting` | none | missing | M | defer / document |
| `LogSettings` | none | missing | S/M | defer / document |
| `SystemSharedMemoryStatus` | none | missing / intentional deviation | L | non-goal |
| `SystemSharedMemoryRegister` | none | missing / intentional deviation | L | non-goal |
| `SystemSharedMemoryUnregister` | none | missing / intentional deviation | L | non-goal |
| `CudaSharedMemoryStatus` | none | missing / intentional deviation | L | non-goal |
| `CudaSharedMemoryRegister` | none | missing / intentional deviation | L | non-goal |
| `CudaSharedMemoryUnregister` | none | missing / intentional deviation | L | non-goal |

## gRPC cross-cutting semantics

- **Service identity.** Different fully-qualified service names mean a
  `tritonclient.grpc` stub cannot even find the method, before message shape
  matters.
- **Message model.** Triton `ModelInfer` uses typed `inputs`/`outputs`, typed
  `parameters`, and `raw_input_contents`; lite-server's `Infer` carries an
  opaque `data: bytes` payload decoded by the protocol codecs.
- **Sequence batching.** Triton carries `sequence_id`, `sequence_start`, and
  `sequence_end` per request and runs a state machine. lite-server carries
  only `RequestMeta.sequence_id: Option<String>` as a routing-affinity hint;
  it has no `sequence_start`/`sequence_end` semantics.
- **Typed parameters.** Triton's `parameters` map holds `InferParameter`
  (bool/int64/string/bytes) on requests and responses. lite-server has no
  typed parameter surface; request/response options travel inside the opaque
  payload or as lite-server headers.
- **Binary contents.** Triton uses `raw_input_contents`/`raw_output_contents`
  for large tensors. lite-server's binary handling is the KServe binary
  extension on HTTP and the opaque payload on gRPC.
- **Classification.** Triton's `classify` parameter and `label`/`confidence`
  output parameters are not implemented.
- **Error mapping.** Triton maps failures to gRPC status codes. lite-server
  uses its own error frames and a single `CanonicalError` mapping; this is an
  intentional, wire-visible difference.
- **Auth.** Triton offers optional infer authorization/authority; lite-server
  uses API-key auth plus a fail-closed admin surface. Intentional.
- **Reflection.** Triton's OSS server registers no reflection service in this
  checkout; lite-server's opt-in tonic reflection (`grpc.reflection`) is an
  additive deviation. Even with reflection, the descriptor names and message
  IDs differ, so it does not make the clients interoperate.
- **Health.** `grpc.health.v1.Health` is the only common service; both sides
  implement it.

## HTTP compatibility matrix

### Core dataplane and repository

| Capability | Class | Severity | Disposition |
|---|---|---|---|
| `POST /v2/models/{m}[/versions/{v}]/infer` (JSON head + binary tail) | equivalent | — | keep |
| `GET /v2/models/{m}[/versions/{v}]` model metadata | partial: inputs/outputs are empty without a worker `get_metadata` callback | S | document-only |
| `GET /v2/models/{m}[/versions/{v}]/ready` | intentional deviation: always 200 with a JSON boolean, not Triton's 400 when unready | S | document-only |
| `GET /v2/health/live`, `GET /v2/health/ready` | intentional deviation: 503/JSON, not Triton's 200/400 empty bodies | S | document-only |
| `GET /v2/models/{m}/versions/{v}/config` | partial: returns the `config.yaml` JSON tree, not Triton `ModelConfig`; adds `PATCH` | M | document-only |
| `GET /v2/models/{m}/config` (bare, unversioned) | missing | S | implement 0.9.x or document-only |
| `POST /v2/repository/index` | partial: lite-server shape plus `ready` filter/state/reason | S/M | implement 0.9.x |
| `POST /v2/repository/models/{m}[/versions/{v}]/load` | partial: no `parameters.config`, no `file:` | M | implement 0.10 |
| `POST /v2/repository/models/{m}[/versions/{v}]/unload` | partial: no `unload_dependents` | S | document-only / defer |
| `GET /v2` server metadata | partial: `extensions` advertises only `binary_tensor_data` | S | document-only |

### Observability and management gaps

| Capability | Class | Severity | Disposition |
|---|---|---|---|
| `GET /v2/models[/{m}[/versions/{v}]]/stats` | missing | M | implement 0.9.x (highest priority) |
| `POST /v2/trace/setting` | missing | M | defer / document |
| `POST /v2/logging` | missing | S/M | defer / document |
| System shared-memory routes | missing / intentional deviation | L | non-goal |
| CUDA shared-memory routes | missing / intentional deviation | L | non-goal |

### Inference extensions

| Capability | Class | Severity | Disposition |
|---|---|---|---|
| Output classification (`classify`) | missing | M | defer / document |
| JSON sequence `sequence_start`/`sequence_end` | partial: only `x-sequence-id` affinity today | M | document-only / defer |
| JSON `parameters.priority` | missing: only the `x-lite-priority` header is read | S | document-only |
| Load `parameters.config` / `file:` | partial | M | implement 0.10 |
| Unload `unload_dependents` | partial | S | document-only / defer |

Note: the priority header is `x-lite-priority`
(`crates/engine/src/request_context.rs`); the Triton JSON
`parameters.priority` is not consumed.

## HTTP intentional deviations

These are different by design and should be documented, not "fixed":

| Deviation | Class | Disposition |
|---|---|---|
| Dual error envelopes (KServe flat vs OpenAI-style) | intentional deviation | document-only |
| Model-not-ready 503/200 readiness semantics | intentional deviation | document-only |
| Active-version and canary/weighted routing | intentional deviation | document-only |
| Auth, TLS, CORS, and rate limiting | intentional deviation | document-only |
| gzip-only request compression | intentional deviation | document-only |
| Binary response `Content-Type` | intentional deviation | document-only |
| Native streaming and OpenAI (`/v1/*`) extras | intentional deviation | document-only |
| Custom gRPC service instead of Triton's | intentional deviation | document-only unless the compat layer is approved |

The current deviation table lives in
[the protocol document](../../../../docs/protocol.md#known-deviations-from-kserve-v2--triton).
Deviation ④ ("`/statistics` and `/config` not implemented") was stale for
`/config`: the versioned config route exists in
`crates/transport-http/src/http/routes.rs`. This assessment corrected that
entry in `docs/protocol.md` and removed a stale `src/protocol/` reference in
the same deviation table.

## Non-goals

- CUDA and system shared memory (all six RPCs and their HTTP routes).
- The Triton backend API and backend shared-library ABI.
- The full Triton repository layout and model-config schema.
- A gRPC compatibility layer in 0.9.0; it is a separate L-sized proposal.
- Silent adoption of Triton's error envelopes or readiness semantics.

## Alternatives considered

**Implement the gRPC compatibility layer now.** Rejected: it requires a new
service, message translation for typed inputs/outputs/parameters/binary
contents, classification, and error mapping. That is an L-sized proposal with
its own design, tests, and migration; bundling it into 0.9.0 would absorb the
release.

**Treat intentional deviations as gaps and align them.** Rejected: dual error
envelopes, readiness semantics, canary routing, auth/TLS/CORS/rate limiting,
and the binary Content-Type are deliberate product decisions. Aligning them
would break existing clients for no Triton-client benefit.

**Implement observability endpoints first.** Rejected as a blanket rule:
statistics has the highest ecosystem value (`tritonclient` statistics calls
404 today), but trace/logging/shared-memory endpoints range from M to L and
belong in separate, prioritized work. The matrix records the split instead of
forcing one wave.

**Do nothing and rely on `docs/protocol.md`.** Rejected: the current doc is
incomplete (no gRPC matrix) and stale for `/config`, so it cannot answer the
compatibility question. A pinned report is the durable record.

## Follow-up

The matrix above is the pinned historical assessment. Against the later
Triton reference `e2a4750b`, these HTTP gaps were implemented with their
documented limitations:

- [Triton model statistics](2026-12-09-triton-model-statistics.md): model and
  version `/stats` endpoints with measured outcome/queue/worker timing;
  unobserved fields remain explicitly zero or empty.
- [KServe scheduling parameters](2026-12-09-kserve-scheduling-parameters.md):
  unary `timeout`, `sequence_id`, and a safety-limited priority mapping;
  `schedule_policy` and `sequence` remain unclaimed.
- [Runtime logging control](2026-12-09-runtime-logging-control.md):
  `GET/POST /v2/logging` for the Rust core, with reload, audit, and
  environment-override safeguards.
- [Active-version model config](2026-12-09-active-version-model-config.md):
  the unversioned GET resolves the active version rather than Triton's
  highest-numbered version and does not claim `model_configuration`.
- [Repository index readiness](2026-12-09-repository-index-readiness.md):
  optional ready filtering and additive state/reason fields while preserving
  the wrapped response, so `model_repository` remains unclaimed.
- [Worker metadata callback and sequence lifecycle](2026-12-09-worker-metadata-sequence-contract.md):
  model metadata is worker-declared at handshake and registry-cached per
  version (the versioned endpoint answers with the requested version's
  declaration; empty lists remain the fallback), closing the metadata row
  of the core-dataplane matrix; and the KServe unary surface accepts and
  core-enforces `sequence_start`/`sequence_end` as a per-process lifecycle
  state machine. The `sequence` extension stays undeclared — the lifecycle
  is not Triton's ordered per-sequence scheduler and gives no same-worker
  guarantee — so the sequence row of the inference-extensions matrix moves
  from "document-only / defer" to implemented-with-documented-limits.

The `/v2` metadata now advertises `binary_tensor_data`, `statistics`,
`parameters`, and `logging` only. The individual notes are authoritative for
the implemented field subsets and intentional deviations.

## Verification

- The note states the Triton reference version (2.76.0dev, commit f6b2e138).
- The gRPC matrix covers all 20 `inference.GRPCInferenceService` RPCs with a
  class, severity, and disposition.
- The HTTP matrices cover core dataplane, repository, observability,
  inference extensions, and intentional deviations, each classified and
  dispositioned.
- The note states that `tritonclient.grpc`/KServe gRPC clients cannot
  interoperate and that only `grpc.health.v1.Health` is common.
- The gRPC compatibility layer is recommended as a separate L-sized proposal,
  not 0.9.0 work.
- Explicit non-goals are recorded (shared memory, Triton backend API, Triton
  repository layout).
- The stale `docs/protocol.md` deviation ④ and its `src/protocol/` reference
  were corrected in the same change; no runtime code was edited.
- `python tools/verify_agent_notes.py` passes.

## Consequences

- **Version drift.** Triton 2.76.0dev is a moving target. Mitigation: pin the
  version and commit; re-audit when the reference is bumped.
- **False compatibility expectations.** Operators may read "KServe V2 works"
  as "Triton works". Mitigation: the gRPC section states the incompatibility
  and the single common health service up front.
- **Compatibility-layer underestimation.** Typed tensors, parameters, binary
  contents, classification, and error mapping are more than a stub. Mitigation:
  keep it a separate L proposal with its own design and tests.
- **Misclassifying intentional deviations as gaps.** Mitigation: the
  intentional-deviation table is explicit and the disposition is
  document-only.
- **Report staleness.** The report can drift from the code. Mitigation: cite
  the surfaces and update this note when routes, protobufs, or the Triton
  reference change.
- **Scope creep.** The matrix makes easy wins tempting. Mitigation: non-goals
  and per-row dispositions; nothing is implemented from this note.
