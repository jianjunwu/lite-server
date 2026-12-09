# Agent Note: Triton model statistics endpoints

Status: proposed

## Problem

Triton exposes per-model inference statistics at
`GET /v2/models/{name}/stats` and `GET /v2/models/{name}/versions/{version}/stats`,
and `tritonclient`'s statistics calls target exactly those paths. lite-server
answers them with 404 today. The gap assessment in
[the Triton parity gap assessment](../../implemented/feature/2026-12-03-triton-parity-gap-assessment.md)
classified HTTP model statistics as missing and the highest-priority
observability gap.

The facts needed for an honest answer do not all exist yet. The engine records
aggregate request counts and latency histograms
(`crates/engine/src/metrics/prometheus.rs`), and gRPC `Admin.GetModelStats`
(`src/proto/liteserver.proto`, assembled in
`crates/transport-grpc/src/grpc/admin.rs`) already builds a statistics
response from those series. But no series distinguishes successful from failed
requests, so a success/fail breakdown cannot be derived from what is recorded
today — only guessed from totals, which would be fabrication.

## Proposal

If approved, land the work in two layers.

Facts layer, in the engine:

- A bounded outcome histogram labeled `[model, version, outcome]`, observed at
  the same recording point as the existing request-end accounting: 2xx/3xx map
  to `success`, 4xx/5xx to `fail`. It provides a real count and a real
  cumulative nanosecond total per outcome instead of reusing the aggregate
  duration as a stand-in.
- A `last_inference` gauge `[model, version]` recording epoch milliseconds at
  request end.
- Registration and version-unload purging follow the existing series; unknown
  models keep the existing constant-label treatment so cardinality stays
  bounded.
- A transport-neutral facts module under
  `crates/engine/src/application/admin/` returns: `inference_count` from the
  existing request counter; success/fail count and nanoseconds from the new
  outcome histogram; queue count and nanoseconds from the queue-wait series;
  `execution_count` from the batch-size sample count; `compute_infer` from the
  worker dispatch-to-response duration series (per attempt, including
  retries).
- gRPC `GetModelStats` consumes the shared facts with no change to the proto
  or the response semantics; the proto and the worker protocol are untouched.

HTTP layer, in `crates/transport-http`:

- New handlers mounted only at `GET /v2/models/:model_name/stats` (all loaded
  versions) and `GET /v2/models/:model_name/versions/:version/stats` (one
  version), returning `{"model_stats":[...]}` with real `name`, `version`,
  `last_inference`, `inference_count`, `execution_count`, and
  `success`/`fail`/`queue`/`compute_infer` blocks.
- Fields lite-server does not observe — `compute_input`, `compute_output`,
  `cache_hit`, `cache_miss`, `response_stats`, `batch_stats`, `memory_usage` —
  are returned as zero values, an empty object, or empty arrays, and
  `docs/protocol.md` states explicitly that these are "not observed" rather
  than measured zeros. A client must not read them as actual zero-cost
  measurements.
- `stats` is classified as Admin in `crates/engine/src/access_control.rs`,
  with a regression test, so statistics never fall into the public inference
  surface.
- The `/v2` server-metadata `extensions` list gains `statistics`.
- `examples/22_warmup` registers a custom `@route.get("/stats")` that would be
  shadowed by the built-in route; it is renamed (for example to
  `/warmup-stats`) and `docs/protocol.md` records `stats` as a reserved
  built-in route segment.

## Alternatives considered

**Derive success/fail from existing duration series.** Rejected: the existing
histograms aggregate all outcomes, so any split would be invented data. The
endpoint exists to report measurements; a fabricated split is worse than a
missing one.

**Add a `/statistics` alias.** Rejected: official Triton documentation and the
Triton HTTP source both use `/stats` only. An alias would be a second path to
document, secure, and keep forever, with no client that needs it.

**Serve the facts straight from Prometheus rendering.** Rejected: scraping the
Prometheus text format back into structured responses couples the HTTP surface
to exposition formatting and loses the typed values; the facts module returns
numbers, not text.

**Change the gRPC proto to carry the new fields.** Rejected: the existing
`GetModelStatsResponse` keeps its current fields and semantics; the additional
Triton facts are HTTP-only. Reusing the existing gRPC response preserves wire
compatibility and avoids a worker-protocol-adjacent change for no client benefit.

## Acceptance criteria

- Both `/stats` paths return 200 with `model_stats` for a loaded model and 404
  for an unknown model or version.
- After a mix of successful and failed requests, `success`/`fail` counts match
  the observed outcome split and their nanosecond totals are non-negative and
  real (not copies of the aggregate duration).
- `last_inference` reflects the most recent request in epoch milliseconds.
- With zero traffic the endpoint returns zero counts, not errors.
- `compute_input`/`compute_output`/`cache_hit`/`cache_miss` are zero and the
  docs state they are unobserved.
- Access-control classification tests prove `stats` requires Admin; a request
  without admin credentials is denied under the fail-closed default.
- gRPC `GetModelStats` responses are unchanged in shape and pass their
  existing tests unmodified.
- `/v2` metadata reports the `statistics` extension.
- `docs/protocol.md` no longer lists statistics as unimplemented and records
  the unobserved-field semantics; `docs/observability.md` records the metric
  provenance of every returned number.

## Risks

- **Cardinality.** A per-`[model, version, outcome]` histogram multiplies
  series; mitigation is the existing bounded-label and purge discipline plus
  constant labels for unknown models.
- **Retry double counting.** `compute_infer` is per attempt; a retried request
  contributes more than one sample. The docs must state the per-attempt
  semantics so operators do not read it as per-request latency.
- **Route shadowing.** Making `stats` a reserved segment breaks any existing
  custom `@route` at the same path (the warmup example is the known case);
  the rename and the protocol note are the mitigation.
- **Misread zeros.** Clients may interpret unobserved zero fields as measured
  zeros; the honest-semantics paragraph in `docs/protocol.md` is load-bearing
  and must ship with the endpoint.
