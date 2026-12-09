# Agent Note: Triton model statistics endpoints

Status: implemented

## Problem

Triton exposes per-model inference statistics at
`GET /v2/models/{name}/stats` and `GET /v2/models/{name}/versions/{version}/stats`,
and `tritonclient`'s statistics calls target exactly those paths. lite-server
answered them with 404. The gap assessment in
[the Triton parity gap assessment](2026-12-03-triton-parity-gap-assessment.md)
classified HTTP model statistics as missing and the highest-priority
observability gap, and an honest answer needed facts the engine did not yet
record: no series distinguished successful from failed requests, so a
success/fail breakdown could only have been fabricated from aggregate totals.

## Decision

The work landed in two layers.

Facts layer, in the engine (`crates/engine/src/metrics/request_stats.rs`,
`crates/engine/src/application/admin/stats.rs`):

- A bounded outcome histogram `liteserver_request_outcome_duration_seconds`
  labeled `[model, version, outcome]` (`outcome` is the closed
  `success|fail` enum), observed at the same recording point as the existing
  request-end accounting: 2xx/3xx map to `success`, 4xx/5xx to `fail`.
- A `liteserver_last_inference_timestamp_millis` gauge `[model, version]`
  recording epoch milliseconds at request end.
- Registration and version-unload purging follow the existing series;
  unknown models keep the constant-label treatment so cardinality stays
  bounded.
- The transport-neutral `AdminUseCase::model_stats` returns
  `inference_count` from the existing request counter; success/fail count
  and nanoseconds from the outcome histogram; queue count and nanoseconds
  from the queue-wait series; `execution_count` from the batch-size sample
  count; `compute_infer` from the worker dispatch-to-response duration
  series (per attempt, including retries). An unknown model without a
  version yields an empty list; an explicit unknown version errors
  `VersionNotFound` — the same resolution as `model_worker_ejections`,
  which the facts reuse for the target set.
- gRPC `GetModelStats` consumes the shared facts with no proto or response
  semantic change.

HTTP layer, in `crates/transport-http/src/http/handlers/stats.rs`:

- Handlers mounted only at `GET /v2/models/:model_name/stats` (all loaded
  versions) and `GET /v2/models/:model_name/versions/:version/stats` (one
  version), returning `{"model_stats":[...]}` with real `name`, `version`,
  `last_inference` (0 before the first request), `inference_count`,
  `execution_count`, and the `success`/`fail`/`queue`/`compute_infer`
  blocks. The unversioned handler maps the facts layer's empty list to the
  standard 404 instead of a successful empty envelope.
- Fields lite-server does not observe — `compute_input`, `compute_output`,
  `cache_hit`, `cache_miss`, `response_stats`, `batch_stats`,
  `memory_usage` — are returned as zero values, an empty object, or empty
  arrays, and `docs/protocol.md` states explicitly that these are "not
  observed" rather than measured zeros.
- `stats` is classified as Admin in `crates/engine/src/access_control.rs`
  (both the bare and the versioned form), with regression tests, so
  statistics never fall into the public inference surface.
- The `/v2` server-metadata `extensions` list gained `statistics`
  alongside `binary_tensor_data`.
- `examples/22_warmup`'s custom `@route.get("/stats")` was renamed to
  `/warmup-stats` (the built-in route shadows it), and `docs/protocol.md`
  records `stats` as a reserved built-in route segment.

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

## Verification

- `tests/triton_stats_e2e.rs` boots real servers for zero-traffic,
  success/failure, multi-version, and unknown-model/version cases.
- `python/tests/test_triton_conformance.py` also exercises
  `get_inference_statistics` through the official `tritonclient.http` client;
  this optional conformance test runs when its dependency is installed.

## Consequences

The endpoint reports honest numbers: every returned count and nanosecond
total is read from a named series (documented per field in
`docs/observability.md`), and the unobserved fields are documented as
placeholders so clients do not read them as zero-cost measurements.

- **Cardinality** grew by one `[model, version, outcome]` histogram with a
  closed two-value outcome enum; the existing bounded-label and
  purge-on-unload discipline plus constant labels for unknown models keep
  the series count bounded.
- **`compute_infer` is per attempt**: a retried request contributes more
  than one sample. `docs/protocol.md` and `docs/observability.md` state the
  per-attempt semantics so operators do not read it as per-request latency.
- **Route shadowing**: `stats` is now a reserved segment, so any existing
  custom `@route` at that path is shadowed by the built-in route (the
  warmup example was the known case and was renamed); `docs/protocol.md`
  records the reservation.
