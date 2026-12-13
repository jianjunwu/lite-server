# Agent Note: Observability hardening (metrics, logs, health)

Status: implemented

## Problem

The Prometheus surface is broad but stops short of what production inference
operators need: there is no per-route RED split, unary rejections collapse into
status families, worker startup/recycle/crash events have no metrics, exact
token usage and TPOT are unavailable, and the GIE/EPP KV gauge is a permanent
NaN. Logs are plain text with no request id on access lines, and worker logs
carry only model/version/worker id. Trace context reached Python workers but
the worker created no spans and its loopback `ServerProxy` calls dropped the
propagation headers. `/readyz` is satisfied by any one serving version, and the
in-process alert engine only evaluates queue depth and p99 latency.

## Decision

All metric additions are **additive**; existing family names and label sets are
left untouched in this release.

- **Route RED** uses new families with a bounded `route` label from
  `access_control::route_template` (matched template, never the raw path).
  `method` and numeric status / gRPC code are bounded by the server surface.
- **Rejections** use one counter with `transport` and a closed reason enum
  (`auth`, `rate_limit`, `not_ready`, `queue_full`, `max_inflight`,
  `max_connections`, `timeout`, `concurrency_limit`, `validation`, `other`).
  Streaming keeps its dedicated `stream_rejected_total`.
- **Worker lifecycle** gets startup-duration, recycle-by-reason, crash, and
  contained-panic counters. Health-check latency stays out until a second
  observer needs it.
- **Exact tokens and KV** travel as optional fields on the existing worker
  `Metrics` frame. Absence means "not reported"; zero and negative values are
  discarded. Exact counting is model-reported (tokenizer or backend usage);
  the historical `tokens_generated_total` remains the approximate chunk count.
  TPOT is derived at stream close from duration, TTFT, and exact output tokens
  only when all three are available.
- **Logs**: `logging.format: text|json` selects the encoder for stdout and both
  file sinks. HTTP access logs add request id, trace id, route template,
  version, and keep the existing fields. Worker logs (Python and Rust-native)
  append request id and trace id from a request-scoped context; the Rust worker
  uses a `request_context` tracing span, the Python worker a contextvar.
- **Propagation**: `ServerProxy` forwards `traceparent`/`tracestate` and the
  request id on loopback calls, so custom routes and ensemble steps remain in
  the same trace.
- **Health**: `health.readiness_policy: any|all` selects aggregate readiness.
  `/startupz` distinguishes still-initializing, failed-with-nothing-serving, and
  started-with-a-failed-sibling, so a probe cannot report success when no
  traffic can be served and a partial failure cannot restart-loop a healthy
  server.
- **Alerts**: the in-process engine gains error-ratio, retry/ejection,
  stream-error, warmup/load/respawn failure, RSS, TTFT, and TBT rules driven by
  additive timeline fields. The bundled Prometheus rules remain the durable
  alerting path; the in-process engine is the UI's live view, not a replacement
  for Alertmanager.

## Alternatives considered

**Add labels to existing families instead of new families.** Rejected for this
release: metric and label names are a frozen operator contract, so a new label
would silently break existing dashboards and alert rules. New families can be
adopted incrementally.

**Derive TPOT from chunk counts.** Rejected because a chunk is not a token;
publishing a fabricated decode latency is worse than no value. TPOT is emitted
only with model-reported output tokens.

**Reimplement full alert lifecycle in-process.** Rejected: acknowledgement,
silencing, history, and routing belong in Alertmanager. The bundled rules cover
those; the in-process engine stays a small live view.

**Put raw paths or request ids on metric labels.** Rejected by the existing
metric contract: correlation belongs in logs and traces.

## Deferred

- Response-cache hit/miss metrics: the response cache itself is still proposed,
  so there is nothing to instrument.
- Metric prefix unification (`liteserver_` vs `lite_server_` vs `ensemble_`):
  renaming is a breaking operator change; do it in a minor release with
  documented aliases and a deprecation window.
- OTel exemplars: `opentelemetry_sdk 0.30` stubs the reservoir; revisit with an
  SDK upgrade.
- Alert acknowledgement/silencing/history and SSE push in the WebUI;
  per-worker log files; and feature-gated profiling endpoints
  (pprof/tokio-console). A bounded worker log viewer (ring buffer, admin
  endpoint, WebUI card) ships in this change; chatty workers still rely on
  stdout/file sinks for full history.

## Consequences

Cardinality stays bounded by construction. Operators gain per-route and
per-reason attribution, SLO-grade token/decode signals when a model reports
them, correlated worker logs, and a readiness policy that matches their
deployment shape. The cost is one optional proto extension and a second
encoder path in the logging initializer; absent values remain absent rather
than defaulting to misleading zeros.


## Verification

- Metric, alert, health, logging, and worker tests run under default
  parallelism; the full Rust suite, telemetry-feature suite, UI suite, Python
  suite, clippy `-D warnings`, rustfmt, the metric-contract snapshot, and all
  repository gates pass.
- Route/rejection labels are exercised by transport tests; token/TPOT/KV paths
  are exercised by engine and worker tests; the worker log ring is bounded and
  covered by buffer and endpoint tests.
