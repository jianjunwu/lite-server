# Agent Note: Runtime OTel trace settings

Status: proposed

## Problem

Triton exposes `POST /v2/trace/setting` to adjust tracing (sampling rate,
trace file/level/count, and related settings) on a running server. lite-server's
OpenTelemetry support is compiled in only with the `telemetry` feature and
configured entirely at startup; there is no way to raise the sampling rate
while investigating a live latency issue without a config edit and a restart —
the moment when restarting is least acceptable. The gap assessment in
[the Triton parity gap assessment](../../implemented/feature/2026-12-03-triton-parity-gap-assessment.md)
lists trace settings as missing with a defer/document disposition; this note
is the deferred proposal.

This note is a proposal for evaluation only; no implementation is scheduled.

## Proposal

If approved, evaluate and then, only on a positive verdict, add runtime trace
control for the Rust core:

- An admin-classified endpoint (Triton's `/v2/trace/setting` shape is the
  reference) that reads and updates a bounded sampling probability/rate through
  a reloadable OTel sampler rather than a restart. Exporter endpoints remain
  startup-only configuration.
- The default build is untouched: with the `telemetry` feature off the
  endpoint reports unavailable rather than pretending to configure nothing.
- Updates are runtime-only and never persisted to config; a restart returns to
  the configured values.
- The same re-serve and ownership discipline as the logging control applies
  (see [the runtime logging control note](../../implemented/feature/2026-12-09-runtime-logging-control.md)):
  one process-level provider, no fake-success handles, fail-closed admin
  classification, and a control-plane audit record per change.
- Worker (Python) tracing is out of scope; the endpoint governs the Rust core
  pipeline only.

The evaluation must first establish whether the current OTel SDK version
supports swapping samplers on a live tracer provider cleanly, or whether the
feature would be a thin wrapper over a provider rebuild with dropped spans.

## Alternatives considered

**Restart-based configuration only.** Rejected as the permanent answer: it is
the status quo, and it fails exactly the incident-response scenario that
runtime sampling exists for; but it remains the correct behavior for the
default build and for operators who never enable telemetry.

**Standard OTEL_* environment variables at startup.** Rejected as sufficient:
they configure the process before it starts and cannot be changed without the
restart this proposal is trying to avoid. They remain the baseline.

**Proxy-level tracing (e.g., service mesh) instead.** Rejected as a
replacement: mesh tracing sees HTTP envelopes, not the internal
queue/dispatch/worker spans that make lite-server traces diagnostic; it is
complementary, not a substitute.

## Acceptance criteria

- A feasibility write-up states whether the pinned OTel SDK supports live
  sampler replacement and what span loss, if any, a change incurs.
- If implemented: POST changes the effective sampling rate on a running
  server, observable in exported spans, with no restart.
- With the `telemetry` feature disabled, the endpoint reports unavailability
  and the default build pulls in no OTel SDK/exporter (the existing
  feature-gate invariant is unchanged).
- Unauthenticated and non-admin callers are denied under fail-closed
  defaults; every change writes an audit record.
- Changes do not survive restart; docs state the runtime-only semantics and
  the Rust-core-only scope.
- The `/v2` extensions list gains no trace claim until the endpoint ships.

## Risks

- **Cardinality and cost blowups.** A runtime-opened sampling rate multiplies
  export volume and backend cost; bounds on the adjustable range and an audit
  trail per change are the mitigations.
- **Provider rebuild hazards.** If the SDK cannot swap samplers live, the
  implementation degrades to rebuilding the provider, dropping in-flight
  spans; the feasibility gate must catch this before commitment.
- **Cross-process inconsistency.** Python workers keep their startup trace
  config while the core changes mid-flight, producing traces with mismatched
  sampling on the two sides of the worker boundary; the docs must state this
  explicitly.
