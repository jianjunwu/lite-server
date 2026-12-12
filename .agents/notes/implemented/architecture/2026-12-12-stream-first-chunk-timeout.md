# Agent Note: Stream first-chunk timeout

Status: implemented

## Problem

Streaming had an overall client deadline (only when the client supplied one)
and an always-on chunk-idle budget (`decoupled_idle_timeout_secs`, default
300s). With no overall deadline, the idle budget doubled as the
time-to-first-chunk bound: an interactive LLM whose prefill stalled waited
five minutes before the server reclaimed the stream. TTFT was measured as a
metric but never enforced.

## Decision

- `server.stream_first_chunk_timeout_secs` (default 0 = disabled) is a
  per-stream one-shot bound. At stream open, the first receive is bounded by
  `min(overall deadline, open + first-chunk budget, idle)`; once any frame
  arrives the first-chunk deadline is dropped and the stream is governed by
  the overall deadline and chunk-idle budget only.
- The shared `streaming::recv_chunk` takes a `first_chunk_deadline` and
  returns `RecvElapsed::FirstChunk`. Attribution order is Deadline >
  FirstChunk > Idle, so an already-expired overall budget still reports
  Deadline.
- Every streaming transport computes and threads the bound: HTTP SSE,
  WebSocket, HTTP/2 bidi, custom-route unary/stream responses, gRPC
  server-streaming/decoupled/bidi, and each ensemble hop (each hop owns a
  fresh first-chunk clock). A FirstChunk timeout terminates through the
  existing error-frame path with reason `first_chunk_timeout` and the
  existing RAII `StreamCancelGuard` sends the worker cancel.
- Metrics classify the close as `StreamCloseReason::FirstChunk`
  (`error_kind = "first_chunk_timeout"`); gRPC uses
  `DeadlineExceeded` with "stream closed: first chunk timed out".

## Alternatives considered

- **Reuse `server.timeout`.** That budget also covers unary calls and may be
  shorter or longer than a comfortable TTFT bound; streaming needs an
  independent knob.
- **Lower the idle timeout.** Would also kill long streams that are producing
  chunks, the opposite of the intended behavior.
- **Enforce TTFT only in a gateway.** Loses the worker-side cancel and the
  unified metric; the server already owns the stream lifecycle.

## Consequences

- Default 0 preserves current behavior. Deployments wanting bounded TTFT set
  the knob; long-prefill batch use cases must size it above their worst
  prefill.
- The bound applies only to the first frame; a stream that produces one chunk
  early is unaffected afterwards. The existing idle budget still reclaims a
  stream that stalls later.
- Ensemble hops arm their own clocks, so a slow upstream node cannot consume a
  downstream node's first-chunk budget.
- Review evidence: engine streaming tests (57), transport-http (628),
  transport-grpc (239), clippy clean, file-size ratchet green.
