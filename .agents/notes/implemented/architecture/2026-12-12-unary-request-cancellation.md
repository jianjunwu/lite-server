# Agent Note: Unary request cancellation over the worker wire

Status: implemented

## Problem

A unary request that exceeded its deadline was dropped by the core, but the
worker kept computing it: `send_with_timeout` reaped the pending response slot
without cancelling the worker-side call, and there was no cancel frame for
unary/batch payloads. Continuous-batching sequences got `cb_remove` and
streams got `StreamCancel`; unary was the gap. Under sustained deadline
pressure the GPU kept computing work whose client was gone, amplifying load
and pushing workers toward OOM.

## Decision

- **Wire contract.** `Request.cancel` (tag 23, `CancelRequest { reason }`) is
  an additive control frame. The worker protocol is now v3; the core accepts
  v1–v3 and sends cancel frames only to v3+ workers. The handshake schema is
  unchanged. Python and Rust workers advertise v3; a custom Rust worker must
  rebuild to receive cancels.
- **Core triggers.** The infer use case broadcasts `client_cancel` when the
  T3 cancellation token fires and `timeout` when the deadline expires; the
  queue sends the frame to every worker of the version (fire-and-forget; a
  worker that never saw the uid ignores it). `send_with_timeout` also sends
  cancels for every uid in the frame on its own timeout. In `do_send_batch`,
  the send future is raced against the items' cancellation tokens: each
  fired token sends a cancel for that uid, siblings keep waiting for the same
  reply; if every item is abandoned, all uids are cancelled and the send
  future is dropped so the pending slot is reaped immediately.
  `WorkerTransport::cancel` has a default no-op; `WorkerZmqClient` gates it
  on the handshake version stored at load/respawn.
- **Python worker.** A process-wide `CancellationRegistry` is fed by the recv
  loop; single requests and batch items register their uids for the duration.
  `RequestContext.raise_if_cancelled()` is checked before and after each
  pipeline stage; batch items are checked individually so one cancellation
  never fails siblings, and a cancel that lands mid-predict overrides only
  that item. Cancellation raises a 504/`cancelled` `RequestCancelled` and
  deliberately skips `on_error`.
- **Rust worker runtime.** `RuntimeState` keeps an in-flight
  `HashMap<uid, Cancellation>` with an RAII registration guard. Unary, typed
  OpenAI, and custom-route handlers race their pipeline against the token
  (biased towards cancellation); batch items are registered and checked
  per-item. `BackendError::cancelled()` renders 504/`cancelled`. The runtime
  handshake emits v3.
- **Not interruptible.** A synchronous Python `predict` already running, a
  native batch predict, and blocking backend work cannot be stopped; the next
  stage-boundary check observes the cancellation. Rust unary futures are
  dropped at await points, so async backends must be cancel-safe there.
  Continuous batching and streams keep their existing `cb_remove` /
  `StreamCancel` paths.

## Alternatives considered

- **Reuse `cb_remove` as a generic cancel.** Old workers answer it with an
  `Unsupported payload type` error that the core could mistake for the
  request's own response, and it carries no reason. A dedicated frame plus a
  protocol version keeps the contract explicit.
- **Kill the worker on unary timeout.** Destroys every other in-flight
  request and pays a full model reload; cancellation is the cheap path and
  health-kill remains the backstop.
- **No protocol bump / no capability gate.** Mixed-version workers would
  receive a frame they cannot parse; the version gate keeps the failure mode
  "no cancellation" instead of "spurious 500".

## Consequences

- A timed-out or disconnected unary request stops at the next stage boundary
  instead of running to completion; the worker stays alive and serves the
  next request.
- Protocol v3 rejects new workers on older cores. Server and Python worker
  ship from the same release; custom Rust workers rebuild.
- Cancellation is cooperative, so the worker-side compute saved depends on
  where the cancel lands; a cancelled item still answers 504 if the response
  slot is alive, and the core discards it if the waiter is gone.
- Review evidence: engine 1276 tests, worker-runtime 254, worker-protocol 28,
  Python focused tests 188, clippy clean, file-size ratchet green.
