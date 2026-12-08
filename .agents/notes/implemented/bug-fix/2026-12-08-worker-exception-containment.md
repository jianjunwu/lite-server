# Agent Note: Worker exception containment and terminal cleanup

Status: implemented

## Problem

Worker process supervision fails in-flight requests and respawns a dead process, but several in-process failures bypassed that protection. Rust continuous-batching and detached stream tasks could lose their only progress or cleanup task while the process and health endpoint remained alive. Other Rust and Python paths reclaimed stream state only after an await, allowing cancellation to interleave and fire terminal hooks twice. Python unary failures retained buffered custom metrics, typed streams lacked deterministic generator cleanup, and synchronous route handlers could block the worker event loop.

These were lifecycle failures rather than wire-contract gaps. The relevant ownership constraints remain recorded in [Cancellation audit and task ownership](../process/2026-12-02-cancellation-audit.md) and [Rust worker runtime parity](2026-12-04-rust-worker-runtime-parity.md).

## Decision

Rust continuous batching contains `step` panics at the backend boundary, fails the checked-out batch, and continues serving later requests. `prefill` completes before sequence registration, so both errors and unwinds leave no unreachable state. The socket loop checks the step task's `JoinHandle`; an unexpected loop exit becomes a worker transport failure and uses the existing process respawn path instead of leaving a healthy-looking inactive worker.

The Rust bidi session and decoupled driver tasks run behind `catch_unwind`. A small terminal-ownership record tracks whether a terminal frame and close notification have already started. Panic cleanup cancels and removes stream state, stops related driver tasks, emits an internal error only when no terminal or prior cancellation owns the outcome, and notifies close hooks at most once. Every decoupled early, recovered, ordinary-error, and normal-done path records that ownership before invoking hooks, and panic cleanup retains the live request context.

Python stream termination is terminal-first: early-return paths mark and remove sessions before terminal sends or hooks can await. Decoupled sessions register before preprocess or model code can suspend, and every post-cancel return, early response, or exception respects the cancellation that already owns the stream. Typed chat and completion streams close their source in `finally` and emit one done, error, or cancel close notification.

Python unary, route, and typed error exits drain custom metrics when the error response has no metrics carrier. Synchronous custom-route handlers run through `asyncio.to_thread`, while async handlers and callback order stay on the event loop. Rust hot reload uses `try_write`; an active stream causes an immediate `handled=false` response and the existing restart fallback rather than a delayed timeout.

No protobuf message, public route shape, or worker configuration changed.

## Alternatives considered

**Kill the whole worker for every backend panic.** Rejected for ordinary request and stream callbacks because the runtime already isolates those failures and keeps healthy requests serving. An unexpected continuous-batching loop exit still escalates to process supervision because no progress owner remains.

**Rely on core request and idle timeouts as the primary cleanup.** Rejected: timeouts are backstops, not terminal-frame delivery or exactly-once hook semantics, and they leave healthy-looking workers and retained state for minutes.

**Serialize hot reload behind every long-lived stream.** Rejected because it defeats in-process reload and eventually causes the same full restart after a delay. Immediate fallback makes the existing behavior explicit and bounded.

**Only correct the ServerProxy documentation.** Rejected because synchronous route handlers would still be able to stall unrelated requests, cancellation, and health processing for the duration of a loopback call.

## Consequences

Catching a panic does not repair arbitrary backend state, so a model that panics on every input can still fail every request; containment guarantees cleanup and service availability for other inputs, not model correctness. Offloading synchronous routes gives them the thread-based execution the `ServerProxy` documentation already promised, but cancellation cannot interrupt a blocking thread. Terminal-first cleanup deliberately lets the first terminal transition win a race with cancellation.

The Python metrics buffer remains per-worker rather than truly request-local. Draining on an error can discard a value just reported by another in-flight request, but that buffer already allowed cross-request attribution; the change removes unbounded growth and deterministic stale carryover without adding shared state.

## Verification

- Rust: 203 `worker-runtime` unit tests, 12 protocol contract tests, and 9 startup contract tests pass; clippy with warnings denied and rustfmt pass.
- Python: 362 focused worker, route, unary, typed, streaming, and regression tests pass with one pre-existing skip.
- Regression tests cover CB step/prefill panics, bidi and decoupled task panics, every decoupled terminal shape, close-hook panic after a terminal, request-context preservation, preprocess cancellation races, typed source cleanup, metrics drain, and blocked synchronous routes.
- Architecture, file-size, comment-language, and Agent Notes gates pass.

## Related

[Inference hot-path integrity](2026-12-08-inference-hot-path-integrity.md) extends the same ownership rules to inline stream registration, typed OpenAI close notifications, bidi reorder-buffer overflow, batch metrics, and request payload ownership.
