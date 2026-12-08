# Agent Note: Release hardening for stream and worker lifecycles

Status: implemented

## Problem

The pre-release audit found deterministic stream data loss, incomplete worker and route cancellation, unsafe continuous-batching teardown, response APIs with no execution consumer, recycle and drain races, inconsistent authentication and error disclosure, connections that delay shutdown, and a download state machine that can corrupt resumed artifacts. Documentation and release metadata also disagreed with the implementation in several user-facing places.

The bidi reorder buffer accepted 64 commands while the session channel held 16, and every delivery used an ignored `try_send`; a burst of 17–64 buffered commands, or a full channel after registration, silently truncated a conversation. Clean close joined a drain that a model-held `BidiSender` clone could keep open indefinitely. Route streaming registered no cancellation state in either worker runtime, so a disconnected client left an infinite generator running.

Python continuous batching closed a running event loop from the receive thread on stop and let teardown race an executing `model.step`, while the same ZeroMQ socket was used by two threads. Stream-source closing missed `aclose`-only iterators and SDK `close()` coroutines, and the public `BackgroundTask` field was never executed.

The engine's single-worker fast path ignored a recycling claim, so batches could be sent into a draining PAIR peer and hang until the transport backstop. Drain could also miss a submission that had already selected the queue. Unknown explicit versions and canary-pin misses bypassed the unknown-model auth gate, and streaming errors echoed unstructured worker exception text that unary responses sanitize. Cleartext HTTP kept idle keep-alive/h2c connections open through shutdown, and the WebUI could append a resumed download to the wrong file or route an SSE request through the bounded unary client.

## Decision

Bidi buffering keeps the 64-command cap but delivers under one critical section (`streams` then `pending_commands`) with `try_send` only; a full channel poisons the id under the same lock, exactly one observer ships the terminal error, and the session is cancelled like any other cancel. Open detaches the buffer through the same flush, so a prefix that does not fit is refused rather than truncated. A cancel that races registration stops the open before user code runs. A one-shot drain-stop signal lets the session flush everything `on_close` queued and then exit without waiting for retained sender clones.

Custom route streams register `ActiveStream::Route` under the request uid before any user code, reclaimed by an RAII guard on every exit; iteration selects on `RouteContext.cancellation` and a cancel fires the close hook once with `Cancel` without a terminal frame. The Python route path registers the request task in `active_streams` before the handler and deregisters terminal-first.

Continuous batching splits ownership: the caller thread owns the socket and all sends, the step thread owns the event loop and every model call, and an outbound queue plus an inproc wakeup PAIR connects them. Each wakeup endpoint is created, used, and closed by one thread. Stop sets an event and joins the step thread before returning, so teardown cannot race model code; the step thread closes its own loop.

Stream sources close through `aclose()` when present, schedule coroutine-valued `close()` results on the loop with exception retrieval, and otherwise use the existing generator-thread close. `BackgroundTask` awaits async callables, runs sync callables off the loop, and executes only after the response send succeeded (unary, early, route unary, and route streaming Done), with exceptions isolated.

`begin_drain` accounting happens while the queue entry guard is held. Worker selection returns `Option`: dead and recycling slots are never candidates, single-worker versions defer instead of using a draining slot, and the dispatch task waits for the replacement or its deadline, then re-increments, re-checks the claim, and backs out on a lost race. Recycle claim/release/`is_recycling` and the drain's in-flight load use SeqCst. A failed graceful respawn releases the claim and marks the slot dead when no process remains.

All inference transports resolve a missing (model, version) through the unknown-model auth gate, including canary-pin misses, and structured `HTTPException` payloads remain the only ones that pass through; unstructured stream errors are sanitized like unary errors, with a `retry-after` hint on transient Unavailable statuses.

Each cleartext connection subscribes to a shutdown watch channel before spawning and runs hyper's `graceful_shutdown` when it fires, which closes idle keep-alive and h2c framing while letting an active exchange finish; the outer forced-shutdown backstop is unchanged.

WebUI restarts truncate the target, resume only when the selected file's size matches the stored offset and an ETag is known, retry once from zero on 416, and release bodies on every exit. `/events` is classified as streaming by route as well as by Accept, registration hashes outside the auth database lock, the instances temp file is created owner-only, HEAD/OPTIONS are reads, and the legacy multipart path shares the envelope error parser.

Documentation states the real crash policy (no automatic respawn; `health_check_kill_threshold > 0` opts into kill-and-respawn), the workspace license is MIT to match the published package, and the release job depends on the same-workflow test jobs before publishing.

## Alternatives considered

**Catch and hide the continuous-batching shutdown exception.** Rejected because the step thread could still execute model code while teardown releases accelerator and socket resources.

**Increase only the bidi channel capacity.** Rejected because steady-state producers can still exceed any fixed capacity; overflow must become an explicit terminal error and ordered delivery must include concurrent flush tasks.

**Wait indefinitely for model-held sender clones.** Rejected because it contradicts the sender contract and leaks sessions after a clean close.

**Block the socket thread when the inbound queue is full.** Rejected because it would prevent stop processing; the bounded queue applies backpressure only to accepted requests and a hung model is reaped by the worker kill timeout.

**Fail every request admitted during a single-worker recycle.** Kept only as the deadline fallback: waiting for the replacement preserves normal recycle traffic, while the deadline produces a retryable 503 instead of a silent backstop hang.

**Enable crash auto-respawn to match the documentation.** Deferred as a separate availability-policy decision; this change corrects the documentation rather than altering crash-loop behavior immediately before release.

**Remove the public background-task field.** Rejected because it is already exported and modeled after the Starlette response contract; implementing the contract is less surprising than silently removing it.

**Poll the reorder buffer from the producer.** Rejected for production code; only the ordering stress test throttles its producer below the poison cap, and the production path still refuses overflow explicitly.

## Consequences

Overflow after some commands were already delivered can still execute one in-flight `on_chunk` before cancellation is observed; its output is dropped and no terminal is emitted, but strictly zero post-overflow callbacks would need a capacity preflight the mpsc API does not expose. Route registration also exists briefly for unary route calls; a cancel racing a unary reply flips a token that path ignores.

A genuinely hung model makes continuous-batching stop wait for the server's SIGKILL, which is the deliberate alternative to racing teardown with model code. Outbound queue overflow drops the newest frame rather than blocking the step thread.

A single-worker recycle without `request_timeout` waits up to `startup_timeout + worker_kill_timeout`; a stream-heavy recycle that exceeds that window yields a retryable 503. Waiting uses a 20 ms poll because `reset` has no completion notification.

h2 graceful shutdown depends on the peer answering the server PING; a dead peer still waits for the outer backstop. Download resume cannot detect a same-size but different local file, and 416 recovery retries once.

## Verification

Every behavioral fix landed with a regression test demonstrated to fail against the previous implementation:

- Worker runtime: 16/17/64/65-command buffers, full channel after registration, poisoned close, retained-clone clean close, concurrent flush order, and infinite route cancellation failed before the fix (silent truncation, no error, reordered frames, hung close, missing route registration) and pass after.
- Engine: single-worker recycle, replacement wake-up, failed-respawn fast failure, and the deterministic drain/submit gate failed before and pass after.
- Python: active-sequence stop, real inproc ZMQ concurrency, `aclose`-only and coroutine `close()` sources, route cancel, and post-send background execution failed before and pass after.
- Transport: explicit unknown versions and canary misses returned Unavailable/NotFound anonymously before and gate to Unauthenticated after; stream errors echoed raw exception text before and are sanitized after; idle keep-alive/h2c shutdown timed out before and completes after.
- WebUI: restart truncation, offset/ETag validation, 416 recovery, route-based SSE classification, auth lock ordering, temp-file mode, HEAD/OPTIONS, and the multipart error envelope failed before and pass after.

Final package runs: engine 1149 passed (2 ignored), transport-http 561, transport-grpc 233, worker-runtime 228; Python 527 passed in the broader suites (four optional `jsonschema`-extra tests excluded locally); WebUI 310 and BFF 229 passed; UI production build succeeded. rustfmt, `cargo clippy --all-targets --all-features -- -D warnings`, architecture, workspace metadata, comment language, file-size ratchet, e2e port ownership, Agent Notes, and the tool self-tests all pass.

## Related

[Inference hot-path integrity](2026-12-08-inference-hot-path-integrity.md) established the bidi reorder buffer and terminal ownership this work extends. [Worker exception containment and terminal cleanup](2026-12-08-worker-exception-containment.md) records the spawned-task ownership constraints.
