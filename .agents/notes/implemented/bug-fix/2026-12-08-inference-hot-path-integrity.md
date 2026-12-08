# Agent Note: Inference hot-path integrity

Status: implemented

## Problem

Four ownership gaps affected the inference hot path. A batch-level worker metrics payload was copied to every item response and recorded once per item, multiplying every aggregate counter. Request bodies occupied both the legacy metadata payload field and the request data field, multiplying protobuf encoding and IPC traffic. Rust uni-stream, typed OpenAI, and bidi-factory registration could be bypassed by panic cleanup even though the client received a terminal error. The bounded queue used to order early bidi commands discarded overflow without notifying either endpoint.

Review exposed two adjacent gaps in the same ownership contracts. Typed OpenAI streams never drove `on_stream_close` on ordinary exits, unlike the Python consumers. An initial overflow fix checked the queue before stream registration, but the check and queue detach were not atomic; an overflow in that window could leave a registered stream with no driver.

The earlier [worker exception containment decision](2026-12-08-worker-exception-containment.md) already established terminal ownership and close-hook cleanup for spawned stream tasks. This work extends the same constraints to inline registration paths and to response and payload ownership.

## Decision

Batch response metrics are recorded once at dispatch, independently of item waiter liveness, and are not attached to item responses. Genuine single responses retain their existing waiter-owned recording. Warmup batches remain excluded, and per-item errors do not cause the aggregate to be recorded again. Ensemble steps that use a batching queue now record their actual batch aggregate at the same boundary.

The legacy `RequestMeta.payload` field is cleared at every final worker-request builder. The body remains in `Single.data`, `BatchItem.data`, `StreamOpen.data`, or `RouteCall.data`. The protobuf schema and generated code are unchanged, so older workers interoperate with empty metadata payloads and older cores may still populate the field.

Every Rust stream shape that registers before running user code now owns panic containment at the stream boundary. Uni and typed OpenAI drivers share `StreamTerminal` with the existing spawned shapes, mark close notification before invoking hooks, reclaim registration through the normal cancel path, and emit at most one terminal frame. A panicking close hook is never re-driven. The synchronous bidi factory uses the existing failed-open error tail after an unwind.

Typed OpenAI streams also drive `on_stream_close` exactly once on ordinary exits: `Done` on exhaustion, `Error` on failure or invalid input, `Cancel` on cancellation, and `Deadline` on a deadline cut. Existing terminal-frame behavior is unchanged.

The bidi reorder buffer remains capped at 64 commands and nonblocking. Overflow poisons the entry and produces one explicit stream error instead of silently dropping commands. The open observes the detached queue once immediately after its early registration; an overflow found there cancels that registration, sends the error only if no frame already did, and returns before constructing a session. This single observation point covers overflow before and during registration without nesting the stream and pending locks.

## Alternatives considered

**Attach batch metrics to only the first item.** Rejected because accounting would depend on that item's waiter remaining alive. Dispatch owns the batch response regardless of client cancellation.

**Record batch metrics in every transport.** Rejected because HTTP, gRPC unary, and ensemble consumers do not share a common live waiter and would retain the fan-out problem.

**Remove the protobuf metadata payload field.** Rejected because the field is part of the existing Python/Rust worker wire schema. New senders leave it empty without changing generated code.

**Catch panics only at the socket request boundary.** Rejected because the outer boundary can return an error but cannot identify the registered stream, reclaim its state, or honor terminal and close-hook ownership.

**Check for overflow before registration.** Rejected because the check and queue detach straddle registration. Handling the detached state after registration covers every interleaving with one cleanup path.

**Drain the buffered prefix after overflow, make the queue unbounded, or block the socket thread.** Rejected respectively because they execute a truncated conversation, permit unbounded memory growth, and stall the thread that drains worker output.

## Consequences

Internally batched gRPC unary responses no longer expose the same batch aggregate on every item; their per-item `metrics` field is empty, matching the direct gRPC batch RPC convention. Server-side accounting records the aggregate once. Ensemble batch steps now contribute worker metrics even though their previous consumers did not record them; single-response ensemble attribution is unchanged.

Clearing metadata payload removes redundant protobuf bytes and copies but does not change the transport-local metadata builder or the public worker schema. Python workers continue accepting both old and new senders.

Typed stream callbacks now observe ordinary streams they previously missed, restoring the documented Python parity. Overflow changes a silent data loss into a visible terminal error. A panicking close hook on a uni stream still turns the run into an error terminal rather than Done, preserving the previous observable behavior while adding cleanup.

## Verification

Each new regression test was run against its unfixed implementation and failed before the fix. The panic tests cover registration-time and mid-stream unwinds, typed factories, close-hook panics, and bidi factories. Overflow tests cover the 64-command boundary, exactly-once reporting, cancellation and close cleanup, and deterministic overflow during registration. Typed close tests cover chat and completions across completion, failure, invalid input, cancellation, deadline, and hook panic.

- Engine: 1142 passed, 2 ignored; transport-http: 544 passed; transport-grpc: 225 passed.
- Worker runtime: 221 unit, 12 protocol contract, 9 startup contract, and 1 doc test passed.
- Clippy with warnings denied passed for engine, both transport crates, and worker-runtime with all targets and features.
- rustfmt, architecture, file-size, comment-language, and Agent Notes gates passed.

## Related

[Worker exception containment and terminal cleanup](2026-12-08-worker-exception-containment.md) records the original spawned-task ownership decision and Python parity constraints.
