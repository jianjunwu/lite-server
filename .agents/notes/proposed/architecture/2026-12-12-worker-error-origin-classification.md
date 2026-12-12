# Agent Note: Worker error origin classification

Status: proposed

## Problem

The core treats every non-4xx worker error as a worker-level failure: it is
scored against the worker's outlier state and retried on another worker. A
deterministic exception in model code (`ValueError` in `predict`) therefore
triples compute, can eject every healthy worker after the configured streak,
and can make a model flap even though no worker is unhealthy.

The same event is rendered inconsistently by transport:

- unary HTTP/gRPC forward the raw `ExceptionType: message` to the client
  (`ModelError` is deliberately unsanitized);
- streaming converts an unstructured worker exception to
  `service temporarily unavailable`.

The full traceback is never logged: the default ERROR line carries only the
type, message, and deepest frame, and the docstring's promise of a DEBUG
traceback has no call site. Sanitizing the client view without fixing the log
would make production failures undiagnosable.

## Proposal

1. **Explicit origin on the wire.** Add
   `SingleResponse.error_origin` (`"model"` = author-declared
   `HTTPException`/typed error; `"worker"` = unexpected exception, panic, or
   infrastructure failure). Absent means legacy behavior. The Rust worker SDK
   sets it from `BackendError` kind; the Python worker sets it in
   `_make_error_response`.

2. **Dispatch policy.**
   - 4xx: unchanged — forwarded verbatim, not scored, not retried.
   - `origin = model`: forwarded verbatim, **not scored** against the worker.
     Retried only for the transient statuses already classified retryable
     (429/502/503/504); other statuses fail fast.
   - `origin = worker` or absent 5xx: current retry + outlier scoring.

3. **Rendering policy.** `origin = model` passes status/message/headers
   through (the author chose to expose them). `origin = worker` is sanitized
   on both unary and streaming to `500` / `service temporarily unavailable`;
   the internal detail stays in the server log. This removes the current
   unary/stream asymmetry.

4. **Diagnosability.** On the unexpected-error path the Python worker logs one
   ERROR event containing a bounded, newline-escaped full traceback (the Rust
   stderr forwarder splits on newlines, so the escape keeps it one event).
   The same detail is available on the `origin = worker` path without crossing
   the client boundary.

## Alternatives considered

- **Infer origin from `error_type`.** The default `HTTPException` type is
  `model_error` and unexpected exceptions use `server_error`, but authors can
  override the type freely; inference would silently misclassify.
- **Infer origin from status code.** A model may intentionally raise 500, and
  an infrastructure failure may surface as 500. Status alone cannot separate
  them.
- **Sanitize everything.** Hides deliberate model validation errors and breaks
  clients relying on typed messages.
- **Leave retry/ejection as is but fix docs.** The availability failure
  (ejecting healthy workers for a model bug) remains.

## Acceptance criteria

- A `ValueError` in `predict` is retried/scored under the worker policy and
  rendered sanitized to unary and streaming clients alike.
- An author `HTTPException(422, detail=...)` is delivered verbatim, not scored,
  and not retried.
- An author `HTTPException(503, ...)` remains retryable per the retry table.
- The server log contains a full bounded traceback for unexpected exceptions.
- Legacy workers that omit `error_origin` keep today's behavior.

## Risks

- A worker crash/transport failure has no origin field; it keeps the existing
  `WorkerCrashed` path.
- Authors who relied on raw `ValueError` text reaching the client lose that
  convenience; the log and `on_error` hook retain the detail.
- Retry policy for author 5xx is a behavior change; the status table is the
  single source of truth and is documented.
