# Agent Note: Worker error origin classification

Status: implemented

## Problem

The core treated every non-4xx worker error as a worker-level failure: it was
scored against the worker's outlier state and retried on another worker. A
deterministic exception in model code (`ValueError` in `predict`) therefore
tripled compute, could eject every healthy worker after the configured streak,
and could make a model flap even though no worker was unhealthy.

The same event was rendered inconsistently by transport: unary HTTP/gRPC
forwarded the raw `ExceptionType: message` to the client, while streaming
converted an unstructured worker exception to `service temporarily
unavailable`. The full traceback was never logged: the default ERROR line
carried only the type, message, and deepest frame.

## Decision

- **Wire.** `SingleResponse.error_origin` and
  `BatchItemResponse.error_origin` carry one of `model` (author-declared
  `HTTPException`/typed error), `internal` (unexpected exception in model
  code), `cancel` (cancellation/deadline), or `worker`
  (infrastructure/malformed response). Absent preserves legacy behavior.
  Python sets it in `_make_error_response` / `_make_batch_item_error`; the
  Rust SDK derives it from `BackendError` (`DeadlineExceeded` -> `cancel`,
  `Internal` -> `internal`, every author-declared class -> `model`).
- **Dispatch.** 4xx stays verbatim/not scored/not retried. A `model` 5xx is
  not scored and is retried only for 429/502/503/504; other statuses fail
  fast. `internal` and `cancel` fail fast without scoring. `worker` or absent
  5xx keeps the existing retry + outlier scoring. `BatchError` gained a
  `retryable` flag so the retry loop stops on deterministic failures.
- **Batch responses.** The core delivers every per-item response and scores
  the worker only when at least one failed item has origin `worker` or is
  missing; model/internal/cancel item failures leave worker health untouched.
  A delivered batch is not retried.
- **Rendering.** HTTP and gRPC unary, and gRPC batch items, pass `model`
  detail through and keep the `cancel` 504/deadline shape. `internal` and
  `worker` detail is sanitized to `500` / `service temporarily unavailable`
  (gRPC `INTERNAL`) and logged server-side. This removes the unary/stream
  asymmetry.
- **Diagnosability.** The Python worker logs one bounded ERROR event with the
  full traceback newline-escaped (`\\n`, 8 KiB cap) alongside the locator, so
  the Rust stderr forwarder does not split it into many events.

## Alternatives considered

- **Infer origin from `error_type`.** The default `HTTPException` type is
  `model_error` and unexpected exceptions use `server_error`, but authors can
  override the type freely; inference would silently misclassify.
- **Treat unexpected exceptions as retryable worker failures.** Retrying a
  deterministic code failure only burns compute elsewhere and can eject
  healthy workers; `internal` deliberately fails fast.
- **Infer origin from status code.** A model may intentionally raise 500 and
  an infrastructure failure may surface as 500; status alone cannot separate
  them.
- **Sanitize everything.** Hides deliberate model validation errors and breaks
  clients relying on typed messages.

## Consequences

- A model bug that raises `ValueError` no longer trips the outlier breaker or
  causes three worker attempts per request; the client sees a generic 500 and
  the server log carries the traceback.
- Author `HTTPException` detail still reaches the client, including 503
  transient hints (retried but not scored).
- A legacy worker that omits `error_origin` keeps the old retry/scoring and
  pass-through behavior, so mixed deployments degrade gracefully.
- The Python and Rust workers must stamp the origin for the new policy to
  apply; worker-origin failures are the only class that can still eject a
  worker.
- Review evidence: engine 1282 tests, transport-http 635, transport-grpc 244,
  worker-runtime 255, Python 195, clippy and file-size ratchet green.
