# Agent Note: Repository index readiness state and filtering

Status: proposed

## Problem

Triton's `POST /v2/repository/index` accepts an optional JSON body
`{"ready": bool}` and reports each model's `state` (`READY`/`UNAVAILABLE`) with
a `reason`. lite-server's repository index handler
(`repository_index_handler` in
`crates/transport-http/src/http/handlers/admin.rs`) takes no body and returns
`{"models":[...]}` with disk-oriented fields but no lifecycle state, so an
operator cannot ask "which models are actually serving right now?" — the
registry knows (`VersionStatus::is_serving` in
`crates/engine/src/registry/types.rs`), but the index does not say. The gap
assessment in
[the Triton parity gap assessment](../../implemented/feature/2026-12-03-triton-parity-gap-assessment.md)
dispositioned this row as implement in the 0.9.x line.

The subtlety is that the index merges two kinds of rows: versions registered
in the registry (which have a lifecycle state) and disk-only artifacts such as
`.lma` files (which do not). An artifact row must never inherit a `READY`
state from a same-named active version — presence on disk is not evidence of
a loaded, serving version.

## Proposal

If approved:

- Move the index handler out of the file-size-baselined `admin.rs` into a new
  `handlers/repository.rs`, keeping the `{"models":[...]}` wrapper and every
  existing field untouched.
- The request body becomes optional. An empty body preserves today's behavior
  exactly. A non-empty body is parsed strictly as `{"ready": bool}` with
  `ready` optional; unknown fields or wrong types return 400.
- The engine joins its disk scan with the registry and adds two fields per
  model entry:
  - `state`: `READY` when the version's status `is_serving()` (`Ready` or
    `Impaired` — an impaired version still takes traffic); `UNAVAILABLE` for
    every other registered lifecycle state and for disk-only versions.
  - `reason`: the concrete lifecycle state for unavailable registered
    versions, or `not loaded` for disk-only entries.
- `.lma` artifact rows report `UNAVAILABLE` with reason `not loaded`; they
  never inherit state from a same-named active version, so an artifact cannot
  be misreported as serving.
- `ready=true` filters the response to `READY` entries only; `ready=false`
  (or absent) returns everything, matching Triton's filter semantics within
  lite-server's wrapped response shape.
- The response keeps its wrapper and private fields, so the `/v2`
  server-metadata `extensions` list does not gain `model_repository`:
  Triton's extension promises its bare-array repository shape, and
  advertising it would misdescribe the wire format. `docs/protocol.md`
  records the deviation from Triton's bare array.
- The WebUI BFF proxies this endpoint generically; the work includes checking
  that the proxy forwards a POST body, adding a fix with a pytest regression
  only if a gap is found. No UI changes.

## Alternatives considered

**Adopt Triton's bare-array response.** Rejected: the wrapped shape and its
private fields are already consumed by the WebUI and existing operators;
breaking them buys conformance to a shape no lite-server client asked for.

**Report `READY` from disk presence.** Rejected: a model directory on disk
says nothing about a loaded worker; conflating the two would tell operators a
model is serving when requests to it would fail.

**Require the body unconditionally.** Rejected: every existing caller sends an
empty body; making the body mandatory would break them for no expressiveness
gain, since an absent body already means "no filter".

**Declare `model_repository` and adjust the shape later.** Rejected:
extensions are claims about the current wire contract, not aspirations; the
honest list stays shorter until the shape actually matches.

## Acceptance criteria

- An empty-body POST preserves the existing wrapper, entry ordering, and every
  pre-existing field while adding only `state` and `reason`.
- `{"ready": true}` returns only serving entries; `{"ready": false}` and an
  absent `ready` key return the full index.
- Every registered lifecycle state maps to the documented `state`/`reason`
  pair, with `Ready` and `Impaired` producing `READY`.
- A disk-only version reports `UNAVAILABLE` with reason `not loaded`.
- A `.lma` artifact row is never `READY` by virtue of a same-named active
  version, pinned by a dedicated test.
- Malformed JSON, unknown body fields, and wrong-typed `ready` return 400.
- The BFF forwards the POST body end to end (or the gap and its fix are
  recorded with a pytest regression).
- `docs/protocol.md` documents the state/reason vocabulary and the bare-array
  deviation; `/v2` metadata does not list `model_repository`.

## Risks

- **Registry/disk skew.** The join can observe a version mid-transition;
  reporting the state read at scan time is accepted, but the docs must not
  promise transactional consistency across entries.
- **Breaking existing consumers.** Any accidental change to old fields breaks
  the WebUI; the routes/contract tests and a field-preservation test are the
  guard.
- **Impaired-as-ready misreading.** Operators may read `READY` as fully
  healthy; the docs must state that `Impaired` still serves traffic and
  therefore reports `READY`, with health detail available on the health
  endpoints.
