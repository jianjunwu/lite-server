//! Hook-level early-return probe shared with the worker parity suite.
//!
//! The Python parity model short-circuits a callback chain by returning
//! `ctx.respond(...)`; the Rust callback trait does the same with
//! `CallbackFlow::Respond`. Requests opt in through `x-early-hook`, so the
//! probe stays inert for every other contract test.

use worker_backend::CallbackFlow;
use worker_sdk::{BackendError, WorkerResponse};

fn response(name: &str) -> Result<WorkerResponse, BackendError> {
    WorkerResponse::json(&serde_json::json!({ "early": name }))
        .map_err(|error| BackendError::internal(error.to_string()))
        .map(|response| response.with_header("x-early-return", name))
}

/// Continue the chain unless the request selected `name`, in which case the
/// hook short-circuits with the same JSON body and header the Python model
/// returns.
pub(super) fn early(requested: Option<&str>, name: &str) -> Result<CallbackFlow, BackendError> {
    if requested != Some(name) {
        return Ok(CallbackFlow::Continue);
    }
    Ok(CallbackFlow::Respond(response(name)?))
}

/// Model-stage counterpart of [`early`]: requests opt in through
/// `x-early-stage`, and a match means the stage returns the response instead
/// of its value (Python parity: `decode_request` / `predict` returning a
/// `Response`).
pub(super) fn stage(
    requested: Option<&str>,
    name: &str,
) -> Result<Option<WorkerResponse>, BackendError> {
    if requested != Some(name) {
        return Ok(None);
    }
    response(name).map(Some)
}
