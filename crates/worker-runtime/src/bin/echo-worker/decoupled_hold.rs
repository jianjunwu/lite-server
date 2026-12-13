//! `predict_decoupled` body for the echo backend.

use super::*;

pub(super) async fn predict_decoupled(
    _backend: &Echo,
    input: Value,
    ctx: &RequestContext,
    sender: ResponseSender<Value>,
) -> Result<(), BackendError> {
    // Contract probe: emit one chunk, then hold the session open until the
    // runtime reclaims it. This is the shape that keeps a `RuntimeState`
    // clone alive past stop.
    if input
        .get("decoupled_hold")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        sender.send(json!({ "chunk": 0 })).await?;
        ctx.cancellation.cancelled().await;
        return Ok(());
    }
    // `{"decoupled": n}` controls the pushed chunk count.
    let count = input
        .get("decoupled")
        .and_then(Value::as_u64)
        .unwrap_or(3)
        .min(64) as usize;
    for index in 0..count {
        sender.send(json!({ "chunk": index })).await?;
    }
    sender.close().await
}
