//! Continuous-batching per-sequence parity probe for the echo worker.
//!
//! `{"probe_sequence": true, "label": ...}` opts a CB request in: prefill
//! stores the label in the sequence's own state bag, every step appends a
//! `[label, x-cb-probe header, generated-so-far]` row read through the
//! sequence's own context, and `encode_sequence` echoes the rows. The
//! Python CB echo model (tests/parity/models.rs) implements the same probe;
//! the `cb_sequence_context` fixture compares the two runtimes.

use bytes::Bytes;
use serde_json::{json, Value};
use worker_sdk::{ActiveSequence, RequestContext};

/// Per-sequence probe state: `label` comes from the request body, so two
/// concurrent sequences carry different values in their own state bags.
struct CbProbe {
    label: String,
    rows: std::sync::Mutex<Vec<Value>>,
}

/// Arm the probe at prefill time when the request opted in.
pub(super) fn record_prefill(input: &Value, ctx: &RequestContext) {
    if input
        .get("probe_sequence")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        ctx.state.insert(CbProbe {
            label: input
                .get("label")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            rows: std::sync::Mutex::new(Vec::new()),
        });
    }
}

/// One step token for `sequence`, recording the probe row when armed. The
/// row reads the sequence's own state label, its own request metadata, and
/// its own generated-token count — a batch-level ctx would attribute the
/// first sequence's values to every row.
pub(super) fn step_token(sequence: &ActiveSequence<Value>) -> Bytes {
    if let Some(probe) = sequence.state().get::<CbProbe>() {
        let header = sequence
            .meta()
            .headers
            .get("x-cb-probe")
            .map(str::to_string);
        probe
            .rows
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(json!([probe.label, header, sequence.generated.len()]));
    }
    Bytes::from_static(b"tok")
}

/// The accumulated probe rows for the completing sequence, if it was armed.
pub(super) fn rows(ctx: &RequestContext) -> Option<Value> {
    let probe = ctx.state.get::<CbProbe>()?;
    let rows = probe.rows.lock().unwrap_or_else(|e| e.into_inner()).clone();
    Some(json!(rows))
}
