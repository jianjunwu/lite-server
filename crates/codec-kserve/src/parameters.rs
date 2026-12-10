//! KServe unary scheduling parameters (the top-level `parameters` object).
//!
//! Triton clients pass scheduling controls in the request `parameters`
//! object: `timeout` (int64, microseconds), `priority` (non-negative int64),
//! `sequence_id` (string or uint64), and the sequence-lifecycle markers
//! `sequence_start` / `sequence_end` (strict booleans). Parsing is
//! strict-typed but best-effort per field: a malformed field is ignored — a
//! bad hint degrades to no hint, never to a rejected request. The request
//! body is never rewritten; the sequence markers feed the core's
//! sequence-lifecycle enforcement and ride the wire meta to the worker.
//!
//! This module is transport-free: it reads JSON head bytes and returns plain
//! values. Mapping onto headers/deadlines is the transport adapter's job.

use serde_json::Value;

/// Scheduling parameters parsed from a KServe unary JSON body or a Triton
/// binary JSON head.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SchedulingParameters {
    /// `parameters.timeout`: a positive int64 in microseconds (the Triton
    /// unit). Non-positive, non-integer, or overflowing values are absent.
    pub timeout_micros: Option<i64>,
    /// `parameters.priority`: a non-negative int64 in Triton ordering
    /// (smaller = more urgent). Negative or non-integer values are absent.
    pub priority: Option<i64>,
    /// `parameters.sequence_id`: a non-empty string taken verbatim, or a
    /// non-zero uint64 rendered to its decimal string. Empty string and 0
    /// mean absent; every other JSON type is ignored.
    pub sequence_id: Option<String>,
    /// `parameters.sequence_start`: a strict JSON boolean. Any other type is
    /// ignored; an explicit `false` is preserved — it means not-a-boundary,
    /// which differs on the wire from the field being absent.
    pub sequence_start: Option<bool>,
    /// `parameters.sequence_end`: same strict-boolean contract as
    /// `sequence_start`.
    pub sequence_end: Option<bool>,
}

impl SchedulingParameters {
    /// `true` when no usable parameter was supplied (the common case).
    pub fn is_empty(&self) -> bool {
        self.timeout_micros.is_none()
            && self.priority.is_none()
            && self.sequence_id.is_none()
            && self.sequence_start.is_none()
            && self.sequence_end.is_none()
    }
}

/// Parse the top-level `parameters` object out of a KServe request head.
///
/// Never fails: a non-JSON head, a non-object root, a missing or non-object
/// `parameters` field, and per-field type violations all degrade to absent
/// values.
pub fn parse_scheduling_parameters(json_head: &[u8]) -> SchedulingParameters {
    let Ok(value) = serde_json::from_slice::<Value>(json_head) else {
        return SchedulingParameters::default();
    };
    scheduling_parameters(&value)
}

/// Same extraction from an already-parsed head value.
pub fn scheduling_parameters(head: &Value) -> SchedulingParameters {
    let Some(parameters) = head.get("parameters").and_then(Value::as_object) else {
        return SchedulingParameters::default();
    };
    // as_i64 rejects floats, strings, and u64 values beyond i64::MAX — the
    // strict-typed contract; the range filter then enforces positivity.
    let timeout_micros = parameters
        .get("timeout")
        .and_then(Value::as_i64)
        .filter(|&micros| micros > 0);
    let priority = parameters
        .get("priority")
        .and_then(Value::as_i64)
        .filter(|&priority| priority >= 0);
    let sequence_id = match parameters.get("sequence_id") {
        Some(Value::String(id)) if !id.is_empty() => Some(id.clone()),
        // as_u64 rejects floats and negatives; 0 is Triton's "no sequence".
        Some(Value::Number(id)) => id.as_u64().filter(|&id| id != 0).map(|id| id.to_string()),
        _ => None,
    };
    // as_bool rejects numbers and strings: "1" and 1 are NOT a marker.
    // Some(false) is preserved — an explicit not-a-boundary differs from
    // the field being absent on the wire.
    let sequence_start = parameters.get("sequence_start").and_then(Value::as_bool);
    let sequence_end = parameters.get("sequence_end").and_then(Value::as_bool);
    SchedulingParameters {
        timeout_micros,
        priority,
        sequence_id,
        sequence_start,
        sequence_end,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_all_fields_from_a_unary_json_body() {
        let head = br#"{
            "inputs": [{"name": "x", "shape": [1], "datatype": "FP32", "data": [1]}],
            "parameters": {"timeout": 2500000, "priority": 3, "sequence_id": "seq-9"}
        }"#;
        let params = parse_scheduling_parameters(head);
        assert_eq!(params.timeout_micros, Some(2_500_000));
        assert_eq!(params.priority, Some(3));
        assert_eq!(params.sequence_id.as_deref(), Some("seq-9"));
        assert!(!params.is_empty());
    }

    #[test]
    fn parses_a_triton_binary_json_head() {
        // The same top-level shape rides the binary head; per-input
        // binary_data_size parameters must not confuse the top-level read.
        let head = br#"{
            "inputs": [{"name": "a", "shape": [2], "datatype": "FP32",
                        "parameters": {"binary_data_size": 8}}],
            "parameters": {"timeout": 1, "sequence_id": 4242}
        }"#;
        let params = parse_scheduling_parameters(head);
        assert_eq!(params.timeout_micros, Some(1));
        assert_eq!(params.sequence_id.as_deref(), Some("4242"));
        assert_eq!(params.priority, None);
    }

    #[test]
    fn absent_or_non_object_parameters_yield_defaults() {
        for head in [
            &br#"{"inputs": []}"#[..],
            &br#"{"parameters": "bogus"}"#[..],
            &br#"{"parameters": 7}"#[..],
            &br#"[]"#[..],
            &b"not-json"[..],
            &b""[..],
        ] {
            let params = parse_scheduling_parameters(head);
            assert!(params.is_empty(), "head {head:?} must parse to defaults");
        }
    }

    #[test]
    fn timeout_accepts_only_positive_int64_microseconds() {
        let parse = |v: Value| scheduling_parameters(&json!({"parameters": {"timeout": v}}));
        assert_eq!(parse(json!(1)).timeout_micros, Some(1), "1us is valid");
        assert_eq!(
            parse(json!(i64::MAX)).timeout_micros,
            Some(i64::MAX),
            "the full int64 range is valid"
        );
        for bad in [
            json!(0),
            json!(-5),
            json!(1.5),
            json!("1000"),
            json!(true),
            json!(null),
            json!(u64::MAX), // overflows int64
        ] {
            assert_eq!(
                parse(bad.clone()).timeout_micros,
                None,
                "timeout {bad} must be ignored, not rejected"
            );
        }
    }

    #[test]
    fn priority_accepts_only_non_negative_int64() {
        let parse = |v: Value| scheduling_parameters(&json!({"parameters": {"priority": v}}));
        assert_eq!(parse(json!(0)).priority, Some(0));
        assert_eq!(parse(json!(1)).priority, Some(1));
        assert_eq!(parse(json!(i64::MAX)).priority, Some(i64::MAX));
        for bad in [
            json!(-1),
            json!(2.5),
            json!("3"),
            json!(false),
            json!(u64::MAX),
        ] {
            assert_eq!(
                parse(bad.clone()).priority,
                None,
                "priority {bad} must be ignored, not rejected"
            );
        }
    }

    #[test]
    fn sequence_id_accepts_string_or_uint64() {
        let parse = |v: Value| scheduling_parameters(&json!({"parameters": {"sequence_id": v}}));
        assert_eq!(parse(json!("abc")).sequence_id.as_deref(), Some("abc"));
        assert_eq!(
            parse(json!("0")).sequence_id.as_deref(),
            Some("0"),
            "a string id is taken verbatim even when it spells a number"
        );
        assert_eq!(parse(json!(7)).sequence_id.as_deref(), Some("7"));
        assert_eq!(
            parse(json!(u64::MAX)).sequence_id.as_deref(),
            Some("18446744073709551615")
        );
        for absent in [
            json!(""),
            json!(0),
            json!(-1),
            json!(1.5),
            json!(true),
            json!(null),
            json!(["a"]),
        ] {
            assert_eq!(
                parse(absent.clone()).sequence_id,
                None,
                "sequence_id {absent} must be absent"
            );
        }
    }

    #[test]
    fn sequence_markers_accept_only_strict_booleans() {
        let parse = |v: Value| scheduling_parameters(&json!({"parameters": {"sequence_start": v}}));
        assert_eq!(parse(json!(true)).sequence_start, Some(true));
        assert_eq!(
            parse(json!(false)).sequence_start,
            Some(false),
            "false is a real value"
        );
        for bad in [
            json!(0),
            json!(1),
            json!("true"),
            json!(null),
            json!([true]),
        ] {
            assert_eq!(
                parse(bad.clone()).sequence_start,
                None,
                "sequence_start {bad} must be ignored, not rejected"
            );
        }

        let parse = |v: Value| scheduling_parameters(&json!({"parameters": {"sequence_end": v}}));
        assert_eq!(parse(json!(true)).sequence_end, Some(true));
        assert_eq!(parse(json!(false)).sequence_end, Some(false));
        for bad in [json!(0), json!("false"), json!(null)] {
            assert_eq!(
                parse(bad.clone()).sequence_end,
                None,
                "sequence_end {bad} must be ignored, not rejected"
            );
        }
    }

    #[test]
    fn sequence_markers_are_independent_per_field() {
        let params = scheduling_parameters(&json!({
            "parameters": {"sequence_start": "bogus", "sequence_end": true}
        }));
        assert_eq!(
            params.sequence_start, None,
            "a bad start must not poison end"
        );
        assert_eq!(params.sequence_end, Some(true));

        let params = scheduling_parameters(&json!({
            "parameters": {"sequence_start": true, "sequence_end": 1}
        }));
        assert_eq!(params.sequence_start, Some(true));
        assert_eq!(params.sequence_end, None);
    }

    #[test]
    fn sequence_markers_participate_in_is_empty() {
        // Present markers (even explicit false) make the parameters
        // non-empty — the flags are consumed by the envelope meta even
        // though no scheduling header is injected for them.
        assert!(!parse_scheduling_parameters(
            br#"{"parameters":{"sequence_start":false,"sequence_end":false}}"#
        )
        .is_empty());
        assert!(
            !parse_scheduling_parameters(br#"{"parameters":{"sequence_start":true}}"#).is_empty()
        );
        assert!(parse_scheduling_parameters(br#"{"parameters":{}}"#).is_empty());
    }

    #[test]
    fn one_bad_field_does_not_poison_the_others() {
        let params = scheduling_parameters(&json!({
            "parameters": {"timeout": "bogus", "priority": 2, "sequence_id": ""}
        }));
        assert_eq!(params.timeout_micros, None);
        assert_eq!(params.priority, Some(2));
        assert_eq!(params.sequence_id, None);
    }

    #[test]
    fn unknown_parameters_are_ignored() {
        let params = scheduling_parameters(&json!({
            "parameters": {"binary_data_output": true, "trace_level": 1}
        }));
        assert!(params.is_empty());
    }
}
