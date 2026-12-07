//! Bidi session metrics documents matching Python's `BidiSessionMetrics.to_dict()`.
//!
//! Aggregates per-session [`BidiRecord`] timings into the same keys the Python
//! analyzer emits. Percentiles reuse [`stream_metrics`]'s helper so both
//! documents interpolate and round identically. Sections without data are
//! omitted rather than emitted as zeros.
//!
//! [`stream_metrics`]: crate::stream_metrics

use serde_json::{json, Map, Value};

use crate::bidi::BidiRecord;
use crate::stream_metrics::{percentile_object, round_to};

/// Compute the bidi metrics document for one run.
///
/// `failed_sessions` comes from the enclosing result's failed count, and
/// `window_secs` from its measured window; both line up with the unary result.
#[must_use]
pub fn compute(
    records: &[BidiRecord],
    transport_label: &str,
    pacing_label: &str,
    failed_sessions: u64,
    window_secs: f64,
) -> Value {
    // Python returns before computing sessions_per_sec for an empty record
    // set, so no throughput section is emitted even when a window exists.
    if records.is_empty() {
        return json!({
            "transport": transport_label,
            "pacing_mode": pacing_label,
            "sessions": 0,
            "failed_sessions": failed_sessions,
            "open_latency_ms": percentile_object(&[]),
            "close_to_final_ms": percentile_object(&[]),
            "session_duration_ms": percentile_object(&[]),
            "chunks_per_session": percentile_object(&[]),
        });
    }

    let open_values: Vec<f64> = records
        .iter()
        .filter_map(|record| record.open_latency_ms)
        .collect();
    let close_values: Vec<f64> = records
        .iter()
        .filter_map(|record| record.close_to_final_ms)
        .collect();
    let duration_values: Vec<f64> = records
        .iter()
        .filter_map(|record| record.session_duration_ms)
        .collect();
    let chunk_counts: Vec<f64> = records
        .iter()
        .map(|record| record.consumer_chunks as f64)
        .collect();
    let roundtrips: Vec<f64> = records
        .iter()
        .flat_map(|record| record.chunk_roundtrips_ms.iter().copied())
        .collect();

    let mut document = Map::new();
    document.insert(String::from("transport"), json!(transport_label));
    document.insert(String::from("pacing_mode"), json!(pacing_label));
    document.insert(String::from("sessions"), json!(records.len()));
    document.insert(String::from("failed_sessions"), json!(failed_sessions));
    document.insert(
        String::from("open_latency_ms"),
        percentile_object(&open_values),
    );
    document.insert(
        String::from("close_to_final_ms"),
        percentile_object(&close_values),
    );
    document.insert(
        String::from("session_duration_ms"),
        percentile_object(&duration_values),
    );
    document.insert(
        String::from("chunks_per_session"),
        percentile_object(&chunk_counts),
    );

    if !roundtrips.is_empty() {
        document.insert(
            String::from("chunk_roundtrip_ms"),
            percentile_object(&roundtrips),
        );
    }
    if window_secs > 0.0 {
        document.insert(
            String::from("sessions_per_sec"),
            json!(round_to(records.len() as f64 / window_secs, 2)),
        );
    }

    Value::Object(document)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(consumer_chunks: u64, roundtrips: &[f64]) -> BidiRecord {
        BidiRecord {
            open_latency_ms: Some(10.0),
            chunk_roundtrips_ms: roundtrips.to_vec(),
            consumer_chunks,
            producer_chunks: consumer_chunks,
            close_to_final_ms: Some(5.0),
            session_duration_ms: Some(100.0),
            total_bytes_sent: 42,
            total_bytes_recv: 42,
        }
    }

    #[test]
    fn empty_records_emit_zeroed_common_section() {
        let value = compute(&[], "ws", "lock_step", 3, 1.0);

        assert_eq!(value["transport"], json!("ws"));
        assert_eq!(value["pacing_mode"], json!("lock_step"));
        assert_eq!(value["sessions"], json!(0));
        assert_eq!(value["failed_sessions"], json!(3));
        assert_eq!(value["open_latency_ms"]["mean"], json!(0.0));
        assert_eq!(value["close_to_final_ms"]["p99"], json!(0.0));
        assert_eq!(value["session_duration_ms"]["max"], json!(0.0));
        assert_eq!(value["chunks_per_session"]["min"], json!(0.0));

        // Optional sections are absent, matching the Python early return.
        assert!(value.get("chunk_roundtrip_ms").is_none());
        assert!(value.get("sessions_per_sec").is_none());
    }

    #[test]
    fn percentiles_cover_roundtrips_and_consumer_chunks() {
        let records = vec![record(2, &[10.0, 20.0]), record(4, &[30.0])];
        let value = compute(&records, "ws", "lock_step", 1, 2.0);

        assert_eq!(value["sessions"], json!(2));
        assert_eq!(value["failed_sessions"], json!(1));
        assert_eq!(value["chunks_per_session"]["mean"], json!(3.0));
        assert_eq!(value["chunks_per_session"]["max"], json!(4.0));
        assert_eq!(value["open_latency_ms"]["mean"], json!(10.0));
        assert_eq!(value["close_to_final_ms"]["mean"], json!(5.0));
        assert_eq!(value["session_duration_ms"]["mean"], json!(100.0));

        // Three pooled roundtrips: mean 20, p50 20.
        assert_eq!(value["chunk_roundtrip_ms"]["mean"], json!(20.0));
        assert_eq!(value["chunk_roundtrip_ms"]["p50"], json!(20.0));

        // Two sessions over a two-second window.
        assert_eq!(value["sessions_per_sec"], json!(1.0));
    }

    #[test]
    fn session_throughput_is_omitted_without_a_window() {
        let records = vec![record(1, &[])];
        let value = compute(&records, "grpc", "real_time", 0, 0.0);

        assert_eq!(value["transport"], json!("grpc"));
        assert_eq!(value["pacing_mode"], json!("real_time"));
        assert!(value.get("sessions_per_sec").is_none());
    }

    #[test]
    fn chunk_roundtrip_section_is_omitted_for_paced_sessions() {
        let records = vec![record(3, &[]), record(5, &[])];
        let value = compute(&records, "ws", "speedup", 0, 1.0);

        assert!(value.get("chunk_roundtrip_ms").is_none());
    }
}
