//! Streaming metrics documents matching Python's `StreamMetrics.to_dict()`.
//!
//! The math mirrors `python/lite_server/benchmark/stream_metrics.py`: common
//! percentiles cover every model type, LLM adds token and inter-token metrics,
//! TTS/STT add a real-time factor, and a configured SLO adds goodput. Sections
//! without data are omitted rather than emitted as zeros.

use std::collections::BTreeMap;

use serde_json::{json, Map, Value};

use crate::spec::{StreamModelType, StreamOptions};
use crate::stats::percentile;
use crate::stream::StreamRecord;

/// Compute the stream metrics document for one run.
///
/// `window_secs` and `throughput` come from the enclosing [`BenchResult`], so
/// aggregate token throughput and goodput line up with the unary result.
///
/// [`BenchResult`]: crate::result::BenchResult
#[must_use]
pub fn compute(
    records: &[StreamRecord],
    options: &StreamOptions,
    window_secs: f64,
    throughput: f64,
) -> Value {
    let model = options.model_type;
    let mut document = Map::new();
    document.insert(String::from("mode"), json!(mode_name(model)));
    document.insert(String::from("requests"), json!(records.len()));
    document.insert(
        String::from("zero_chunk_requests"),
        json!(records
            .iter()
            .filter(|record| record.chunk_count == 0)
            .count()),
    );
    document.insert(
        String::from("total_chunks"),
        json!(records.iter().map(|record| record.chunk_count).sum::<u64>()),
    );
    document.insert(
        String::from("total_bytes"),
        json!(records.iter().map(|record| record.total_bytes).sum::<u64>()),
    );

    let active: Vec<&StreamRecord> = records
        .iter()
        .filter(|record| record.chunk_count > 0)
        .collect();
    document.insert(
        String::from("chunks_per_request"),
        percentile_object(
            &active
                .iter()
                .map(|record| record.chunk_count as f64)
                .collect::<Vec<f64>>(),
        ),
    );
    document.insert(
        String::from("ttft_ms"),
        percentile_object(
            &active
                .iter()
                .filter_map(|record| record.ttft_ms)
                .collect::<Vec<f64>>(),
        ),
    );
    document.insert(
        String::from("total_ms"),
        percentile_object(
            &active
                .iter()
                .filter_map(|record| record.total_ms)
                .collect::<Vec<f64>>(),
        ),
    );

    // Python returns early for an empty record set, so no model-specific
    // section is emitted; goodput is still attached for an explicit SLO.
    if !records.is_empty() {
        match model {
            StreamModelType::Llm => compute_llm(&mut document, &active, window_secs),
            StreamModelType::Tts | StreamModelType::Stt => {
                compute_rtf(&mut document, &active, model);
            }
            StreamModelType::Generic => {}
        }
    }

    if !options.slo.is_empty() {
        compute_goodput(&mut document, records, options, throughput);
    }

    Value::Object(document)
}

/// JSON mode label for a model type.
fn mode_name(model: StreamModelType) -> &'static str {
    match model {
        StreamModelType::Llm => "llm",
        StreamModelType::Tts => "tts",
        StreamModelType::Stt => "stt",
        StreamModelType::Generic => "generic",
    }
}

/// Mean and linear percentiles rounded to two decimals.
///
/// Shared with the bidi metrics so both session and stream documents round and
/// interpolate identically (numpy linear rule, two decimal places).
pub(crate) fn percentile_object(values: &[f64]) -> Value {
    if values.is_empty() {
        return json!({
            "mean": 0.0,
            "p50": 0.0,
            "p90": 0.0,
            "p95": 0.0,
            "p99": 0.0,
            "min": 0.0,
            "max": 0.0,
        });
    }
    let mean = values.iter().sum::<f64>() / values.len() as f64;
    let min = values.iter().copied().fold(f64::INFINITY, f64::min);
    let max = values.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    json!({
        "mean": round_to(mean, 2),
        "p50": round_to(percentile(values, 50.0), 2),
        "p90": round_to(percentile(values, 90.0), 2),
        "p95": round_to(percentile(values, 95.0), 2),
        "p99": round_to(percentile(values, 99.0), 2),
        "min": round_to(min, 2),
        "max": round_to(max, 2),
    })
}

/// LLM token, inter-token, and throughput metrics.
fn compute_llm(document: &mut Map<String, Value>, active: &[&StreamRecord], window_secs: f64) {
    let mut token_counts = Vec::with_capacity(active.len());
    let mut has_exact = false;
    let mut has_estimated = false;
    for record in active {
        match record.meta_totals.get("token_count") {
            Some(count) => {
                token_counts.push(*count);
                has_exact = true;
            }
            None => {
                // Chunk equals token when the model reports no count.
                token_counts.push(record.chunk_count as f64);
                has_estimated = true;
            }
        }
    }

    let basis = if has_exact && has_estimated {
        "mixed"
    } else if has_exact {
        "exact"
    } else {
        "estimated"
    };

    let mut pooled_inter = Vec::new();
    for record in active {
        pooled_inter.extend_from_slice(&record.inter_chunk_ms);
    }
    if !pooled_inter.is_empty() {
        document.insert(String::from("itl_ms"), percentile_object(&pooled_inter));
    }

    let mut tpot_values = Vec::with_capacity(active.len());
    for (record, tokens) in active.iter().zip(&token_counts) {
        if let (Some(total), Some(ttft)) = (record.total_ms, record.ttft_ms) {
            let tpot = if *tokens > 1.0 {
                (total - ttft) / (tokens - 1.0)
            } else {
                total - ttft
            };
            tpot_values.push(tpot);
        }
    }
    if !tpot_values.is_empty() {
        document.insert(String::from("tpot_ms"), percentile_object(&tpot_values));
    }

    document.insert(
        String::from("tokens_per_request"),
        percentile_object(&token_counts),
    );
    document.insert(String::from("token_count_basis"), json!(basis));

    let total_tokens: f64 = token_counts.iter().sum();

    let mut decode_ms = 0.0;
    for record in active {
        if let (Some(total), Some(ttft)) = (record.total_ms, record.ttft_ms) {
            decode_ms += total - ttft;
        }
    }
    if decode_ms > 0.0 {
        document.insert(
            String::from("tokens_per_sec"),
            json!(round_to(total_tokens / decode_ms * 1000.0, 2)),
        );
    }

    let e2e_ms: f64 = active.iter().filter_map(|record| record.total_ms).sum();
    if e2e_ms > 0.0 {
        document.insert(
            String::from("tokens_per_sec_e2e"),
            json!(round_to(total_tokens / e2e_ms * 1000.0, 2)),
        );
    }

    if window_secs > 0.0 && total_tokens > 0.0 {
        document.insert(
            String::from("tokens_per_sec_aggregate"),
            json!(round_to(total_tokens / window_secs, 2)),
        );
    }
}

/// TTS / STT real-time factor percentiles.
fn compute_rtf(
    document: &mut Map<String, Value>,
    active: &[&StreamRecord],
    model: StreamModelType,
) {
    let mut rtf_values = Vec::new();
    for record in active {
        let Some(total) = record.total_ms else {
            continue;
        };
        if total <= 0.0 {
            continue;
        }
        let audio_ms = match model {
            StreamModelType::Tts => record.meta_totals.get("audio_duration_ms").copied(),
            _ => record
                .request_meta
                .as_ref()
                .and_then(|meta| meta.get("audio_duration_ms").copied()),
        };
        let Some(audio_ms) = audio_ms else {
            continue;
        };
        if audio_ms <= 0.0 {
            continue;
        }
        rtf_values.push(total / audio_ms);
    }

    if !rtf_values.is_empty() {
        document.insert(String::from("rtf"), percentile_object(&rtf_values));
    }
}

/// Per-request SLO attainment and goodput.
fn compute_goodput(
    document: &mut Map<String, Value>,
    records: &[StreamRecord],
    options: &StreamOptions,
    throughput: f64,
) {
    let attained = records
        .iter()
        .filter(|record| record_attains(record, &options.slo))
        .count();
    let evaluated = records.len();
    let attainment = if evaluated == 0 {
        0.0
    } else {
        attained as f64 / evaluated as f64
    };

    let mut slo = Map::new();
    for key in ["ttft", "tpot", "e2el"] {
        if let Some(threshold) = options.slo.get(key) {
            slo.insert(String::from(key), json!(threshold));
        }
    }

    let mut goodput = Map::new();
    goodput.insert(String::from("slo"), Value::Object(slo));
    goodput.insert(String::from("attainment"), json!(round_to(attainment, 4)));
    goodput.insert(
        String::from("attainment_target"),
        json!(options.slo_attainment),
    );
    goodput.insert(
        String::from("goodput_req_per_sec"),
        json!(round_to(attainment * throughput, 2)),
    );
    goodput.insert(String::from("evaluated"), json!(evaluated));
    document.insert(String::from("goodput"), Value::Object(goodput));
}

/// Whether a record satisfies every configured SLO threshold.
fn record_attains(record: &StreamRecord, slo: &BTreeMap<String, f64>) -> bool {
    if let Some(limit) = slo.get("ttft") {
        if record.ttft_ms.is_none_or(|value| value > *limit) {
            return false;
        }
    }
    if let Some(limit) = slo.get("e2el") {
        if record.total_ms.is_none_or(|value| value > *limit) {
            return false;
        }
    }
    if let Some(limit) = slo.get("tpot") {
        if record_tpot(record).is_none_or(|value| value > *limit) {
            return false;
        }
    }
    true
}

/// Per-request TPOT, matching the LLM section's formula.
fn record_tpot(record: &StreamRecord) -> Option<f64> {
    let total = record.total_ms?;
    let ttft = record.ttft_ms?;
    let tokens = record
        .meta_totals
        .get("token_count")
        .copied()
        .unwrap_or(record.chunk_count as f64);
    Some(if tokens > 1.0 {
        (total - ttft) / (tokens - 1.0)
    } else {
        total - ttft
    })
}

pub(crate) fn round_to(value: f64, places: i32) -> f64 {
    let factor = 10_f64.powi(places);
    (value * factor).round() / factor
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(
        chunk_count: u64,
        ttft_ms: Option<f64>,
        total_ms: Option<f64>,
        inter_chunk_ms: &[f64],
    ) -> StreamRecord {
        StreamRecord {
            chunk_count,
            total_bytes: chunk_count,
            ttft_ms,
            total_ms,
            inter_chunk_ms: inter_chunk_ms.to_vec(),
            ..StreamRecord::default()
        }
    }

    fn llm_options() -> StreamOptions {
        StreamOptions {
            model_type: StreamModelType::Llm,
            ..StreamOptions::default()
        }
    }

    #[test]
    fn llm_metrics_match_python_semantics() {
        let mut first = record(3, Some(10.0), Some(40.0), &[15.0, 15.0]);
        first.meta_totals.insert(String::from("token_count"), 3.0);
        let second = record(2, Some(20.0), Some(30.0), &[10.0]);
        let records = vec![first, second];

        let value = compute(&records, &llm_options(), 1.0, 2.0);
        let stream = value.as_object().unwrap();

        assert_eq!(stream["mode"], json!("llm"));
        assert_eq!(stream["requests"], json!(2));
        assert_eq!(stream["total_chunks"], json!(5));
        assert_eq!(stream["token_count_basis"], json!("mixed"));
        assert_eq!(stream["tokens_per_request"]["mean"], json!(2.5));
        assert_eq!(stream["tokens_per_request"]["max"], json!(3.0));
        assert_eq!(stream["itl_ms"]["mean"], json!(13.33));
        assert_eq!(stream["itl_ms"]["min"], json!(10.0));
        assert_eq!(stream["tpot_ms"]["mean"], json!(12.5));
        assert_eq!(stream["tpot_ms"]["max"], json!(15.0));
        assert_eq!(stream["tokens_per_sec"], json!(125.0));
        assert_eq!(stream["tokens_per_sec_e2e"], json!(71.43));
        assert_eq!(stream["tokens_per_sec_aggregate"], json!(5.0));

        assert_eq!(stream["chunks_per_request"]["mean"], json!(2.5));
        assert_eq!(stream["ttft_ms"]["mean"], json!(15.0));
        assert_eq!(stream["total_ms"]["mean"], json!(35.0));
    }

    #[test]
    fn tts_rtf_uses_reported_audio_duration() {
        let mut record = record(2, Some(5.0), Some(100.0), &[10.0]);
        record
            .meta_totals
            .insert(String::from("audio_duration_ms"), 200.0);
        let options = StreamOptions {
            model_type: StreamModelType::Tts,
            ..StreamOptions::default()
        };

        let value = compute(&[record], &options, 1.0, 1.0);
        assert_eq!(value["mode"], json!("tts"));
        assert_eq!(value["rtf"]["mean"], json!(0.5));
        assert_eq!(value["rtf"]["p99"], json!(0.5));
        assert!(value.get("itl_ms").is_none());
    }

    #[test]
    fn stt_rtf_uses_request_meta() {
        let mut record = record(3, Some(5.0), Some(100.0), &[]);
        record.request_meta = Some(BTreeMap::from([(String::from("audio_duration_ms"), 50.0)]));
        let options = StreamOptions {
            model_type: StreamModelType::Stt,
            ..StreamOptions::default()
        };

        let value = compute(&[record], &options, 1.0, 1.0);
        assert_eq!(value["rtf"]["mean"], json!(2.0));
    }

    #[test]
    fn rtf_is_omitted_without_audio_metadata() {
        let record = record(3, Some(5.0), Some(100.0), &[]);
        let options = StreamOptions {
            model_type: StreamModelType::Tts,
            ..StreamOptions::default()
        };

        let value = compute(&[record], &options, 1.0, 1.0);
        assert!(value.get("rtf").is_none());
    }

    #[test]
    fn goodput_counts_attainment_and_throughput() {
        let mut attaining = record(11, Some(10.0), Some(100.0), &[]);
        attaining
            .meta_totals
            .insert(String::from("token_count"), 11.0);
        let slow_ttft = record(5, Some(30.0), Some(100.0), &[]);
        let slow_total = record(5, Some(10.0), Some(200.0), &[]);
        let mut slow_tpot = record(1, Some(10.0), Some(100.0), &[]);
        slow_tpot
            .meta_totals
            .insert(String::from("token_count"), 1.0);
        let records = vec![attaining, slow_ttft, slow_total, slow_tpot];

        let options = StreamOptions {
            model_type: StreamModelType::Llm,
            slo: BTreeMap::from([
                (String::from("ttft"), 20.0),
                (String::from("e2el"), 150.0),
                (String::from("tpot"), 20.0),
            ]),
            slo_attainment: 0.95,
            ..StreamOptions::default()
        };

        let value = compute(&records, &options, 1.0, 10.0);
        let goodput = &value["goodput"];

        assert_eq!(goodput["evaluated"], json!(4));
        assert_eq!(goodput["attainment"], json!(0.25));
        assert_eq!(goodput["attainment_target"], json!(0.95));
        assert_eq!(goodput["goodput_req_per_sec"], json!(2.5));
        assert_eq!(goodput["slo"]["ttft"], json!(20.0));
        assert_eq!(goodput["slo"]["e2el"], json!(150.0));
        assert_eq!(goodput["slo"]["tpot"], json!(20.0));
    }

    #[test]
    fn missing_metrics_violate_an_slo() {
        let record = record(1, None, Some(10.0), &[]);
        let options = StreamOptions {
            model_type: StreamModelType::Llm,
            slo: BTreeMap::from([(String::from("ttft"), 20.0)]),
            ..StreamOptions::default()
        };

        let value = compute(&[record], &options, 1.0, 1.0);
        assert_eq!(value["goodput"]["attainment"], json!(0.0));
        assert_eq!(value["goodput"]["evaluated"], json!(1));
    }

    #[test]
    fn empty_records_emit_common_section_only() {
        let value = compute(&[], &llm_options(), 0.0, 0.0);

        assert_eq!(value["mode"], json!("llm"));
        assert_eq!(value["requests"], json!(0));
        assert_eq!(value["zero_chunk_requests"], json!(0));
        assert_eq!(value["total_chunks"], json!(0));
        assert_eq!(value["total_bytes"], json!(0));
        assert_eq!(value["ttft_ms"]["mean"], json!(0.0));
        assert_eq!(value["total_ms"]["p99"], json!(0.0));

        for omitted in [
            "itl_ms",
            "tpot_ms",
            "tokens_per_sec",
            "tokens_per_sec_e2e",
            "tokens_per_sec_aggregate",
            "tokens_per_request",
            "token_count_basis",
            "goodput",
        ] {
            assert!(value.get(omitted).is_none(), "{omitted} should be omitted");
        }
    }
}
