//! Prometheus text-exposition parsing for loopback metric scrapes.
//!
//! The core exposes `/metrics` in the Prometheus text format; the Python
//! worker's `MetricsProxy` scrapes it over the loopback base and matches
//! samples by name and labels. This module is the Rust parser half of that
//! contract: it turns the exposition into typed [`MetricSample`]s, skipping
//! comments, blank lines, and malformed samples, and unescaping label values
//! per the exposition spec (`\\`, `\"`, `\n`).

use std::collections::BTreeMap;

/// One sample from a Prometheus text exposition.
#[derive(Clone, Debug, PartialEq)]
pub struct MetricSample {
    pub name: String,
    pub labels: BTreeMap<String, String>,
    pub value: f64,
}

/// Parse a Prometheus text exposition into samples, in input order.
///
/// Comment (`#`) and blank lines are skipped; malformed sample lines are
/// ignored rather than failing the scrape (Python parity: a partially
/// broken exposition still answers queries for its well-formed metrics).
/// Anything after the value token (an optional timestamp, an exemplar) is
/// ignored.
#[must_use]
pub fn parse_prometheus_text(text: &str) -> Vec<MetricSample> {
    text.lines().filter_map(parse_line).collect()
}

fn parse_line(line: &str) -> Option<MetricSample> {
    let line = line.trim_end_matches('\r');
    if line.is_empty() || line.starts_with('#') {
        return None;
    }
    let name_end = line
        .find(|c: char| c == '{' || c.is_whitespace())
        .unwrap_or(line.len());
    let name = &line[..name_end];
    if name.is_empty() {
        return None;
    }
    let mut rest = &line[name_end..];
    let mut labels = BTreeMap::new();
    if let Some(after_brace) = rest.strip_prefix('{') {
        let (parsed, tail) = parse_labels(after_brace)?;
        labels = parsed;
        rest = tail;
    }
    // The value is the first token after the head; a timestamp or exemplar
    // suffix never participates in the query result.
    let value = rest.split_whitespace().next()?.parse::<f64>().ok()?;
    Some(MetricSample {
        name: name.to_string(),
        labels,
        value,
    })
}

/// Parse `k="v",k2="v2"}` starting after the opening brace; returns the
/// labels and the input following the closing brace.
fn parse_labels(mut rest: &str) -> Option<(BTreeMap<String, String>, &str)> {
    let mut labels = BTreeMap::new();
    loop {
        rest = rest.trim_start();
        if let Some(tail) = rest.strip_prefix('}') {
            return Some((labels, tail));
        }
        let eq = rest.find('=')?;
        let key = &rest[..eq];
        if key.is_empty()
            || key
                .chars()
                .any(|c| c.is_whitespace() || c == ',' || c == '{')
        {
            return None;
        }
        let quoted = rest[eq + 1..].trim_start().strip_prefix('"')?;
        let (value, tail) = parse_quoted(quoted)?;
        labels.insert(key.to_string(), value);
        rest = tail.trim_start();
        if let Some(after_comma) = rest.strip_prefix(',') {
            rest = after_comma;
        } else {
            let after_brace = rest.strip_prefix('}')?;
            return Some((labels, after_brace));
        }
    }
}

/// Read a quoted label value with Prometheus escapes (`\\`, `\"`, `\n`).
fn parse_quoted(rest: &str) -> Option<(String, &str)> {
    let mut value = String::new();
    let mut chars = rest.char_indices();
    while let Some((index, ch)) = chars.next() {
        match ch {
            '"' => return Some((value, &rest[index + 1..])),
            '\\' => {
                let (_, escaped) = chars.next()?;
                match escaped {
                    'n' => value.push('\n'),
                    '\\' => value.push('\\'),
                    '"' => value.push('"'),
                    // Unknown escapes stay literal so a non-conforming
                    // exporter cannot turn a query into a parse failure.
                    other => {
                        value.push('\\');
                        value.push(other);
                    }
                }
            }
            other => value.push(other),
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_plain_and_labeled_samples_in_order() {
        let text = "\
# HELP lite_requests_total Requests served.
# TYPE lite_requests_total counter
lite_requests_total{model=\"echo\",version=\"1\"} 12
lite_requests_total{model=\"other\",version=\"2\"} 3
lite_queue_depth 4.5
";
        let samples = parse_prometheus_text(text);
        assert_eq!(samples.len(), 3);

        assert_eq!(samples[0].name, "lite_requests_total");
        assert_eq!(
            samples[0].labels.get("model").map(String::as_str),
            Some("echo")
        );
        assert_eq!(
            samples[0].labels.get("version").map(String::as_str),
            Some("1")
        );
        assert_eq!(samples[0].value, 12.0);

        assert_eq!(
            samples[1].labels.get("model").map(String::as_str),
            Some("other")
        );
        assert_eq!(samples[1].value, 3.0);

        assert_eq!(samples[2].name, "lite_queue_depth");
        assert!(samples[2].labels.is_empty());
        assert_eq!(samples[2].value, 4.5);
    }

    #[test]
    fn skips_comments_blank_and_malformed_lines() {
        let text = "\
# HELP doc comment
# TYPE doc counter

no_value_here
bad_value abc
{orphan=\"labels\"} 1
 leadingspace 2
good 7
";
        let samples = parse_prometheus_text(text);
        assert_eq!(samples.len(), 1, "{samples:?}");
        assert_eq!(samples[0].name, "good");
        assert_eq!(samples[0].value, 7.0);
    }

    #[test]
    fn label_values_unescape_and_keep_separators() {
        let text = r#"m{a="x\"y",b="p\\q",c="comma,brace}",d="sp ace",e="nl\nend"} 7"#;
        let samples = parse_prometheus_text(text);
        assert_eq!(samples.len(), 1, "{samples:?}");
        let sample = &samples[0];
        assert_eq!(sample.name, "m");
        assert_eq!(sample.labels.get("a").map(String::as_str), Some("x\"y"));
        assert_eq!(sample.labels.get("b").map(String::as_str), Some("p\\q"));
        assert_eq!(
            sample.labels.get("c").map(String::as_str),
            Some("comma,brace}")
        );
        assert_eq!(sample.labels.get("d").map(String::as_str), Some("sp ace"));
        assert_eq!(sample.labels.get("e").map(String::as_str), Some("nl\nend"));
        assert_eq!(sample.value, 7.0);
    }

    #[test]
    fn value_suffixes_like_timestamps_and_exemplars_are_ignored() {
        let text = "\
hist_sum 42.5 1700000000000
requests 9 # {trace_id=\"abc\"} 1.0
";
        let samples = parse_prometheus_text(text);
        assert_eq!(samples.len(), 2, "{samples:?}");
        assert_eq!(samples[0].value, 42.5);
        assert_eq!(samples[1].value, 9.0);
    }

    #[test]
    fn special_values_and_recording_rule_names_parse() {
        let text = "\
job:rate5m 1.5e3
gauge_inf +Inf
gauge_nan NaN
";
        let samples = parse_prometheus_text(text);
        assert_eq!(samples.len(), 3, "{samples:?}");
        assert_eq!(samples[0].name, "job:rate5m");
        assert_eq!(samples[0].value, 1500.0);
        assert_eq!(samples[1].value, f64::INFINITY);
        assert!(samples[2].value.is_nan());
    }

    #[test]
    fn crlf_lines_and_trailing_whitespace_parse() {
        let text = "a 1\r\nb{x=\"y\"} 2\r\n";
        let samples = parse_prometheus_text(text);
        assert_eq!(samples.len(), 2, "{samples:?}");
        assert_eq!(samples[1].labels.get("x").map(String::as_str), Some("y"));
    }
}
