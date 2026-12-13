//! Bounded, read-only worker log view.
//!
//! Both Python and Rust-native workers write diagnostics to stderr; the engine
//! captures that stream in `worker::process` and re-emits every line through
//! [`super::process`]. This module keeps a small in-memory tail of those lines
//! so an operator can read recent worker output without shell access to the
//! host.
//!
//! Memory is bounded twice over: each `(model, version, worker_id)` keeps at
//! most [`RING_CAPACITY`] lines, and the process keeps at most [`MAX_KEYS`]
//! distinct rings. Once the key cap is reached new workers are ignored (with a
//! single warning) rather than growing memory without limit.

use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, MutexGuard, OnceLock};

/// Lines retained per worker before the oldest is dropped.
const RING_CAPACITY: usize = 500;

/// Distinct `(model, version, worker_id)` rings retained process-wide.
const MAX_KEYS: usize = 256;

/// Maximum stored size of one line, in bytes.
const MAX_LINE_BYTES: usize = 4096;

/// Upper bound on a single [`recent`] request (also used by the HTTP handler).
pub const MAX_LIMIT: usize = 1000;

/// One captured worker log line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogRecord {
    /// Monotonic arrival sequence across all workers, used to merge rings.
    pub seq: u64,
    /// `ERROR`, `WARN`, `INFO`, or `DEBUG`.
    pub level: &'static str,
    /// Line content with the level prefix already stripped.
    pub text: String,
}

type Key = (String, String, u32);

#[derive(Default)]
struct LogStore {
    rings: HashMap<Key, VecDeque<LogRecord>>,
    next_seq: u64,
    warned_full: bool,
}

impl LogStore {
    /// Append one line, dropping the oldest when the ring is full.
    ///
    /// A new key is ignored once [`MAX_KEYS`] distinct rings exist. The
    /// warning is emitted once per process; a model that keeps spawning new
    /// worker ids must not be able to flood the log with its own warning.
    fn push(
        &mut self,
        model: &str,
        version: &str,
        worker_id: u32,
        level: &'static str,
        text: &str,
    ) {
        let key = (model.to_string(), version.to_string(), worker_id);
        if !self.rings.contains_key(&key) && self.rings.len() >= MAX_KEYS {
            if !self.warned_full {
                self.warned_full = true;
                tracing::warn!(
                    max_keys = MAX_KEYS,
                    "worker log buffer is full; further worker log keys are ignored"
                );
            }
            return;
        }

        self.next_seq += 1;
        let record = LogRecord {
            seq: self.next_seq,
            level,
            text: truncate(text),
        };
        let ring = self.rings.entry(key).or_default();
        if ring.len() == RING_CAPACITY {
            ring.pop_front();
        }
        ring.push_back(record);
    }

    /// Latest `limit` records for one worker, oldest first.
    fn ring_tail(&self, key: &Key, limit: usize) -> Vec<LogRecord> {
        let Some(ring) = self.rings.get(key) else {
            return Vec::new();
        };
        let start = ring.len().saturating_sub(limit);
        ring.iter().skip(start).cloned().collect()
    }

    /// Latest `limit` records across every worker of a version, oldest first.
    fn version_tail(&self, model: &str, version: &str, limit: usize) -> Vec<(u32, LogRecord)> {
        let mut merged: Vec<(u32, LogRecord)> = self
            .rings
            .iter()
            .filter(|((m, v, _), _)| m == model && v == version)
            .flat_map(|((_, _, worker_id), ring)| {
                ring.iter().map(move |record| (*worker_id, record.clone()))
            })
            .collect();
        merged.sort_by_key(|(_, record)| record.seq);
        let start = merged.len().saturating_sub(limit);
        merged.split_off(start)
    }

    fn clear(&mut self, model: &str, version: &str) {
        self.rings
            .retain(|(m, v, _), _| !(m == model && v == version));
    }
}

fn truncate(text: &str) -> String {
    if text.len() <= MAX_LINE_BYTES {
        return text.to_string();
    }
    let mut end = MAX_LINE_BYTES;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_string()
}

fn store() -> &'static Mutex<LogStore> {
    static STORE: OnceLock<Mutex<LogStore>> = OnceLock::new();
    STORE.get_or_init(|| Mutex::new(LogStore::default()))
}

fn lock() -> MutexGuard<'static, LogStore> {
    store()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Map a tracing level to the stored label.
pub fn level_label(level: tracing::Level) -> &'static str {
    match level {
        tracing::Level::ERROR => "ERROR",
        tracing::Level::WARN => "WARN",
        tracing::Level::INFO => "INFO",
        _ => "DEBUG",
    }
}

/// Append one stderr line to the worker's ring.
pub fn push(model: &str, version: &str, worker_id: u32, level: &'static str, text: &str) {
    lock().push(model, version, worker_id, level, text);
}

/// Latest records for a worker, or for every worker of the version when
/// `worker_id` is `None`. `limit` is clamped to [`MAX_LIMIT`].
pub fn recent(
    model: &str,
    version: &str,
    worker_id: Option<usize>,
    limit: usize,
) -> Vec<LogRecord> {
    let limit = limit.min(MAX_LIMIT);
    let state = lock();
    match worker_id {
        Some(worker_id) => state.ring_tail(
            &(model.to_string(), version.to_string(), worker_id as u32),
            limit,
        ),
        None => state
            .version_tail(model, version, limit)
            .into_iter()
            .map(|(_, record)| record)
            .collect(),
    }
}

/// Latest records across every worker of a version, each tagged with the
/// worker id that produced it. `limit` is clamped to [`MAX_LIMIT`].
pub fn recent_tagged(model: &str, version: &str, limit: usize) -> Vec<(u32, LogRecord)> {
    lock().version_tail(model, version, limit.min(MAX_LIMIT))
}

/// Drop every ring belonging to one model version (called on unload).
pub fn clear(model: &str, version: &str) {
    lock().clear(model, version);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ring_keeps_the_latest_lines_in_order() {
        let mut store = LogStore::default();
        for i in 0..RING_CAPACITY {
            store.push("m", "1", 0, "INFO", &format!("line-{i}"));
        }
        let records = store.ring_tail(&("m".into(), "1".into(), 0), RING_CAPACITY);
        assert_eq!(records.len(), RING_CAPACITY);
        assert_eq!(records[0].text, "line-0");
        assert_eq!(records[RING_CAPACITY - 1].text, "line-499");

        // The next line evicts the oldest and the sequence keeps increasing.
        store.push("m", "1", 0, "WARN", "line-new");
        let records = store.ring_tail(&("m".into(), "1".into(), 0), RING_CAPACITY);
        assert_eq!(records.len(), RING_CAPACITY);
        assert_eq!(records[0].text, "line-1");
        assert_eq!(records[RING_CAPACITY - 1].text, "line-new");
        assert_eq!(records[RING_CAPACITY - 1].level, "WARN");
        assert!(records.windows(2).all(|pair| pair[0].seq < pair[1].seq));
    }

    #[test]
    fn distinct_key_cap_drops_new_workers() {
        let mut store = LogStore::default();
        for i in 0..MAX_KEYS {
            store.push("m", "1", i as u32, "INFO", "hello");
        }
        assert_eq!(store.rings.len(), MAX_KEYS);

        store.push("m", "1", MAX_KEYS as u32, "ERROR", "ignored");
        assert_eq!(store.rings.len(), MAX_KEYS);
        assert!(!store
            .rings
            .contains_key(&("m".into(), "1".into(), MAX_KEYS as u32)));
        assert!(store.warned_full);

        // Existing rings still accept lines after the cap is hit.
        store.push("m", "1", 0, "INFO", "still accepted");
        assert_eq!(store.ring_tail(&("m".into(), "1".into(), 0), 10).len(), 2);
    }

    #[test]
    fn lines_are_truncated_to_the_byte_cap() {
        let mut store = LogStore::default();
        let long = "a".repeat(MAX_LINE_BYTES + 500);
        store.push("m", "1", 0, "INFO", &long);
        let records = store.ring_tail(&("m".into(), "1".into(), 0), 1);
        assert_eq!(records[0].text.len(), MAX_LINE_BYTES);
    }

    #[test]
    fn truncation_respects_utf8_boundaries() {
        let mut store = LogStore::default();
        let text = format!("{}é", "a".repeat(MAX_LINE_BYTES - 1));
        store.push("m", "1", 0, "INFO", &text);
        let records = store.ring_tail(&("m".into(), "1".into(), 0), 1);
        // The two-byte character would cross the cap, so it is dropped whole.
        assert_eq!(records[0].text.len(), MAX_LINE_BYTES - 1);
        assert!(records[0].text.is_char_boundary(records[0].text.len()));
    }

    #[test]
    fn version_tail_merges_workers_by_arrival_sequence() {
        let mut store = LogStore::default();
        store.push("m", "1", 1, "INFO", "first");
        store.push("m", "1", 0, "INFO", "second");
        store.push("m", "2", 0, "INFO", "other version");

        let records = store.version_tail("m", "1", 10);
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].0, 1);
        assert_eq!(records[0].1.text, "first");
        assert_eq!(records[1].1.text, "second");
    }

    #[test]
    fn clear_only_removes_the_named_version() {
        let mut store = LogStore::default();
        store.push("m", "1", 0, "INFO", "keep-1");
        store.push("m", "1", 1, "INFO", "drop");
        store.push("m", "2", 0, "INFO", "keep-2");
        store.push("other", "1", 0, "INFO", "keep-3");

        store.clear("m", "1");

        assert!(store.ring_tail(&("m".into(), "1".into(), 0), 10).is_empty());
        assert!(store.ring_tail(&("m".into(), "1".into(), 1), 10).is_empty());
        assert_eq!(store.ring_tail(&("m".into(), "2".into(), 0), 10).len(), 1);
        assert_eq!(
            store.ring_tail(&("other".into(), "1".into(), 0), 10).len(),
            1
        );
    }

    #[test]
    fn recent_clamps_oversized_limit_requests() {
        static NEXT_ID: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let model = format!(
            "clamp-{}-{}",
            std::process::id(),
            NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        for i in 0..RING_CAPACITY {
            push(&model, "1", 0, "INFO", &i.to_string());
        }
        // The ring is smaller than the clamp; asking for usize::MAX must not
        // overflow or panic and still returns the retained tail.
        let records = recent(&model, "1", Some(0), usize::MAX);
        assert_eq!(records.len(), RING_CAPACITY);
        clear(&model, "1");
    }

    #[test]
    fn recent_tagged_returns_worker_ids_and_honours_the_limit() {
        static NEXT_ID: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let model = format!(
            "tagged-{}-{}",
            std::process::id(),
            NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        push(&model, "1", 3, "INFO", "from-3");
        push(&model, "1", 7, "ERROR", "from-7");

        let records = recent_tagged(&model, "1", 1);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].0, 7);
        assert_eq!(records[0].1.level, "ERROR");
        clear(&model, "1");
    }

    #[test]
    fn level_labels_match_the_wire_names() {
        assert_eq!(level_label(tracing::Level::ERROR), "ERROR");
        assert_eq!(level_label(tracing::Level::WARN), "WARN");
        assert_eq!(level_label(tracing::Level::INFO), "INFO");
        assert_eq!(level_label(tracing::Level::DEBUG), "DEBUG");
    }
}
