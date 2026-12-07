//! Session-oriented bidi benchmarking.
//!
//! A bidi session is the benchmark unit: open → chunks → close. The
//! orchestrator drives one producer and one consumer over a transport's split
//! IO, exactly like Python's `bidi_session.run_bidi_session`. Transports only
//! map their frame protocol onto the [`BidiFrame`] tri-state; pacing, timing,
//! and session accounting stay here.
//!
//! Lock-step waits for a response per chunk and for an `on_open` ready frame;
//! paced modes send on a fixed schedule and let the consumer drain responses
//! independently. Sparse-response models must use a paced mode.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use serde_json::Value;
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

use crate::bidi_metrics;
use crate::result::BenchResult;
use crate::runner::{self, now_ns, RequestError, RunnerError, UnaryTarget};
use crate::spec::{BenchSpec, PacingMode, TargetKind};

/// One server-to-client frame.
///
/// The three variants mirror Python's `Data` / `Done` / `Error` union. A
/// transport ends its session on `Done` or `Error`; the orchestrator turns an
/// `Error` payload into a classified stream failure.
#[derive(Debug, Clone)]
pub enum BidiFrame {
    /// A data payload delivered to the consumer.
    Data(Bytes),
    /// The server finished the session cleanly.
    Done,
    /// The server reported a protocol-level error.
    Error(String),
}

/// Raw measurements for one completed bidi session.
///
/// Only successful sessions produce records; failed sessions raise through
/// the unary adapter and are counted by the runner's error buckets.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct BidiRecord {
    /// Open sent → first server-to-client frame, in milliseconds.
    pub open_latency_ms: Option<f64>,
    /// Send → response roundtrips for lock-step chunks, in milliseconds.
    pub chunk_roundtrips_ms: Vec<f64>,
    /// Data frames received by the consumer.
    pub consumer_chunks: u64,
    /// Data chunks sent by the producer (open frame excluded).
    pub producer_chunks: u64,
    /// Close sent → done frame received, in milliseconds.
    pub close_to_final_ms: Option<f64>,
    /// Open sent → done frame received, in milliseconds.
    pub session_duration_ms: Option<f64>,
    /// Bytes sent, including the serialized open payload.
    pub total_bytes_sent: u64,
    /// Bytes received across consumer data frames.
    pub total_bytes_recv: u64,
}

/// Producer half of a bidi session.
///
/// Transports implement this over their wire framing; each method maps one
/// logical producer step onto one or more transport frames.
#[async_trait]
pub trait BidiWriter: Send {
    /// Send the serialized open payload (`script[0]`).
    async fn send_open(&mut self, payload: &[u8]) -> Result<(), RequestError>;
    /// Send one serialized data chunk.
    async fn send_chunk(&mut self, payload: &[u8]) -> Result<(), RequestError>;
    /// Signal graceful producer close and end the request stream.
    async fn send_close(&mut self) -> Result<(), RequestError>;
}

/// Consumer half of a bidi session.
#[async_trait]
pub trait BidiReader: Send {
    /// Receive the next frame, or a classified transport failure.
    async fn recv(&mut self) -> Result<BidiFrame, RequestError>;
}

/// Factory for one bidi session's split IO.
///
/// Every `open` call creates a fresh session (one connection or RPC). The
/// transport is shared across concurrent sessions, so `open` must be safe to
/// call from multiple in-flight futures at once.
#[async_trait]
pub trait BidiTransport: Send + Sync {
    /// Open one session, returning independent producer and consumer halves.
    async fn open(&self) -> Result<(Box<dyn BidiWriter>, Box<dyn BidiReader>), RequestError>;
}

const LOCK_STEP_OPEN_MSG: &str = "lock-step requires an on_open ready response (on_open \
                                   must not return None); use --pace for models without one";
const LOCK_STEP_CHUNK_MSG: &str = "lock-step requires a response per chunk (on_chunk must \
                                   not return None); use --pace for sparse-response models";

/// Run one bidi session and return its measurements.
///
/// `script[0]` is the open payload (JSON-serialized and sent through
/// [`BidiWriter::send_open`]); `script[1..]` are data chunks. The effective
/// producer pace is derived from `pacing`: lock-step waits for responses,
/// real-time sleeps `pace_ms` between sends, and speedup sleeps
/// `pace_ms / speedup`.
///
/// # Errors
///
/// Returns [`RequestError::Unknown`] for an empty script,
/// [`RequestError::Timeout`] when a paced-mode frame wait expires, and
/// [`RequestError::Stream`] for protocol errors, lock-step timeouts, and
/// server-reported error frames. Transport failures keep their classified
/// bucket.
pub async fn run_bidi_session(
    transport: &dyn BidiTransport,
    script: &[Value],
    pacing: PacingMode,
    pace_ms: Option<u64>,
    speedup: Option<f64>,
    idle_timeout_ms: u64,
) -> Result<BidiRecord, RequestError> {
    let Some(open_payload) = script.first() else {
        return Err(RequestError::Unknown(String::from(
            "bidi script must contain at least the open payload",
        )));
    };

    let (writer, reader) = transport.open().await?;
    let (tx, frames) = mpsc::unbounded_channel();
    let terminal = Arc::new(AtomicBool::new(false));
    let consumer_chunks = Arc::new(AtomicU64::new(0));
    let total_bytes_recv = Arc::new(AtomicU64::new(0));

    let consumer = tokio::spawn(consume(
        reader,
        tx,
        Arc::clone(&terminal),
        Arc::clone(&consumer_chunks),
        Arc::clone(&total_bytes_recv),
    ));

    let outcome = produce(
        writer,
        frames,
        open_payload,
        &script[1..],
        pacing,
        pace_ms,
        speedup,
        idle_timeout_ms,
        &terminal,
    )
    .await;

    consumer.abort();
    let _ = consumer.await;

    let mut record = outcome?;
    record.consumer_chunks = consumer_chunks.load(Ordering::Relaxed);
    record.total_bytes_recv = total_bytes_recv.load(Ordering::Relaxed);
    Ok(record)
}

/// Run every load profile in `spec` against a bidi `transport`.
///
/// Each run wraps [`run_bidi_session`] as a unary request so the shared runner
/// supplies closed/open loop scheduling, grace handling, and error buckets.
/// The run's completed-session records feed [`bidi_metrics::compute`], whose
/// document is attached as [`BenchResult::bidi`]. The sample-size warning
/// threshold is the run's `min_sessions` (default 30), matching Python's
/// `run_bidi`.
///
/// Payloads must be JSON arrays: `[open_payload, chunk1, chunk2, ...]`.
///
/// # Errors
///
/// Returns [`RunnerError::Spec`] when `spec` is internally inconsistent.
pub async fn run_spec_bidi(
    spec: &BenchSpec,
    transport: &dyn BidiTransport,
) -> Result<Vec<BenchResult>, RunnerError> {
    spec.validate()?;
    let options = &spec.target.bidi;
    let pacing = options.pacing;
    let min_sessions = options.min_sessions.unwrap_or(30);
    let transport_label = transport_label(spec.target.kind);
    let pacing_label = pacing_label(pacing);

    let mut results = Vec::with_capacity(spec.runs.len());
    for run in &spec.runs {
        let records = Mutex::new(Vec::new());
        let warmup_left = AtomicU64::new(run.warmup);
        let wrapper = BidiUnary {
            transport,
            records: &records,
            warmup_left: &warmup_left,
            pacing,
            pace_ms: options.pace_ms,
            speedup: options.speedup,
            idle_timeout_ms: spec.target.read_timeout_ms,
        };
        let mut result = runner::run_one(spec, run, &wrapper, Some(min_sessions)).await;
        let collected = {
            let mut guard = records.lock().unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *guard)
        };
        result.bidi = Some(bidi_metrics::compute(
            &collected,
            transport_label,
            pacing_label,
            result.failed,
            result.window,
        ));
        results.push(result);
    }
    Ok(results)
}

/// Item forwarded from the consumer task to the producer.
enum Inbox {
    /// A frame with its receive timestamp.
    Frame(BidiFrame, u64),
    /// A classified read failure, re-raised by the producer.
    Failure(RequestError),
}

/// Own the reader and forward every timestamped frame to the producer.
async fn consume(
    mut reader: Box<dyn BidiReader>,
    tx: UnboundedSender<Inbox>,
    terminal: Arc<AtomicBool>,
    consumer_chunks: Arc<AtomicU64>,
    total_bytes_recv: Arc<AtomicU64>,
) {
    loop {
        let item = match reader.recv().await {
            Ok(BidiFrame::Data(bytes)) => {
                let ts = now_ns();
                consumer_chunks.fetch_add(1, Ordering::Relaxed);
                total_bytes_recv.fetch_add(bytes.len() as u64, Ordering::Relaxed);
                Inbox::Frame(BidiFrame::Data(bytes), ts)
            }
            Ok(BidiFrame::Done) => Inbox::Frame(BidiFrame::Done, now_ns()),
            Ok(BidiFrame::Error(message)) => Inbox::Frame(BidiFrame::Error(message), now_ns()),
            Err(error) => Inbox::Failure(error),
        };
        let is_terminal = !matches!(item, Inbox::Frame(BidiFrame::Data(_), _));
        if tx.send(item).is_err() {
            return;
        }
        if is_terminal {
            terminal.store(true, Ordering::Release);
            return;
        }
    }
}

/// Drive the producer through open, numbered chunks, and close.
#[allow(clippy::too_many_arguments)]
async fn produce(
    mut writer: Box<dyn BidiWriter>,
    mut frames: UnboundedReceiver<Inbox>,
    open_payload: &Value,
    chunks: &[Value],
    pacing: PacingMode,
    pace_ms: Option<u64>,
    speedup: Option<f64>,
    idle_timeout_ms: u64,
    terminal: &AtomicBool,
) -> Result<BidiRecord, RequestError> {
    let mut record = BidiRecord::default();
    let lock_step = matches!(pacing, PacingMode::LockStep);

    let t_open = now_ns();
    let open_bytes = serde_json::to_vec(open_payload).map_err(|error| {
        RequestError::Unknown(format!("failed to serialize bidi open payload: {error}"))
    })?;
    writer.send_open(&open_bytes).await?;
    record.total_bytes_sent += open_bytes.len() as u64;

    let lock_step_msg = lock_step.then_some(LOCK_STEP_OPEN_MSG);
    let (frame, ts) = next_frame(&mut frames, idle_timeout_ms, lock_step_msg).await?;
    record.open_latency_ms = Some(millis(ts.saturating_sub(t_open)));
    let mut done_ts = match frame {
        BidiFrame::Error(message) => return Err(RequestError::Stream(message)),
        BidiFrame::Done => Some(ts),
        BidiFrame::Data(_) => None,
    };

    if done_ts.is_none() {
        done_ts = if lock_step {
            produce_lock_step(
                &mut writer,
                chunks,
                &mut record,
                &mut frames,
                idle_timeout_ms,
            )
            .await?
        } else {
            let pace = effective_pace(pacing, pace_ms, speedup);
            produce_paced(
                &mut writer,
                chunks,
                &mut record,
                pace,
                &mut frames,
                terminal,
            )
            .await?
        };
    }

    if done_ts.is_none() {
        writer.send_close().await?;
        let t_close = now_ns();
        loop {
            let (frame, ts) = next_frame(&mut frames, idle_timeout_ms, None).await?;
            match frame {
                BidiFrame::Error(message) => return Err(RequestError::Stream(message)),
                BidiFrame::Done => {
                    done_ts = Some(ts);
                    record.close_to_final_ms = Some(millis(ts.saturating_sub(t_close)));
                    break;
                }
                // Late data frames were already counted by the consumer.
                BidiFrame::Data(_) => {}
            }
        }
    }

    let done_ts = done_ts.ok_or_else(|| {
        RequestError::Unknown(String::from("bidi session ended without a done frame"))
    })?;
    record.session_duration_ms = Some(millis(done_ts.saturating_sub(t_open)));
    Ok(record)
}

/// Send one chunk, wait for its response, and record the roundtrip.
async fn produce_lock_step(
    writer: &mut Box<dyn BidiWriter>,
    chunks: &[Value],
    record: &mut BidiRecord,
    frames: &mut UnboundedReceiver<Inbox>,
    idle_timeout_ms: u64,
) -> Result<Option<u64>, RequestError> {
    for chunk in chunks {
        let data = serialize_chunk(chunk)?;
        let t_send = now_ns();
        writer.send_chunk(&data).await?;
        record.producer_chunks += 1;
        record.total_bytes_sent += data.len() as u64;

        let (frame, ts) = next_frame(frames, idle_timeout_ms, Some(LOCK_STEP_CHUNK_MSG)).await?;
        match frame {
            BidiFrame::Error(message) => return Err(RequestError::Stream(message)),
            // The model ended the session early.
            BidiFrame::Done => return Ok(Some(ts)),
            BidiFrame::Data(_) => record
                .chunk_roundtrips_ms
                .push(millis(ts.saturating_sub(t_send))),
        }
    }
    Ok(None)
}

/// Send chunks on a fixed schedule; responses are not paired to sends.
async fn produce_paced(
    writer: &mut Box<dyn BidiWriter>,
    chunks: &[Value],
    record: &mut BidiRecord,
    pace: Duration,
    frames: &mut UnboundedReceiver<Inbox>,
    terminal: &AtomicBool,
) -> Result<Option<u64>, RequestError> {
    for chunk in chunks {
        if terminal.load(Ordering::Acquire) {
            break;
        }
        let data = serialize_chunk(chunk)?;
        writer.send_chunk(&data).await?;
        record.producer_chunks += 1;
        record.total_bytes_sent += data.len() as u64;
        if !pace.is_zero() {
            tokio::time::sleep(pace).await;
        }
    }

    if terminal.load(Ordering::Acquire) {
        // A terminal frame arrived during production; drain to find it.
        while let Ok(item) = frames.try_recv() {
            match item {
                Inbox::Failure(error) => return Err(error),
                Inbox::Frame(BidiFrame::Error(message), _) => {
                    return Err(RequestError::Stream(message));
                }
                Inbox::Frame(BidiFrame::Done, ts) => return Ok(Some(ts)),
                Inbox::Frame(BidiFrame::Data(_), _) => {}
            }
        }
    }
    Ok(None)
}

/// Await the next inbox item under the per-frame idle budget.
async fn next_frame(
    frames: &mut UnboundedReceiver<Inbox>,
    idle_timeout_ms: u64,
    lock_step_msg: Option<&str>,
) -> Result<(BidiFrame, u64), RequestError> {
    let wait = tokio::time::timeout(Duration::from_millis(idle_timeout_ms), frames.recv()).await;
    match wait {
        Err(_) => Err(match lock_step_msg {
            Some(message) => RequestError::Stream(message.to_string()),
            None => RequestError::Timeout,
        }),
        Ok(None) => Err(RequestError::Transport),
        Ok(Some(Inbox::Failure(error))) => Err(error),
        Ok(Some(Inbox::Frame(frame, ts))) => Ok((frame, ts)),
    }
}

fn serialize_chunk(chunk: &Value) -> Result<Vec<u8>, RequestError> {
    serde_json::to_vec(chunk)
        .map_err(|error| RequestError::Unknown(format!("failed to serialize bidi chunk: {error}")))
}

/// Effective producer sleep between paced sends.
fn effective_pace(pacing: PacingMode, pace_ms: Option<u64>, speedup: Option<f64>) -> Duration {
    match pacing {
        PacingMode::LockStep => Duration::ZERO,
        PacingMode::RealTime => pace_ms.map_or(Duration::ZERO, Duration::from_millis),
        PacingMode::Speedup => match (pace_ms, speedup) {
            (Some(millis), Some(factor)) if factor > 0.0 => {
                Duration::from_secs_f64((millis as f64 / 1000.0) / factor)
            }
            _ => Duration::ZERO,
        },
    }
}

fn millis(delta_ns: u64) -> f64 {
    delta_ns as f64 / 1e6
}

fn transport_label(kind: TargetKind) -> &'static str {
    match kind {
        TargetKind::Ws => "ws",
        TargetKind::Grpc => "grpc",
        TargetKind::H2Bidi => "h2",
        TargetKind::Http | TargetKind::Sse => "http",
    }
}

fn pacing_label(pacing: PacingMode) -> &'static str {
    match pacing {
        PacingMode::LockStep => "lock_step",
        PacingMode::RealTime => "real_time",
        PacingMode::Speedup => "speedup",
    }
}

/// Adapter that turns one bidi session into a unary request.
struct BidiUnary<'a> {
    transport: &'a dyn BidiTransport,
    records: &'a Mutex<Vec<BidiRecord>>,
    warmup_left: &'a AtomicU64,
    pacing: PacingMode,
    pace_ms: Option<u64>,
    speedup: Option<f64>,
    idle_timeout_ms: u64,
}

impl BidiUnary<'_> {
    /// Claim one warmup slot, or return `false` once measurement has begun.
    fn claim_warmup(&self) -> bool {
        loop {
            let left = self.warmup_left.load(Ordering::Relaxed);
            if left == 0 {
                return false;
            }
            if self
                .warmup_left
                .compare_exchange_weak(left, left - 1, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                return true;
            }
        }
    }
}

#[async_trait]
impl UnaryTarget for BidiUnary<'_> {
    async fn send(&self, payload: &Value) -> Result<(), RequestError> {
        let Value::Array(script) = payload else {
            return Err(RequestError::Unknown(String::from(
                "bidi script must be a JSON array",
            )));
        };
        let is_warmup = self.claim_warmup();
        let record = run_bidi_session(
            self.transport,
            script,
            self.pacing,
            self.pace_ms,
            self.speedup,
            self.idle_timeout_ms,
        )
        .await?;
        if !is_warmup {
            self.records
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(record);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use serde_json::json;

    use super::*;
    use crate::spec::{RunSpec, Target};

    /// Reader that serves scripted frames, then blocks until cancelled.
    struct MockReader {
        frames: VecDeque<BidiFrame>,
    }

    #[async_trait]
    impl BidiReader for MockReader {
        async fn recv(&mut self) -> Result<BidiFrame, RequestError> {
            if let Some(frame) = self.frames.pop_front() {
                return Ok(frame);
            }
            tokio::time::sleep(Duration::from_secs(3_600)).await;
            Err(RequestError::Transport)
        }
    }

    struct MockWriter {
        sends: Arc<AtomicU64>,
    }

    #[async_trait]
    impl BidiWriter for MockWriter {
        async fn send_open(&mut self, _payload: &[u8]) -> Result<(), RequestError> {
            self.sends.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        async fn send_chunk(&mut self, _payload: &[u8]) -> Result<(), RequestError> {
            self.sends.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        async fn send_close(&mut self) -> Result<(), RequestError> {
            self.sends.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    struct MockTransport {
        sends: Arc<AtomicU64>,
        frames: Vec<BidiFrame>,
    }

    impl MockTransport {
        fn new(frames: Vec<BidiFrame>) -> Self {
            Self {
                sends: Arc::new(AtomicU64::new(0)),
                frames,
            }
        }
    }

    #[async_trait]
    impl BidiTransport for MockTransport {
        async fn open(&self) -> Result<(Box<dyn BidiWriter>, Box<dyn BidiReader>), RequestError> {
            Ok((
                Box::new(MockWriter {
                    sends: Arc::clone(&self.sends),
                }),
                Box::new(MockReader {
                    frames: self.frames.clone().into(),
                }),
            ))
        }
    }

    fn spec(run: RunSpec) -> BenchSpec {
        BenchSpec {
            engine: String::from("rust"),
            target: Target {
                kind: TargetKind::Ws,
                url: String::from("ws://127.0.0.1:1/stream"),
                ..Target::default()
            },
            runs: vec![run],
            ..BenchSpec::default()
        }
    }

    #[tokio::test]
    async fn empty_script_is_rejected_before_opening() {
        let transport = MockTransport::new(Vec::new());
        let error = run_bidi_session(&transport, &[], PacingMode::LockStep, None, None, 50)
            .await
            .unwrap_err();

        assert!(matches!(
            error,
            RequestError::Unknown(ref message) if message.contains("at least the open payload")
        ));
        assert_eq!(transport.sends.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn lock_step_open_without_ready_frame_reports_the_message() {
        let transport = MockTransport::new(Vec::new());
        let script = vec![json!({"open": true})];
        let error = run_bidi_session(&transport, &script, PacingMode::LockStep, None, None, 50)
            .await
            .unwrap_err();

        assert!(matches!(
            error,
            RequestError::Stream(ref message) if message.contains("on_open ready response")
        ));
        assert_eq!(transport.sends.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn lock_step_chunk_without_response_reports_the_message() {
        let transport = MockTransport::new(vec![BidiFrame::Data(Bytes::from_static(b"ready"))]);
        let script = vec![json!({"open": true}), json!({"chunk": 1})];
        let error = run_bidi_session(&transport, &script, PacingMode::LockStep, None, None, 50)
            .await
            .unwrap_err();

        assert!(matches!(
            error,
            RequestError::Stream(ref message) if message.contains("response per chunk")
        ));
        // The open and the first chunk were sent before the wait expired.
        assert_eq!(transport.sends.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn non_array_payload_fails_with_unknown_bucket() {
        let transport = MockTransport::new(Vec::new());
        let mut spec = spec(RunSpec {
            concurrency: 1,
            requests: Some(1),
            ..RunSpec::default()
        });
        spec.payloads = vec![json!({"not": "an array"})];

        let results = run_spec_bidi(&spec, &transport).await.unwrap();
        let result = &results[0];

        assert_eq!(result.failed, 1);
        assert_eq!(result.error_kinds.get("unknown"), Some(&1));
        let bidi = result.bidi.as_ref().unwrap();
        assert_eq!(bidi["sessions"], json!(0));
    }
}
