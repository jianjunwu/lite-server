//! Unary load generation and result assembly.
//!
//! The runner mirrors the Python analyzer's benchmark engine: closed-loop
//! worker pools for fixed counts and fixed durations, an open-loop dispatcher
//! for constant-arrival-rate runs, coordinate-omission-corrected latencies,
//! and the same sample-size, CPU-saturation, and open-loop warnings.
//!
//! Concurrency uses borrowed futures rather than spawned tasks so a transport
//! can hand the runner any `&dyn UnaryTarget`; dropping the task set aborts
//! in-flight sends exactly like dropping a `JoinSet`.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock, PoisonError};
use std::task::Poll;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{json, Value};
use sysinfo::{Pid, ProcessesToUpdate, System};
use thiserror::Error;
use tokio::sync::Semaphore;
use uuid::Uuid;

use crate::result::BenchResult;
use crate::spec::{BenchSpec, RunSpec, SpecError};
use crate::stats::LatencyAccumulator;

/// Cap on retained error messages, matching the Python engine's
/// `MAX_STORED_ERRORS`. A sustained failure (dead endpoint) would otherwise
/// retain one string per failed request for the whole run; `failed` remains
/// the authoritative count and `errors_truncated` counts the rest.
const MAX_STORED_ERRORS: usize = 100;

/// Classified failure for a single request, matching the Python engine's
/// error buckets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RequestError {
    /// The request exceeded its timeout.
    Timeout,
    /// The connection could not be established.
    Connect,
    /// Any other transport-level failure.
    Transport,
    /// The server returned an HTTP error status.
    Status(u16),
    /// A streaming protocol error such as an error event.
    Stream(String),
    /// A gRPC non-OK status; buckets as `status`.
    Grpc(String),
    /// The client canceled the request mid-flight.
    Canceled,
    /// An unclassified failure.
    Unknown(String),
}

impl RequestError {
    /// Bucket name recorded in `error_kinds`.
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Connect => "connect",
            Self::Transport => "transport",
            Self::Status(_) => "status",
            Self::Stream(_) => "stream",
            Self::Grpc(_) => "status",
            Self::Canceled => "canceled",
            Self::Unknown(_) => "unknown",
        }
    }
}

impl std::fmt::Display for RequestError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Timeout => formatter.write_str("request timed out"),
            Self::Connect => formatter.write_str("connection failed"),
            Self::Transport => formatter.write_str("transport error"),
            Self::Status(status) => write!(formatter, "HTTP status {status}"),
            Self::Stream(message) | Self::Grpc(message) | Self::Unknown(message) => {
                formatter.write_str(message)
            }
            Self::Canceled => formatter.write_str("request canceled"),
        }
    }
}

impl std::error::Error for RequestError {}

/// Failure that prevents a spec from running.
#[derive(Debug, Error)]
pub enum RunnerError {
    /// The spec failed validation before any traffic was sent.
    #[error(transparent)]
    Spec(#[from] SpecError),
}

/// A unary request target the runner drives under load.
///
/// Implementations are shared across concurrent requests, so `send` must be
/// safe to call from multiple in-flight futures at once.
#[async_trait]
pub trait UnaryTarget: Send + Sync {
    /// Send one request payload and report whether it completed successfully.
    async fn send(&self, payload: &Value) -> Result<(), RequestError>;
}

/// Run every load profile in `spec` against `target`.
///
/// Returns one [`BenchResult`] per [`RunSpec`], in declaration order, labelled
/// with [`BenchSpec::engine`].
///
/// # Errors
///
/// Returns [`RunnerError::Spec`] when `spec` is internally inconsistent.
pub async fn run_spec(
    spec: &BenchSpec,
    target: &dyn UnaryTarget,
) -> Result<Vec<BenchResult>, RunnerError> {
    spec.validate()?;
    let mut results = Vec::with_capacity(spec.runs.len());
    for run in &spec.runs {
        results.push(run_one(spec, run, target, None).await);
    }
    Ok(results)
}

/// Run one load profile and build its result.
///
/// `min_samples` overrides the default sample-size warning threshold
/// (`max(300, 10*concurrency)`); session-oriented runners pass the run's
/// minimum session count so the warning basis reads `min_samples=N`.
pub(crate) async fn run_one(
    spec: &BenchSpec,
    run: &RunSpec,
    target: &dyn UnaryTarget,
    min_samples: Option<u64>,
) -> BenchResult {
    let cpu_before = process_cpu_ms();
    let wall_start = Instant::now();
    let payloads = PayloadSource::new(&spec.payloads, spec.randomize_fields);

    warmup(target, &payloads, run.warmup).await;

    let measurement_start = Instant::now();
    let state = Mutex::new(RunState::default());
    let started = AtomicU64::new(0);

    let (load_mode, target_rate, warnings) = if let Some(rate) = run.rate {
        let warnings = run_open_loop(run, rate, target, &payloads, &state, &started).await;
        ("open-loop", Some(rate), warnings)
    } else if let Some(requests) = run.requests {
        run_fixed_count(run, requests, target, &payloads, &state, &started).await;
        ("closed-loop", None, Vec::new())
    } else {
        let duration = run.duration.unwrap_or(0.0);
        run_fixed_duration(run, duration, target, &payloads, &state, &started).await;
        ("closed-loop", None, Vec::new())
    };

    let duration = measurement_start.elapsed().as_secs_f64();
    let started_total = started.load(Ordering::Relaxed);
    let state = {
        let mut guard = state.lock().unwrap_or_else(PoisonError::into_inner);
        std::mem::take(&mut *guard)
    };

    let mut warnings = warnings;
    append_sample_size_warning(
        &mut warnings,
        state.successful,
        run.concurrency,
        min_samples,
    );
    let cpu_after = process_cpu_ms();
    append_cpu_warning(
        &mut warnings,
        cpu_before,
        cpu_after,
        wall_start.elapsed().as_secs_f64(),
    );

    build_result(
        spec.engine.as_str(),
        run,
        RunOutcome {
            state,
            started: started_total,
            duration,
            load_mode,
            target_rate,
            warnings,
        },
    )
}

/// Fixed-count closed loop: workers claim indices from a shared counter until
/// exactly `requests` measured attempts have been dispatched.
async fn run_fixed_count(
    run: &RunSpec,
    requests: u64,
    target: &dyn UnaryTarget,
    payloads: &PayloadSource<'_>,
    state: &Mutex<RunState>,
    started: &AtomicU64,
) {
    let counter = AtomicU64::new(0);
    let workers = u64::from(run.concurrency).min(requests);
    let mut tasks = TaskSet::new();
    for _ in 0..workers {
        tasks.push(async {
            loop {
                let index = counter.fetch_add(1, Ordering::Relaxed);
                if index >= requests {
                    break;
                }
                let outcome = send_once(target, payloads, started).await;
                record(state, outcome, None);
            }
        });
    }
    let _ = tasks.join_all().await;
}

/// Fixed-duration closed loop: workers send until the deadline, then the
/// runner waits at most `grace` seconds for in-flight requests.
async fn run_fixed_duration(
    run: &RunSpec,
    duration: f64,
    target: &dyn UnaryTarget,
    payloads: &PayloadSource<'_>,
    state: &Mutex<RunState>,
    started: &AtomicU64,
) {
    let deadline_ns = now_ns().saturating_add(duration_ns(duration));
    let mut tasks = TaskSet::new();
    for _ in 0..run.concurrency {
        tasks.push(async {
            loop {
                if now_ns() >= deadline_ns {
                    break;
                }
                let outcome = send_once(target, payloads, started).await;
                record(state, outcome, Some(deadline_ns));
            }
        });
    }

    let remaining = Duration::from_nanos(deadline_ns.saturating_sub(now_ns()));
    let wait = remaining.saturating_add(grace_duration(run.grace));
    if tokio::time::timeout(wait, tasks.join_all()).await.is_err() {
        tasks.abort_all();
    }
}

/// Open loop: dispatch one request per tick, capped by a semaphore, until the
/// duration deadline or the request count is reached, then drain for `grace`.
async fn run_open_loop(
    run: &RunSpec,
    rate: f64,
    target: &dyn UnaryTarget,
    payloads: &PayloadSource<'_>,
    state: &Mutex<RunState>,
    started: &AtomicU64,
) -> Vec<String> {
    let interval_ns = ((1e9 / rate) as u64).max(1);
    let deadline_ns = run
        .duration
        .map(|duration| now_ns().saturating_add(duration_ns(duration)));
    let semaphore = Semaphore::new(run.concurrency as usize);
    let sem_wait_ns = AtomicU64::new(0);
    let mut tasks: TaskSet<'_, ()> = TaskSet::new();
    let mut dispatched = 0_u64;
    let mut schedule_misses = 0_u64;
    let mut next_tick_ns = now_ns();

    loop {
        if run.requests.is_some_and(|max| dispatched >= max) {
            break;
        }
        if deadline_ns.is_some_and(|deadline| now_ns() >= deadline) {
            break;
        }

        // Acquire in the dispatcher, not inside the task: a saturated
        // generator then falls behind its schedule (the signal the warnings
        // report) instead of accumulating an unbounded queue of futures that
        // wait for a permit.
        let wait_start = now_ns();
        let permit = if tasks.is_empty() {
            match semaphore.acquire().await {
                Ok(permit) => permit,
                Err(_) => break,
            }
        } else {
            // Poll in-flight tasks while waiting for capacity; otherwise the
            // dispatcher could block without ever driving the futures that
            // release permits.
            loop {
                tokio::select! {
                    permit = semaphore.acquire() => match permit {
                        Ok(permit) => break permit,
                        Err(_) => return Vec::new(),
                    },
                    _ = tasks.join_next() => {}
                }
            }
        };
        sem_wait_ns.fetch_add(now_ns().saturating_sub(wait_start), Ordering::Relaxed);
        tasks.push(async move {
            let outcome = send_once(target, payloads, started).await;
            record(state, outcome, deadline_ns);
            drop(permit);
        });
        dispatched += 1;

        next_tick_ns = next_tick_ns.saturating_add(interval_ns);
        let now = now_ns();
        if now < next_tick_ns {
            wait_until(next_tick_ns, &mut tasks).await;
        } else {
            schedule_misses += 1;
        }
    }

    if tokio::time::timeout(grace_duration(run.grace), tasks.join_all())
        .await
        .is_err()
    {
        tasks.abort_all();
    }

    open_loop_warnings(
        rate,
        dispatched,
        schedule_misses,
        sem_wait_ns.load(Ordering::Relaxed),
        run.concurrency,
        state,
    )
}

/// Sleep until `deadline_ns`, reaping completed tasks as they finish so the
/// open-loop task set stays bounded by concurrency plus one tick of dispatches.
async fn wait_until<T>(deadline_ns: u64, tasks: &mut TaskSet<'_, T>) {
    loop {
        let now = now_ns();
        if now >= deadline_ns {
            return;
        }
        let remaining = Duration::from_nanos(deadline_ns - now);
        if tasks.is_empty() {
            tokio::time::sleep(remaining).await;
            return;
        }
        tokio::select! {
            _ = tokio::time::sleep(remaining) => return,
            _ = tasks.join_next() => {}
        }
    }
}

async fn send_once(
    target: &dyn UnaryTarget,
    payloads: &PayloadSource<'_>,
    started: &AtomicU64,
) -> SendOutcome {
    let payload = payloads.next();
    started.fetch_add(1, Ordering::Relaxed);
    let send_ns = now_ns();
    match target.send(&payload).await {
        Ok(()) => {
            let completion_ns = now_ns();
            SendOutcome::Success {
                send_ns,
                completion_ns,
                latency_ms: completion_ns.saturating_sub(send_ns) as f64 / 1e6,
            }
        }
        Err(error) => SendOutcome::Failure { send_ns, error },
    }
}

async fn warmup(target: &dyn UnaryTarget, payloads: &PayloadSource<'_>, count: u64) {
    for _ in 0..count {
        let payload = payloads.next();
        let _ = target.send(&payload).await;
    }
}

fn record(state: &Mutex<RunState>, outcome: SendOutcome, deadline_ns: Option<u64>) {
    let mut state = state.lock().unwrap_or_else(PoisonError::into_inner);
    state.record(outcome, deadline_ns);
}

fn open_loop_warnings(
    rate: f64,
    dispatched: u64,
    schedule_misses: u64,
    sem_wait_ns: u64,
    concurrency: u32,
    state: &Mutex<RunState>,
) -> Vec<String> {
    let mut warnings = Vec::new();
    let window = {
        let state = state.lock().unwrap_or_else(PoisonError::into_inner);
        state.window()
    };
    if dispatched == 0 || window <= 0.0 {
        return warnings;
    }

    let achieved = dispatched as f64 / window;
    let shortfall = if rate > 0.0 {
        (rate - achieved) / rate
    } else {
        0.0
    };
    let miss_pct = schedule_misses as f64 / dispatched as f64;
    let sem_wait_ms = sem_wait_ns as f64 / 1e6;

    if miss_pct > 0.05 {
        warnings.push(format!(
            "Open-loop dispatch fell behind schedule on {schedule_misses}/{dispatched} ticks \
             ({:.1}%); target rate {rate:.0} req/s but achieved only {achieved:.0} req/s \
             (shortfall {:.1}%)",
            miss_pct * 100.0,
            shortfall * 100.0
        ));
    } else if shortfall > 0.1 {
        warnings.push(format!(
            "Target rate {rate:.0} req/s but achieved dispatch rate is only {achieved:.0} req/s \
             (shortfall {:.1}%); semaphore wait {sem_wait_ms:.0}ms — concurrency={concurrency} \
             may be the bottleneck",
            shortfall * 100.0
        ));
    }
    warnings
}

fn append_sample_size_warning(
    warnings: &mut Vec<String>,
    successful: u64,
    concurrency: u32,
    min_samples: Option<u64>,
) {
    let (threshold, basis) = match min_samples {
        Some(min) => (min, format!("min_samples={min}")),
        None => (
            300_u64.max(10 * u64::from(concurrency)),
            String::from("max(300, 10*concurrency)"),
        ),
    };
    if successful < threshold {
        warnings.push(format!(
            "Sample size {successful} < {threshold} ({basis}); latency \
             percentiles (esp. p99) may be unreliable — increase duration/requests"
        ));
    }
}

fn append_cpu_warning(
    warnings: &mut Vec<String>,
    cpu_before: Option<u64>,
    cpu_after: Option<u64>,
    wall_seconds: f64,
) {
    let (Some(before), Some(after)) = (cpu_before, cpu_after) else {
        return;
    };
    if wall_seconds <= 0.0 {
        return;
    }
    let cpu_seconds = after.saturating_sub(before) as f64 / 1000.0;
    if cpu_seconds / wall_seconds > 0.7 {
        warnings.push(String::from(
            "Benchmark client CPU usage exceeded 70% of one core — the load generator may be the \
             bottleneck and results may be distorted; cross-check with lower concurrency",
        ));
    }
}

fn process_cpu_ms() -> Option<u64> {
    let mut system = System::new();
    let pid = Pid::from_u32(std::process::id());
    system.refresh_processes(ProcessesToUpdate::Some(&[pid]), true);
    system
        .process(pid)
        .map(|process| process.accumulated_cpu_time())
}

fn build_result(engine: &str, run: &RunSpec, outcome: RunOutcome) -> BenchResult {
    let RunOutcome {
        state,
        started,
        duration,
        load_mode,
        target_rate,
        warnings,
    } = outcome;
    let window = state.window();

    let mut result = BenchResult::new(engine);
    result.load_mode = String::from(load_mode);
    result.target_rate = target_rate;
    result.total_requests = state.total_requests;
    result.successful = state.successful;
    result.failed = state.failed;
    result.error_kinds = state.error_kinds;
    result.throughput = if window > 0.0 {
        state.successful as f64 / window
    } else {
        0.0
    };
    result.achieved_rate = if window > 0.0 {
        state.total_requests as f64 / window
    } else {
        0.0
    };
    result.duration = duration;
    result.window = window;
    result.warmup_requests = run.warmup;
    result.dropped_inflight = started.saturating_sub(state.total_requests);
    result.latency = state.accumulator.latency_stats();
    result.latency_co_corrected = state.accumulator.co_corrected(window);
    result.warnings = warnings;
    result.errors = state.errors;
    result.errors_truncated = state.errors_truncated;
    result
}

fn duration_ns(seconds: f64) -> u64 {
    (seconds * 1e9).min(u64::MAX as f64) as u64
}

fn grace_duration(seconds: f64) -> Duration {
    Duration::try_from_secs_f64(seconds).unwrap_or(Duration::MAX)
}

pub(crate) fn now_ns() -> u64 {
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    let epoch = EPOCH.get_or_init(Instant::now);
    u64::try_from(epoch.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn randomize_id_fields(payload: &mut Value) {
    if let Value::Object(map) = payload {
        for key in ["id", "request_id", "uuid"] {
            if map.contains_key(key) {
                map.insert(key.to_owned(), Value::String(Uuid::new_v4().to_string()));
            }
        }
    }
}

struct PayloadSource<'a> {
    payloads: &'a [Value],
    index: AtomicUsize,
    randomize: bool,
}

impl<'a> PayloadSource<'a> {
    fn new(payloads: &'a [Value], randomize: bool) -> Self {
        Self {
            payloads,
            index: AtomicUsize::new(0),
            randomize,
        }
    }

    fn next(&self) -> Value {
        let mut payload = if self.payloads.is_empty() {
            json!({})
        } else {
            let index = self.index.fetch_add(1, Ordering::Relaxed);
            self.payloads[index % self.payloads.len()].clone()
        };
        if self.randomize {
            randomize_id_fields(&mut payload);
        }
        payload
    }
}

enum SendOutcome {
    Success {
        send_ns: u64,
        completion_ns: u64,
        latency_ms: f64,
    },
    Failure {
        send_ns: u64,
        error: RequestError,
    },
}

#[derive(Default)]
struct RunState {
    total_requests: u64,
    successful: u64,
    failed: u64,
    error_kinds: BTreeMap<String, u64>,
    errors: Vec<String>,
    errors_truncated: u64,
    accumulator: LatencyAccumulator,
    first_send_ns: Option<u64>,
    last_completion_ns: Option<u64>,
    drained_in_grace: u64,
}

impl RunState {
    fn record(&mut self, outcome: SendOutcome, deadline_ns: Option<u64>) {
        self.total_requests += 1;
        match outcome {
            SendOutcome::Success {
                send_ns,
                completion_ns,
                latency_ms,
            } => {
                self.observe_send(send_ns);
                self.last_completion_ns = Some(
                    self.last_completion_ns
                        .map_or(completion_ns, |last| last.max(completion_ns)),
                );
                self.accumulator.record(send_ns, latency_ms);
                self.successful += 1;
                if deadline_ns.is_some_and(|deadline| completion_ns > deadline) {
                    self.drained_in_grace += 1;
                }
            }
            SendOutcome::Failure { send_ns, error } => {
                self.observe_send(send_ns);
                *self
                    .error_kinds
                    .entry(error.kind().to_string())
                    .or_default() += 1;
                self.failed += 1;
                if self.errors.len() < MAX_STORED_ERRORS {
                    self.errors.push(error.to_string());
                } else {
                    self.errors_truncated += 1;
                }
            }
        }
    }

    fn observe_send(&mut self, send_ns: u64) {
        self.first_send_ns = Some(
            self.first_send_ns
                .map_or(send_ns, |first| first.min(send_ns)),
        );
    }

    fn window(&self) -> f64 {
        match (self.first_send_ns, self.last_completion_ns) {
            (Some(first), Some(last)) if last >= first => (last - first) as f64 / 1e9,
            _ => 0.0,
        }
    }
}

struct RunOutcome {
    state: RunState,
    started: u64,
    duration: f64,
    load_mode: &'static str,
    target_rate: Option<f64>,
    warnings: Vec<String>,
}

type BoxTask<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A set of concurrently polled, non-`'static` tasks.
///
/// This is the borrowed-future equivalent of a `JoinSet`: `abort_all` drops
/// the remaining futures, canceling any request still awaiting its transport.
struct TaskSet<'a, T> {
    tasks: Vec<BoxTask<'a, T>>,
}

impl<'a, T> TaskSet<'a, T> {
    fn new() -> Self {
        Self { tasks: Vec::new() }
    }

    fn push<F>(&mut self, task: F)
    where
        F: Future<Output = T> + Send + 'a,
    {
        self.tasks.push(Box::pin(task));
    }

    fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }

    fn abort_all(&mut self) {
        self.tasks.clear();
    }

    async fn join_next(&mut self) -> Option<T> {
        std::future::poll_fn(|context| {
            let mut index = 0;
            while index < self.tasks.len() {
                match self.tasks[index].as_mut().poll(context) {
                    Poll::Ready(output) => {
                        drop(self.tasks.swap_remove(index));
                        return Poll::Ready(Some(output));
                    }
                    Poll::Pending => index += 1,
                }
            }
            if self.tasks.is_empty() {
                Poll::Ready(None)
            } else {
                Poll::Pending
            }
        })
        .await
    }

    async fn join_all(&mut self) -> Vec<T> {
        let mut outputs = Vec::with_capacity(self.tasks.len());
        while let Some(output) = self.join_next().await {
            outputs.push(output);
        }
        outputs
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use serde_json::json;

    use super::*;
    use crate::spec::{RunMode, Target};

    #[derive(Default)]
    struct MockTarget {
        delay: Duration,
        errors: Mutex<VecDeque<RequestError>>,
        payloads: Mutex<Vec<Value>>,
        inflight: AtomicU64,
        max_inflight: AtomicU64,
    }

    impl MockTarget {
        fn with_delay(delay: Duration) -> Self {
            Self {
                delay,
                ..Self::default()
            }
        }

        fn calls(&self) -> usize {
            self.payloads
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len()
        }

        fn seen_payloads(&self) -> Vec<Value> {
            self.payloads
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        }
    }

    #[async_trait]
    impl UnaryTarget for MockTarget {
        async fn send(&self, payload: &Value) -> Result<(), RequestError> {
            let inflight = self.inflight.fetch_add(1, Ordering::Relaxed) + 1;
            self.max_inflight.fetch_max(inflight, Ordering::Relaxed);
            self.payloads
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(payload.clone());
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            self.inflight.fetch_sub(1, Ordering::Relaxed);
            let scripted = self
                .errors
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .pop_front();
            match scripted {
                Some(error) => Err(error),
                None => Ok(()),
            }
        }
    }

    fn spec(run: RunSpec) -> BenchSpec {
        BenchSpec {
            engine: String::from("rust"),
            target: Target {
                url: String::from("http://127.0.0.1:1/infer"),
                ..Target::default()
            },
            runs: vec![run],
            ..BenchSpec::default()
        }
    }

    async fn run_one_spec(run: RunSpec, target: &MockTarget) -> BenchResult {
        let mut results = run_spec(&spec(run), target).await.unwrap();
        results.pop().unwrap()
    }

    #[tokio::test]
    async fn fixed_count_sends_exactly_the_request_count() {
        let target = MockTarget::default();
        let result = run_one_spec(
            RunSpec {
                concurrency: 4,
                requests: Some(50),
                ..RunSpec::default()
            },
            &target,
        )
        .await;

        assert_eq!(result.total_requests, 50);
        assert_eq!(result.successful, 50);
        assert_eq!(result.failed, 0);
        assert_eq!(target.calls(), 50);
    }

    #[tokio::test]
    async fn warmup_requests_are_not_measured() {
        let target = MockTarget::default();
        let result = run_one_spec(
            RunSpec {
                concurrency: 1,
                requests: Some(5),
                warmup: 3,
                ..RunSpec::default()
            },
            &target,
        )
        .await;

        assert_eq!(result.total_requests, 5);
        assert_eq!(result.warmup_requests, 3);
        assert_eq!(target.calls(), 8);
    }

    #[tokio::test]
    async fn error_kinds_match_python_classification() {
        let target = MockTarget::default();
        *target.errors.lock().unwrap_or_else(PoisonError::into_inner) = VecDeque::from(vec![
            RequestError::Timeout,
            RequestError::Status(500),
            RequestError::Unknown(String::from("boom")),
        ]);

        let result = run_one_spec(
            RunSpec {
                concurrency: 1,
                requests: Some(3),
                ..RunSpec::default()
            },
            &target,
        )
        .await;

        assert_eq!(result.total_requests, 3);
        assert_eq!(result.failed, 3);
        assert_eq!(result.successful, 0);
        assert_eq!(result.error_kinds.get("timeout"), Some(&1));
        assert_eq!(result.error_kinds.get("status"), Some(&1));
        assert_eq!(result.error_kinds.get("unknown"), Some(&1));
        assert!(result.errors.contains(&String::from("HTTP status 500")));
    }

    #[tokio::test]
    async fn stored_errors_are_capped_and_counted() {
        // A dead endpoint fails every request; retaining one string per
        // failure would grow without bound for the whole run.
        let target = MockTarget::default();
        let failures = 150_u64;
        *target.errors.lock().unwrap_or_else(PoisonError::into_inner) =
            (0..failures)
                .map(|index| RequestError::Unknown(format!("boom {index}")))
                .collect();

        let result = run_one_spec(
            RunSpec {
                concurrency: 1,
                requests: Some(failures),
                ..RunSpec::default()
            },
            &target,
        )
        .await;

        assert_eq!(result.failed, failures);
        assert_eq!(result.errors.len(), 100);
        let value = serde_json::to_value(&result).unwrap();
        assert_eq!(value["errors"].as_array().map(Vec::len), Some(100));
        assert_eq!(value["errors_truncated"], json!(50));
    }

    #[tokio::test]
    async fn fixed_duration_grace_bounds_drain_and_counts_dropped() {
        let target = MockTarget::with_delay(Duration::from_secs(1));
        let started = Instant::now();
        let result = run_one_spec(
            RunSpec {
                concurrency: 2,
                duration: Some(0.2),
                grace: 0.1,
                ..RunSpec::default()
            },
            &target,
        )
        .await;
        let elapsed = started.elapsed();

        assert!(elapsed < Duration::from_millis(800));
        assert!(result.dropped_inflight >= 1);
    }

    #[tokio::test]
    async fn open_loop_dispatches_at_rate_and_caps_inflight() {
        let target = MockTarget::with_delay(Duration::from_millis(10));
        let result = run_one_spec(
            RunSpec {
                concurrency: 3,
                mode: RunMode::Open,
                rate: Some(200.0),
                duration: Some(0.15),
                grace: 1.0,
                ..RunSpec::default()
            },
            &target,
        )
        .await;

        assert_eq!(result.load_mode, "open-loop");
        assert_eq!(result.target_rate, Some(200.0));
        assert!(result.successful > 0);
        assert!(target.max_inflight.load(Ordering::Relaxed) <= 3);
    }

    #[tokio::test]
    async fn payloads_cycle_round_robin() {
        let target = MockTarget::default();
        let mut spec = spec(RunSpec {
            concurrency: 1,
            requests: Some(4),
            ..RunSpec::default()
        });
        spec.payloads = vec![json!({"i": 0}), json!({"i": 1})];

        let results = run_spec(&spec, &target).await.unwrap();
        assert_eq!(results[0].total_requests, 4);

        let indices: Vec<i64> = target
            .seen_payloads()
            .iter()
            .map(|payload| payload["i"].as_i64().unwrap())
            .collect();
        assert_eq!(indices, vec![0, 1, 0, 1]);
    }

    #[tokio::test]
    async fn randomize_fields_replaces_only_top_level_ids() {
        let target = MockTarget::default();
        let mut spec = spec(RunSpec {
            concurrency: 1,
            requests: Some(2),
            ..RunSpec::default()
        });
        spec.payloads = vec![json!({
            "id": "old",
            "request_id": "old",
            "uuid": "old",
            "keep": 1
        })];
        spec.randomize_fields = true;

        let _ = run_spec(&spec, &target).await.unwrap();
        let seen = target.seen_payloads();
        assert_eq!(seen.len(), 2);
        for key in ["id", "request_id", "uuid"] {
            assert_ne!(seen[0][key], json!("old"), "{key} was not replaced");
            assert_ne!(seen[0][key], seen[1][key], "{key} repeated across sends");
        }
        assert_ne!(seen[0]["id"], seen[0]["request_id"]);
        assert_ne!(seen[0]["id"], seen[0]["uuid"]);
        assert_ne!(seen[0]["request_id"], seen[0]["uuid"]);
        assert_eq!(seen[0]["keep"], json!(1));
    }

    #[tokio::test]
    async fn empty_payloads_send_an_empty_object() {
        let target = MockTarget::default();
        let _ = run_spec(
            &spec(RunSpec {
                concurrency: 1,
                requests: Some(1),
                ..RunSpec::default()
            }),
            &target,
        )
        .await
        .unwrap();

        assert_eq!(target.seen_payloads(), vec![json!({})]);
    }

    #[tokio::test]
    async fn sample_size_warning_tracks_the_python_threshold() {
        let target = MockTarget::default();
        let small = run_one_spec(
            RunSpec {
                concurrency: 1,
                requests: Some(5),
                ..RunSpec::default()
            },
            &target,
        )
        .await;
        assert!(small
            .warnings
            .iter()
            .any(|warning| warning.starts_with("Sample size 5 < 300")));

        let sufficient = run_one_spec(
            RunSpec {
                concurrency: 1,
                requests: Some(300),
                ..RunSpec::default()
            },
            &target,
        )
        .await;
        assert_eq!(sufficient.successful, 300);
        assert!(!sufficient
            .warnings
            .iter()
            .any(|warning| warning.to_lowercase().contains("sample size")));
    }
}
