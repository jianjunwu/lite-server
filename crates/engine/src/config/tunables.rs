//! Per-model tunable overlays derived from one field list.

use serde::{Deserialize, Serialize};

use super::ModelConfig;

/// Single field list for every `ModelTunables` overlay rule.
///
/// Adding a tunable touches the struct field and this list; `apply_to`,
/// `merge_from`, and the CLI source-label map are generated from it instead of
/// being three hand-maintained copies.
macro_rules! for_each_tunable {
    ($m:ident $(, $arg:ident)*) => {
        $m!($($arg,)* max_queue_size, usize);
        $m!($($arg,)* max_requests, usize);
        $m!($($arg,)* max_requests_jitter, usize);
        $m!($($arg,)* recycle_max_percent, usize);
        $m!($($arg,)* count_streams_toward_max_requests, bool);
        $m!($($arg,)* recycle_stream_drain_timeout_secs, f32);
        $m!($($arg,)* max_concurrent_streams, usize);
        $m!($($arg,)* recycle_stream_grace_ms, u32);
        $m!($($arg,)* request_timeout, f32);
        $m!($($arg,)* health_check_interval, f32);
        $m!($($arg,)* ejection_error_threshold, usize);
        $m!($($arg,)* ejection_timeout, f32);
        $m!($($arg,)* ejection_max_percent, usize);
        $m!($($arg,)* ejection_max_timeout, f32);
        $m!($($arg,)* max_retries, usize);
        $m!($($arg,)* startup_timeout, f32);
        $m!($($arg,)* health_check_timeout, f32);
        $m!($($arg,)* health_check_kill_threshold, usize);
        $m!($($arg,)* worker_kill_timeout, f32);
        $m!($($arg,)* respawn_max_retries, usize);
        $m!($($arg,)* crash_restart_enabled, bool);
        $m!($($arg,)* crash_restart_initial_delay_secs, f32);
        $m!($($arg,)* crash_restart_max_delay_secs, f32);
        $m!($($arg,)* crash_restart_max_fast_attempts, usize);
        $m!($($arg,)* crash_restart_slow_delay_secs, f32);
        $m!($($arg,)* crash_restart_reset_secs, f32);
        $m!($($arg,)* crash_restart_rate_limit_per_minute, usize);
        $m!($($arg,)* health_check_kill_slow_interval_secs, f32);
    };
}

macro_rules! tunable_apply {
    ($self:ident, $model:ident, $field:ident, $ty:ty) => {
        if let Some(v) = $self.$field {
            $model.$field = v;
        }
    };
}

macro_rules! tunable_merge {
    ($self:ident, $other:ident, $field:ident, $ty:ty) => {
        if $other.$field.is_some() {
            $self.$field = $other.$field;
        }
    };
}

macro_rules! tunable_path {
    ($out:ident, $tunables:ident, $field:ident, $ty:ty) => {
        if $tunables.$field.is_some() {
            $out.insert(concat!("model_defaults.", stringify!($field)).to_string());
        }
    };
}

/// Per-model tunables as optional overrides — the single definition shared by
/// `Config::model_defaults` (config.yaml) and `CliOverrides::tunables` (CLI).
/// Adding a tunable touches: one field here, one line in apply_to, one line
/// in merge_from, plus the resolved field in ModelConfig.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct ModelTunables {
    pub max_queue_size: Option<usize>,
    pub max_requests: Option<usize>,
    /// Jitter range for max_requests to prevent thundering herd on worker recycle.
    pub max_requests_jitter: Option<usize>,
    /// Max % of workers that may roll-recycle at once (1-100).
    pub recycle_max_percent: Option<usize>,
    /// Count streaming requests toward the max_requests budget (see ModelConfig).
    pub count_streams_toward_max_requests: Option<bool>,
    /// Stream drain bound (seconds) for rolling recycle (see ModelConfig).
    pub recycle_stream_drain_timeout_secs: Option<f32>,
    /// Per-version stream concurrency cap (see ModelConfig).
    pub max_concurrent_streams: Option<usize>,
    /// Recycle eviction grace window in ms (see ModelConfig).
    pub recycle_stream_grace_ms: Option<u32>,
    pub request_timeout: Option<f32>,
    pub health_check_interval: Option<f32>,
    // Worker resilience.
    pub ejection_error_threshold: Option<usize>,
    pub ejection_timeout: Option<f32>,
    pub ejection_max_percent: Option<usize>,
    pub ejection_max_timeout: Option<f32>,
    pub max_retries: Option<usize>,
    pub startup_timeout: Option<f32>,
    pub health_check_timeout: Option<f32>,
    /// Consecutive health-probe failures before killing + respawning the worker.
    pub health_check_kill_threshold: Option<usize>,
    pub worker_kill_timeout: Option<f32>,
    /// Retries after a failed worker respawn (see ModelConfig).
    pub respawn_max_retries: Option<usize>,
    /// Respawn a worker that exits unexpectedly (see ModelConfig).
    pub crash_restart_enabled: Option<bool>,
    /// Crash-restart backoff and budget knobs (see ModelConfig).
    pub crash_restart_initial_delay_secs: Option<f32>,
    pub crash_restart_max_delay_secs: Option<f32>,
    pub crash_restart_max_fast_attempts: Option<usize>,
    pub crash_restart_slow_delay_secs: Option<f32>,
    pub crash_restart_reset_secs: Option<f32>,
    pub crash_restart_rate_limit_per_minute: Option<usize>,
    /// Minimum seconds between health kills past the consecutive-kill cap
    /// (see ModelConfig).
    pub health_check_kill_slow_interval_secs: Option<f32>,
    pub hook_http_timeout: Option<f32>,
}

impl ModelTunables {
    /// Apply these defaults to a ModelConfig (per-model at load time).
    pub fn apply_to(&self, model: &mut ModelConfig) {
        for_each_tunable!(tunable_apply, self, model);
        if let Some(v) = self.hook_http_timeout {
            model.hooks.hook_http_timeout = v;
        }
    }

    /// Overlay fields set in `other` on top of `self` (CLI overrides win over
    /// config.yaml model_defaults).
    pub fn merge_from(&mut self, other: &ModelTunables) {
        for_each_tunable!(tunable_merge, self, other);
        if other.hook_http_timeout.is_some() {
            self.hook_http_timeout = other.hook_http_timeout;
        }
    }

    /// Add the CLI source labels for every set tunable.
    pub(crate) fn insert_overridden_paths(&self, out: &mut std::collections::BTreeSet<String>) {
        for_each_tunable!(tunable_path, out, self);
        if self.hook_http_timeout.is_some() {
            out.insert("model_defaults.hook_http_timeout".to_string());
        }
    }
}
