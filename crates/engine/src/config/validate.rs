//! Configuration validation: fail-fast checks for server and model configs.
//!
//! The rules live beside the types they constrain but in their own module so
//! the config surface stays readable as it grows.

use std::path::{Component, Path};

use super::{
    resolve_grpc_host, tls, unix_socket_path, Config, ConfigError, ConfigResult, ModelConfig,
    TelemetryProtocol,
};

/// Reject float values that would later panic at `Duration::from_secs_f*`.
/// A duration-like config field must be finite, non-negative (0 = disabled),
/// and representable as a `std::time::Duration`. `from_secs_f32` panics on a
/// finite value above `u64::MAX` seconds (e.g. a YAML typo yielding `1e20`),
/// and such values reached it from server startup and shutdown.
fn check_duration_secs(name: &str, v: f32) -> ConfigResult<()> {
    if !v.is_finite() {
        return Err(ConfigError::invalid_field(
            name,
            format!("config field `{name}` must be a finite number of seconds, got {v}"),
        ));
    }
    if v < 0.0 {
        return Err(ConfigError::invalid_field(
            name,
            format!("config field `{name}` must be >= 0 seconds, got {v}"),
        ));
    }
    if std::time::Duration::try_from_secs_f32(v).is_err() {
        return Err(ConfigError::invalid_field(
            name,
            format!(
                "config field `{name}` must not exceed {} seconds, got {v}",
                u64::MAX
            ),
        ));
    }
    Ok(())
}

impl ModelConfig {
    /// Validate duration-like float fields so a YAML typo or negative CLI
    /// override fails fast here instead of panicking later at
    /// `Duration::from_secs_f*` when the inference queue / worker is built.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Invalid`] naming the first offending field: a
    /// non-finite/negative duration, an out-of-range percentage, an unsupported
    /// backend combination, an invalid device plan, or a bad warmup policy.
    pub fn validate(&self) -> ConfigResult<()> {
        self.validate_backend()?;
        check_duration_secs("batch_timeout", self.batch_timeout)?;
        check_duration_secs("min_batch_timeout", self.min_batch_timeout)?;
        check_duration_secs("request_timeout", self.request_timeout)?;
        check_duration_secs(
            "recycle_stream_drain_timeout_secs",
            self.recycle_stream_drain_timeout_secs,
        )?;
        check_duration_secs("health_check_interval", self.health_check_interval)?;
        check_duration_secs("ejection_timeout", self.ejection_timeout)?;
        check_duration_secs("ejection_max_timeout", self.ejection_max_timeout)?;
        check_duration_secs("queue_timeout_secs", self.queue_timeout_secs)?;
        check_duration_secs("startup_timeout", self.startup_timeout)?;
        check_duration_secs("health_check_timeout", self.health_check_timeout)?;
        check_duration_secs("worker_kill_timeout", self.worker_kill_timeout)?;
        check_duration_secs(
            "crash_restart_initial_delay_secs",
            self.crash_restart_initial_delay_secs,
        )?;
        check_duration_secs(
            "crash_restart_max_delay_secs",
            self.crash_restart_max_delay_secs,
        )?;
        check_duration_secs(
            "crash_restart_slow_delay_secs",
            self.crash_restart_slow_delay_secs,
        )?;
        check_duration_secs("crash_restart_reset_secs", self.crash_restart_reset_secs)?;
        check_duration_secs(
            "health_check_kill_slow_interval_secs",
            self.health_check_kill_slow_interval_secs,
        )?;
        check_duration_secs("hook_http_timeout", self.hooks.hook_http_timeout)?;
        // 0 would silently floor to one concurrent recycle via .max(1); >100
        // could claim every slot at once (the herd the cap exists to prevent).
        if !(1..=100).contains(&self.recycle_max_percent) {
            config_bail!(
                "config field `recycle_max_percent` must be within 1-100, got {}",
                self.recycle_max_percent
            );
        }
        // Same documented 1-100 range as recycle_max_percent: 0 would floor
        // to one ejected slot via .max(1), >100 claims every slot at once.
        if !(1..=100).contains(&self.ejection_max_percent) {
            config_bail!(
                "config field `ejection_max_percent` must be within 1-100, got {}",
                self.ejection_max_percent
            );
        }
        // devices: must resolve to a non-empty worker_id → device plan.
        // Invalid values (0 / negative / float, empty list or map, duplicate
        // or non-integer entries, non-"auto" strings, map form combined with
        // workers_per_device > 1) are rejected here so no load path can hit
        // them later — before resolve_device_plan existed, `0` panicked on
        // `worker_id % devices` in the spawn loop and unrecognized values
        // silently resolved to 1 device.
        self.resolve_device_plan()?;
        // Legacy warmup migration sentinel (same gate as load_model_config).
        if let Some(w) = &self.policies.warmup {
            w.validate()?;
            // Both budgets are converted with `Duration::from_secs_f32` on
            // the load/warmup path; reject non-finite/negative/overflow
            // values here instead of panicking later.
            check_duration_secs("policies.warmup.timeout_secs", w.timeout_secs)?;
            check_duration_secs("policies.warmup.total_timeout_secs", w.total_timeout_secs)?;
        }
        Ok(())
    }

    /// Reject backend combinations the core cannot honor: the external runtime
    /// is reserved, and any Rust backend path that IS configured must stay
    /// inside the version directory. Both keys are optional — omitting
    /// `backend_executable` selects the conventional default (see
    /// [`ModelConfig::rust_backend_executable`]) and omitting
    /// `backend_manifest` simply launches the worker without `--manifest`.
    fn validate_backend(&self) -> ConfigResult<()> {
        match self.backend {
            crate::domain::BackendKind::Python => Ok(()),
            crate::domain::BackendKind::External => config_bail!(
                "config field `backend` = \"external\" is reserved and not supported; \
                 use \"python\" or \"rust\""
            ),
            crate::domain::BackendKind::Rust => {
                if let Some(manifest) = self.backend_manifest.as_deref() {
                    check_backend_relative_path("backend_manifest", manifest)?;
                }
                if let Some(executable) = self.backend_executable.as_deref() {
                    check_backend_relative_path("backend_executable", executable)?;
                }
                Ok(())
            }
        }
    }

    /// Normalize `devices` + `workers_per_device` (+ `continuous_batching`)
    /// into an explicit worker_id → device-index table (`plan[worker_id]`).
    ///
    /// Backward compatible: None / "auto" / integer N expand exactly as the
    /// legacy `worker_id % devices` round-robin did. New forms: a list of
    /// device indices (`[1, 3]`, round-robined `workers_per_device` times in
    /// written order) or a map of per-device worker counts
    /// (`{ "1": 2, "3": 1 }`, grouped by ascending index; incompatible with
    /// workers_per_device > 1). Under `continuous_batching` each unique
    /// device gets exactly one worker, mirroring the workers_per_device=1
    /// force. Every spawn path (initial load and respawn) uses this single
    /// resolver so a recycled/respawned worker lands on its original device.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Invalid`] when `workers_per_device` is zero, the
    /// `devices` value is not one of the supported forms, a device index is
    /// invalid or duplicated, or the map form is combined with
    /// `workers_per_device > 1`.
    pub fn resolve_device_plan(&self) -> ConfigResult<Vec<usize>> {
        use serde_json::Value;
        let wpd = self.workers_per_device.unwrap_or(1);
        if wpd == 0 {
            config_bail!(
                "config field `workers_per_device` must be >= 1 (0 would produce zero workers)"
            );
        }
        let round_robin = |devices: &[usize]| -> Vec<usize> {
            (0..wpd).flat_map(|_| devices.iter().copied()).collect()
        };
        let plan: Vec<usize> = match &self.devices {
            None => round_robin(&[0]),
            Some(Value::Number(n)) => {
                let Some(n) = n.as_u64().filter(|d| *d >= 1) else {
                    config_bail!(
                        "config field `devices` must be a positive integer >= 1 \
                         (or \"auto\", a list of device indices, or a map of \
                         device index → worker count), got {n}"
                    );
                };
                round_robin(&(0..n as usize).collect::<Vec<_>>())
            }
            Some(Value::String(s)) if s == "auto" => round_robin(&[0]),
            Some(Value::String(s)) => {
                config_bail!(
                    "config field `devices` only supports the string \"auto\", got \"{s}\""
                );
            }
            Some(Value::Array(items)) => {
                if items.is_empty() {
                    config_bail!("config field `devices` must not be an empty list");
                }
                let mut devices = Vec::with_capacity(items.len());
                for item in items {
                    let Some(d) = item.as_u64() else {
                        config_bail!(
                            "config field `devices` list entries must be a device index \
                             (non-negative integer), got {item}"
                        );
                    };
                    if devices.contains(&(d as usize)) {
                        config_bail!(
                            "config field `devices` list has duplicate device index {d}; \
                             for multiple workers on one device use the map form \
                             (e.g. devices: {{ \"{d}\": 2 }})"
                        );
                    }
                    devices.push(d as usize);
                }
                round_robin(&devices)
            }
            Some(Value::Object(map)) => {
                if map.is_empty() {
                    config_bail!("config field `devices` must not be an empty map");
                }
                if wpd != 1 {
                    config_bail!(
                        "config field `devices` map form carries explicit per-device \
                         worker counts and cannot be combined with \
                         workers_per_device > 1"
                    );
                }
                let mut slots: Vec<(usize, usize)> = Vec::with_capacity(map.len());
                for (key, count) in map {
                    let d: usize = key.parse().map_err(|_| {
                        config_error!(
                            "config field `devices` map keys must be a device index \
                             (non-negative integer), got \"{key}\""
                        )
                    })?;
                    let Some(c) = count.as_u64().filter(|c| *c >= 1) else {
                        config_bail!(
                            "config field `devices` map values must be a positive integer \
                             worker count, got {count} for device \"{key}\""
                        );
                    };
                    slots.push((d, c as usize));
                }
                // Expand grouped by ascending device index, independent of the
                // map's iteration/insertion order.
                slots.sort_unstable_by_key(|(d, _)| *d);
                slots
                    .iter()
                    .flat_map(|(d, c)| std::iter::repeat_n(*d, *c))
                    .collect()
            }
            Some(other) => {
                config_bail!(
                    "config field `devices` has unsupported value {other}; expected a \
                     positive integer, \"auto\", a list of device indices, or a map \
                     of device index → worker count"
                );
            }
        };
        if self.continuous_batching {
            // One worker per unique device (written/ascending order preserved).
            let mut seen = std::collections::HashSet::new();
            Ok(plan.into_iter().filter(|d| seen.insert(*d)).collect())
        } else {
            Ok(plan)
        }
    }
}

/// Require a backend path to stay inside the version directory. Absolute paths
/// and `..` traversal would escape the repository root that the model loader
/// is allowed to read. An explicitly empty value is rejected rather than
/// treated as absent: omitting the key selects the documented default.
fn check_backend_relative_path(field: &str, value: &str) -> ConfigResult<()> {
    let value = value.trim();
    if value.is_empty() {
        return Err(ConfigError::invalid_field(
            field,
            format!("config field `{field}` must not be empty when configured"),
        ));
    }
    let path = Path::new(value);
    let escapes =
        path.is_absolute() || path.components().any(|c| matches!(c, Component::ParentDir));
    if escapes {
        return Err(ConfigError::invalid_field(
            field,
            format!(
                "config field `{field}` must be a relative path inside the version \
                 directory, got \"{value}\""
            ),
        ));
    }
    Ok(())
}

impl Config {
    /// Validate server-level duration-like fields (ServerConfig + ServerTunables).
    /// Per-model fields are validated on `ModelConfig::validate` at load time;
    /// `model_defaults` reach a `ModelConfig` only through `apply_to`, so they are
    /// checked there rather than enumerated here.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::Invalid`] naming the first offending server or
    /// tunable field, or a TLS/access-control structural violation.
    pub fn validate(&self) -> ConfigResult<()> {
        check_duration_secs("server.timeout", self.server.timeout)?;
        check_duration_secs("server.graceful_timeout", self.server.graceful_timeout)?;
        // The shutdown stream closer fires its wrap-up cancel
        // `grace + 500ms` before the drain backstop (server/mod.rs
        // close_streams_for_shutdown); a grace that does not fit inside the
        // drain window saturates fire_after to 0 (streams cancelled the
        // moment shutdown starts) and the closer is aborted before its
        // eviction pass runs — no terminal error frame, no evicted/closed
        // metrics. Fail fast at config-check instead.
        if self.server.shutdown_stream_grace_ms > 0
            && (self.server.shutdown_stream_grace_ms as f32 + 500.0)
                >= self.server.graceful_timeout * 1000.0
        {
            config_bail!(
                "config field `server.shutdown_stream_grace_ms` ({} ms) must leave room inside \
                 `server.graceful_timeout` ({} s): grace + 500ms margin >= window means the \
                 negotiated stream close can never run",
                self.server.shutdown_stream_grace_ms,
                self.server.graceful_timeout
            );
        }
        check_duration_secs("server.keepalive_timeout", self.server.keepalive_timeout)?;
        check_duration_secs(
            "server.stream_keepalive_interval_secs",
            self.server.stream_keepalive_interval_secs,
        )?;
        check_duration_secs(
            "server.request_body_timeout_secs",
            self.server.request_body_timeout_secs,
        )?;
        check_duration_secs(
            "server.stream_first_chunk_timeout_secs",
            self.server.stream_first_chunk_timeout_secs,
        )?;
        check_duration_secs(
            "server.decoupled_idle_timeout_secs",
            self.server.decoupled_idle_timeout_secs,
        )?;
        // A PING-ack timeout without an interval never fires (no PINGs
        // are sent) — warn, don't fail (the interval is the master switch).
        if self.server.http2_keepalive_interval_secs.is_none()
            && self.server.http2_keepalive_timeout_secs.is_some()
        {
            tracing::warn!(
                "server.http2_keepalive_timeout_secs is set but http2_keepalive_interval_secs \
                 is not — no h2 PINGs are sent, so the timeout never fires"
            );
        }
        check_duration_secs("server.sequence_ttl_secs", self.server.sequence_ttl_secs)?;
        // 0 would reject EVERY request body (HTTP 413 on anything
        // non-empty, gRPC decode-fails every message) — almost certainly an
        // operator typo. Omit the field for the 64 MiB default.
        if self.server.max_request_body_bytes == Some(0) {
            config_bail!(
                "config field `server.max_request_body_bytes` must be >= 1 \
                 (0 rejects every request body); omit it for the 64 MiB default"
            );
        }
        if self.server.balance_rel_threshold < 0.0 || !self.server.balance_rel_threshold.is_finite()
        {
            config_bail!(
                "config field `server.balance_rel_threshold` must be a finite non-negative multiplier, got {}",
                self.server.balance_rel_threshold
            );
        }
        check_duration_secs(
            "tunables.reconcile_coalesce_secs",
            self.tunables.reconcile_coalesce_secs,
        )?;
        check_duration_secs(
            "tunables.hot_reload_cooldown_secs",
            self.tunables.hot_reload_cooldown_secs,
        )?;
        check_duration_secs(
            "tunables.watcher_debounce_secs",
            self.tunables.watcher_debounce_secs,
        )?;
        check_duration_secs(
            "tunables.file_changed_timeout_secs",
            self.tunables.file_changed_timeout_secs,
        )?;
        check_duration_secs(
            "tunables.worker_stderr_drain_secs",
            self.tunables.worker_stderr_drain_secs,
        )?;
        check_duration_secs(
            "tunables.unpack_timeout_secs",
            self.tunables.unpack_timeout_secs,
        )?;
        // h2's legal max-frame-size range is [2^14, 2^24-1]; the h2
        // crate hard-asserts it per new connection (a plain assert!, active
        // in release), so an out-of-range value must fail startup validation
        // instead of panicking per connection.
        if let Some(size) = self.grpc.http2_max_frame_size {
            if !(16_384..=16_777_215).contains(&size) {
                config_bail!(
                    "config field `grpc.http2_max_frame_size` must be in [16384, 16777215], got {size}"
                );
            }
        }
        self.validate_logging()?;
        self.validate_tls()?;
        // Serve-time-only checks belong in the pre-deployment gate too —
        // config-check / validate_server_config run only this function:
        // - namespace: register_gie_metrics rejects it at server boot
        // - trusted_proxies: the CIDR parse fails when the HTTP server
        //   builds its extractor
        // - sample_ratio: handed unchecked to Sampler::TraceIdRatioBased
        //   (out-of-range silently never-samples)
        // - control_mode: a free-form string compared == "auto" at boot, so
        //   a typo silently disables the reconcile loop
        if !crate::metrics::prometheus::is_valid_metric_namespace(&self.metrics.metric_namespace) {
            config_bail!(
                "config field `metrics.metric_namespace` '{}' is not a valid Prometheus name segment",
                self.metrics.metric_namespace
            );
        }
        self.server.trusted_networks()?;
        for (field, ratio) in [
            ("telemetry.sample_ratio", self.telemetry.sample_ratio),
            (
                "telemetry.health_admin_sample_ratio",
                self.telemetry.health_admin_sample_ratio,
            ),
        ] {
            if !(0.0..=1.0).contains(&ratio) {
                config_bail!("config field `{field}` must be in [0, 1], got {ratio}");
            }
        }
        match self.orchestration.control_mode.as_str() {
            "explicit" | "auto" | "all" => {}
            other => config_bail!(
                "config field `orchestration.control_mode` must be \"explicit\", \"auto\" or \"all\", got \"{other}\""
            ),
        }
        // serde accepts protocol=http but it is not implemented this
        // period (gRPC only). Fail fast at startup instead of warning and
        // silently disabling telemetry entirely; the docs mark it reserved.
        if self.telemetry.enabled && self.telemetry.protocol == TelemetryProtocol::Http {
            config_bail!(
                "config field `telemetry.protocol`: `http` is not implemented this period \
                 (reserved); use `grpc` (default) or set telemetry.enabled=false"
            );
        }
        Ok(())
    }

    /// Logging rotation must name a supported strategy and, for every strategy
    /// that retains rotated archives, keep at least one. `backup_count: 0`
    /// makes daily/hourly cleanup delete each archive immediately and is
    /// rejected by the size appender at construction, so it fails startup
    /// instead of silently discarding logs. An unknown rotation used to fall
    /// back to "none" with only an eprintln invisible to `config-check`.
    fn validate_logging(&self) -> ConfigResult<()> {
        let retaining = match self.logging.rotation.as_str() {
            "none" => false,
            "size" | "daily" | "hourly" => true,
            other => config_bail!(
                "config field `logging.rotation` must be \"none\", \"size\", \"daily\" or \
                 \"hourly\", got \"{other}\""
            ),
        };
        if retaining && self.logging.backup_count == 0 {
            config_bail!(
                "config field `logging.backup_count` must be >= 1 when `logging.rotation` is \
                 \"{}\" (0 would delete every rotated log)",
                self.logging.rotation
            );
        }
        Ok(())
    }

    /// TLS/mTLS structural validation (both sides, same rules):
    /// cert/key must be set as a pair; `mtls_ca_path` requires the pair;
    /// TLS is mutually exclusive with a UDS bind; `tls_min_version` is
    /// "1.2" or "1.3" only. File contents are checked later at TLS store load.
    fn validate_tls(&self) -> ConfigResult<()> {
        tls::validate_tls_side(
            "server",
            self.server.tls_cert_path.as_deref(),
            self.server.tls_key_path.as_deref(),
            self.server.mtls_ca_path.as_deref(),
            self.server.tls_min_version.as_deref(),
            unix_socket_path(&self.server.host).is_some(),
        )?;
        let grpc_is_uds = unix_socket_path(&resolve_grpc_host(
            self.grpc.host.as_deref(),
            &self.server.host,
        ))
        .is_some();
        tls::validate_tls_side(
            "grpc",
            self.grpc.tls_cert_path.as_deref(),
            self.grpc.tls_key_path.as_deref(),
            self.grpc.mtls_ca_path.as_deref(),
            self.grpc.tls_min_version.as_deref(),
            grpc_is_uds,
        )?;
        Ok(())
    }
}
