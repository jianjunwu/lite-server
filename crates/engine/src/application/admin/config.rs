//! Model-version config reads and the etag-guarded PATCH pipeline, plus the
//! server-config view with per-leaf source attribution.
//!
//! Shared by the HTTP handlers and the gRPC admin RPCs.

use super::AdminUseCase;
use crate::config::content_etag;
use crate::error::AppError;
use serde_json::{json, Value};
use std::sync::Arc;

pub const REDACTED: &str = "***";

/// Subtree paths (dot-joined) replaced wholesale. List length is preserved
/// so clients can still show "N keys configured" without seeing the keys.
pub const REDACTED_SUBTREES: &[&str] = &["policies.auth.keys"];

/// Server config secrets: the literal secret leaf of every
/// `EndpointControl::Key` cell, plus telemetry OTLP auth headers (a
/// header→token map, redacted wholesale). The env-var NAME (`value_env`) and
/// file PATH (`value_file`) variants are not secrets and stay visible.
pub const SERVER_REDACTED_SUBTREES: &[&str] = &[
    "access_control.admin.http.value",
    "access_control.admin.grpc.value",
    "access_control.inference.http.value",
    "access_control.inference.grpc.value",
    "access_control.health.value",
    "openai_compact.auth.value",
    "telemetry.otlp_headers",
];

/// Leaf keys whose scalar value is redacted at any depth (*_key / *_secret,
/// case-insensitive).
fn is_secret_leaf(key: &str) -> bool {
    let k = key.to_ascii_lowercase();
    k.ends_with("_key") || k.ends_with("_secret")
}

fn redact_subtree(value: &Value) -> Value {
    match value {
        Value::Array(items) => json!(vec![REDACTED; items.len()]),
        _ => json!(REDACTED),
    }
}

/// True for null / empty object / empty array — a subtree that carries no
/// secret. Redacting it to "***" would falsely imply a configured secret
/// (and flip its source label to "file").
fn is_empty_value(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::Object(m) => m.is_empty(),
        Value::Array(a) => a.is_empty(),
        _ => false,
    }
}

/// Walk the tree in place, redacting secrets and recording each redacted
/// path (dot-joined; array elements as `path[i]`). `subtrees` lists
/// dot-joined paths replaced wholesale (see [`REDACTED_SUBTREES`] /
/// [`SERVER_REDACTED_SUBTREES`]); `*_key` / `*_secret` scalar leaves are
/// always redacted.
pub fn redact_tree(path: &str, value: &mut Value, redacted: &mut Vec<String>, subtrees: &[&str]) {
    match value {
        Value::Object(map) => {
            for (key, child) in map.iter_mut() {
                let child_path = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                if subtrees.contains(&child_path.as_str()) && !is_empty_value(child) {
                    *child = redact_subtree(child);
                    redacted.push(child_path);
                    continue;
                }
                if is_secret_leaf(key) && !child.is_object() && !child.is_array() {
                    *child = json!(REDACTED);
                    redacted.push(child_path);
                    continue;
                }
                // Header maps are secret carriers by design (warmup sample
                // Authorization, webhook tokens) — same policy as the server
                // side's telemetry.otlp_headers: mask every value, keep the
                // header names. Empty maps carry no secret.
                if key.eq_ignore_ascii_case("headers") {
                    if let Value::Object(headers) = child {
                        if !headers.is_empty() {
                            for v in headers.values_mut() {
                                *v = json!(REDACTED);
                            }
                            redacted.push(child_path);
                        }
                        continue;
                    }
                }
                redact_tree(&child_path, child, redacted, subtrees);
            }
        }
        Value::Array(items) => {
            for (i, item) in items.iter_mut().enumerate() {
                redact_tree(&format!("{path}[{i}]"), item, redacted, subtrees);
            }
        }
        _ => {}
    }
}

/// Does a value the server would have redacted hold the placeholder? Arrays
/// are redacted element-wise (`redact_subtree`), so any element counts.
fn holds_placeholder(value: &Value) -> bool {
    match value {
        Value::String(s) => s == REDACTED,
        Value::Array(items) => items.iter().any(holds_placeholder),
        _ => false,
    }
}

/// Path of the first value in `patch` that carries the redaction placeholder
/// in a position the server itself redacts, or `None`.
///
/// `GET /config` replaces every secret with `***` (see [`redact_tree`]). A
/// client that edits the returned tree and PATCHes it back would install that
/// literal string as the secret — and `***` is a public constant, so the
/// declared API-key gate would then accept it from any caller. The Web UI strips
/// the placeholder client-side (`ui/web/src/components/config/configDraft.ts`),
/// but that is not a server-side guarantee: curl, the Python SDK and the gRPC
/// `UpdateModelConfig` RPC all reach this code without it.
///
/// Mirrors exactly what `redact_tree` masks — the whole-value subtrees in
/// [`REDACTED_SUBTREES`], `*_key`/`*_secret` scalar leaves, and the values of
/// any `headers` map — so a legitimate value that merely looks unusual is not
/// caught.
fn redaction_placeholder_path(patch: &Value, path: &str) -> Option<String> {
    match patch {
        Value::Object(map) => {
            for (key, child) in map {
                let child_path = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                if REDACTED_SUBTREES.contains(&child_path.as_str()) {
                    if holds_placeholder(child) {
                        return Some(child_path);
                    }
                    continue;
                }
                if is_secret_leaf(key) && !child.is_object() && !child.is_array() {
                    if holds_placeholder(child) {
                        return Some(child_path);
                    }
                    continue;
                }
                if key.eq_ignore_ascii_case("headers") {
                    if let Value::Object(headers) = child {
                        for (name, value) in headers {
                            if holds_placeholder(value) {
                                return Some(format!("{child_path}.{name}"));
                            }
                        }
                        continue;
                    }
                }
                if let Some(hit) = redaction_placeholder_path(child, &child_path) {
                    return Some(hit);
                }
            }
            None
        }
        Value::Array(items) => {
            for (i, item) in items.iter().enumerate() {
                if let Some(hit) = redaction_placeholder_path(item, &format!("{path}[{i}]")) {
                    return Some(hit);
                }
            }
            None
        }
        _ => None,
    }
}

/// Shared core for the HTTP handler and the gRPC GetModelConfig RPC.
impl AdminUseCase {
    /// # Errors
    ///
    /// Returns [`AppError::ModelNotFound`] when neither the directory nor a
    /// loaded version exists, [`AppError::Config`] when the on-disk
    /// `config.yaml` is unparseable, and [`AppError::Io`] /
    /// [`AppError::Serialization`] on read or YAML→JSON conversion failures.
    pub async fn model_version_config_json(
        &self,
        model_name: &str,
        version: &str,
    ) -> Result<Value, AppError> {
        let dir = self.repo_path.join(model_name).join(version);
        let loaded = self.registry.get(model_name, Some(version));
        if !dir.is_dir() && loaded.is_none() {
            Err(AppError::ModelNotFound(format!("{model_name}/{version}")))?;
        }

        let (mut config, etag, has_file) = match tokio::fs::read(dir.join("config.yaml")).await {
            Ok(bytes) => {
                let yaml: serde_yaml::Value = serde_yaml::from_slice(&bytes).map_err(|e| {
                    AppError::Config(format!(
                        "invalid config.yaml for {model_name}/{version}: {e}"
                    ))
                })?;
                let value = serde_json::to_value(yaml)?;
                // An empty file parses as null — present it as an empty object.
                let value = if value.is_null() { json!({}) } else { value };
                (value, Some(content_etag(&bytes)), true)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (json!({}), None, false),
            Err(e) => return Err(AppError::Io(e)),
        };

        let mut redacted = Vec::new();
        redact_tree("", &mut config, &mut redacted, REDACTED_SUBTREES);

        Ok(json!({
            "model": model_name,
            "version": version,
            "config": config,
            "has_file": has_file,
            "redacted": redacted,
            "etag": etag,
            "loaded_at": loaded
                .and_then(|mv| mv.loaded_at)
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| d.as_secs()),
        }))
    }
}

fn attribute_sources(
    path: &str,
    effective: &Value,
    default: &Value,
    cli: &std::collections::BTreeSet<String>,
    out: &mut std::collections::BTreeMap<String, String>,
) {
    if let Value::Object(map) = effective {
        for (key, child) in map {
            let child_path = if path.is_empty() {
                key.clone()
            } else {
                format!("{path}.{key}")
            };
            let fallback = Value::Null;
            let default_child = default.get(key).unwrap_or(&fallback);
            attribute_sources(&child_path, child, default_child, cli, out);
        }
        return;
    }
    // Leaves (scalars, arrays, nulls) compare wholesale.
    let source = if cli.contains(path) {
        "cli"
    } else if effective == default {
        "default"
    } else {
        "file"
    };
    out.insert(path.to_string(), source.to_string());
}

/// Shared core for the HTTP handler and the gRPC GetServerConfig RPC.
///
/// Sources are attributed on the REDACTED tree so every row the client
/// renders has an exact `sources` entry; a redacted secret never equals the
/// default tree's null/empty placeholder, so configured secrets read "file".
impl AdminUseCase {
    /// # Errors
    ///
    /// Returns [`AppError::Internal`] when serializing the effective or the
    /// default config tree fails.
    pub fn server_config_json(&self) -> Result<Value, AppError> {
        let mut config = serde_json::to_value(&self.config)
            .map_err(|e| AppError::Internal(format!("config serialize: {e}")))?;
        let mut redacted = Vec::new();
        redact_tree("", &mut config, &mut redacted, SERVER_REDACTED_SUBTREES);

        let default = serde_json::to_value(crate::config::Config::default())
            .map_err(|e| AppError::Internal(format!("default config serialize: {e}")))?;
        let cli = self.cli_overrides.overridden_paths();
        let mut sources = std::collections::BTreeMap::new();
        attribute_sources("", &config, &default, &cli, &mut sources);

        Ok(json!({
            "config": config,
            "sources": sources,
            "redacted": redacted,
        }))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigPatchMode {
    /// Write, then run the lifecycle reload chain; roll the file back when
    /// the reload fails. The default.
    #[default]
    ApplyReload,
    /// Atomic write only; the in-memory config changes on the next reload.
    WriteOnly,
    /// Validate the merged result; nothing is written.
    DryRun,
}

impl ConfigPatchMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ApplyReload => "apply_reload",
            Self::WriteOnly => "write_only",
            Self::DryRun => "dry_run",
        }
    }
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigPatchRequest {
    /// RFC 7386 JSON merge-patch against the on-disk config.yaml tree.
    pub patch: Value,
    /// Optimistic-concurrency precondition: the etag from the last GET.
    #[serde(default)]
    pub if_match: Option<String>,
    /// Bypass the etag precondition (same convention as delete ?force=true).
    #[serde(default)]
    pub force: bool,
    #[serde(default)]
    pub mode: ConfigPatchMode,
}

/// PATCH failures that carry machine-readable extras the plain AppError
/// envelope cannot express (current_etag / rolled_back / warnings).
///
/// `#[non_exhaustive]`: downstream `match`es need a wildcard arm so new
/// variants can be added without a breaking change.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConfigPatchError {
    /// Plain errors (not found, io, …) mapped by the usual machinery.
    #[error("{0}")]
    App(#[source] AppError),
    /// etag precondition failed; carries the file's current etag.
    #[error("config.yaml changed since the provided etag")]
    Conflict { current_etag: Option<String> },
    /// The merged config is unusable; nothing was written.
    #[error("{message}")]
    Invalid {
        message: String,
        warnings: Vec<String>,
    },
    /// The reload after a successful write failed; carries whether the file
    /// rollback actually succeeded so the response never claims otherwise.
    /// `restored` reports whether the version was brought back up with the
    /// previous config — a false here means the model
    /// is NOT serving and needs manual intervention.
    #[error("reload failed: {message}")]
    ReloadFailed {
        message: String,
        rolled_back: bool,
        restored: bool,
    },
}

/// RFC 7386 JSON merge-patch: objects merge recursively, null deletes a key,
/// any non-object patch value replaces the target wholesale.
pub fn merge_patch(target: &mut Value, patch: &Value) {
    if !patch.is_object() {
        *target = patch.clone();
        return;
    }
    if !target.is_object() {
        *target = json!({});
    }
    let t = target.as_object_mut().unwrap_or_else(|| unreachable!());
    for (key, value) in patch.as_object().unwrap_or_else(|| unreachable!()) {
        if value.is_null() {
            t.remove(key);
        } else {
            merge_patch(t.entry(key.clone()).or_insert(Value::Null), value);
        }
    }
}

/// Top-level keys ModelConfig actually deserializes — anything else in the
/// file is silently ignored on load, so the PATCH response warns about it.
/// Derived from serialization so future fields stay covered automatically.
fn known_model_config_keys() -> std::collections::BTreeSet<String> {
    match serde_yaml::to_value(crate::config::ModelConfig::default()) {
        Ok(serde_yaml::Value::Mapping(m)) => m
            .into_iter()
            .filter_map(|(k, _)| k.as_str().map(String::from))
            .collect(),
        _ => Default::default(),
    }
}

/// Write bytes to `path` atomically: temp file in the same directory, fsync,
/// then rename (mirrors python/lite_server/profile/config_writer.py). The
/// temp name carries a per-process counter so concurrent writers never
/// share one inode, and the new file inherits the replaced file's
/// permissions (config.yaml may hold secrets — a PATCH must not widen them).
///
/// # Errors
///
/// Returns the underlying `std::io::Error` when creating, writing,
/// syncing, or renaming the temp file fails.
pub async fn atomic_write(path: &std::path::Path, bytes: &[u8]) -> std::io::Result<()> {
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("config.yaml");
    static TMP_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = TMP_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let tmp = path.with_file_name(format!(".{file_name}.{}.{seq}.tmp", std::process::id()));
    let write_result = async {
        let mut f = tokio::fs::File::create(&tmp).await?;
        tokio::io::AsyncWriteExt::write_all(&mut f, bytes).await?;
        tokio::io::AsyncWriteExt::flush(&mut f).await?;
        f.sync_all().await?;
        drop(f);
        #[cfg(unix)]
        if let Ok(meta) = tokio::fs::metadata(path).await {
            let _ = tokio::fs::set_permissions(&tmp, meta.permissions()).await;
        }
        tokio::fs::rename(&tmp, path).await
    }
    .await;
    if write_result.is_err() {
        let _ = tokio::fs::remove_file(&tmp).await;
    }
    write_result
}

/// Per-config-path write locks: serialize writers of the same file so the
/// etag re-check in `write_prepared` and the rename are one atomic
/// check-and-set. Weak entries so idle paths don't accumulate.
#[must_use]
pub fn config_write_lock(path: &std::path::Path) -> Arc<tokio::sync::Mutex<()>> {
    use dashmap::DashMap;
    use std::sync::Weak;
    lazy_static::lazy_static! {
        static ref LOCKS: DashMap<std::path::PathBuf, Weak<tokio::sync::Mutex<()>>> =
            DashMap::new();
    }
    let mut slot = LOCKS.entry(path.to_path_buf()).or_default();
    if let Some(lock) = slot.upgrade() {
        return lock;
    }
    let lock = Arc::new(tokio::sync::Mutex::new(()));
    *slot = Arc::downgrade(&lock);
    lock
}

/// A validated, not-yet-written patch.
pub struct PreparedPatch {
    path: std::path::PathBuf,
    /// Pre-write file bytes; None when the file did not exist.
    original: Option<Vec<u8>>,
    /// The etag this patch was validated against. Re-checked at write time
    /// (under the per-path lock) so a patch whose precondition was
    /// superseded between prepare and write conflicts instead of silently
    /// overwriting the intervening write. None = blind write (no if_match
    /// given, or force).
    expected_etag: Option<String>,
    merged_yaml: String,
    new_etag: String,
    warnings: Vec<String>,
    model: String,
    version: String,
    mode: ConfigPatchMode,
}

impl PreparedPatch {
    fn response(&self, reloaded: bool, extra_warnings: &[&str]) -> Value {
        let mut warnings = self.warnings.clone();
        warnings.extend(extra_warnings.iter().map(|s| s.to_string()));
        json!({
            "model": self.model,
            "version": self.version,
            "mode": self.mode.as_str(),
            "valid": true,
            "written": true,
            "reloaded": reloaded,
            "etag": self.new_etag,
            "warnings": warnings,
        })
    }

    /// Restore the file to its pre-write state (byte-exact; a file the patch
    /// created is removed). The .bak backup is kept either way. Failure is
    /// returned, not just logged — the caller must not claim a rollback
    /// that did not happen.
    async fn rollback(&self) -> Result<(), AppError> {
        let result = match &self.original {
            Some(bytes) => atomic_write(&self.path, bytes).await,
            None => tokio::fs::remove_file(&self.path).await,
        };
        result.map_err(|e| {
            tracing::error!(
                "config rollback failed for {}/{}: {} — restore config.yaml.bak manually",
                self.model,
                self.version,
                e
            );
            AppError::Internal(format!(
                "rollback failed for {}/{}: {e} — restore config.yaml.bak manually",
                self.model, self.version
            ))
        })
    }
}

pub enum PrepareOutcome {
    /// dry_run terminal report (no write).
    DryRun(Value),
    Ready(Box<PreparedPatch>),
}

/// Shared prepare phase for the PATCH: read the file tree, check the etag
/// precondition, merge the patch, serialize and validate the result.
impl AdminUseCase {
    /// # Errors
    ///
    /// Returns [`ConfigPatchError::App`] wrapping
    /// [`AppError::ModelNotFound`] for an unknown model/version or
    /// [`AppError::Io`] on read failure, [`ConfigPatchError::Invalid`] when
    /// the patch is not an object, echoes a redaction placeholder, the
    /// existing file is unparseable, or the merged config fails validation
    /// (non-dry-run), and [`ConfigPatchError::Conflict`] when `if_match`
    /// does not match the current etag.
    pub async fn prepare_config_patch(
        &self,
        model_name: &str,
        version: &str,
        req: &ConfigPatchRequest,
    ) -> Result<PrepareOutcome, ConfigPatchError> {
        let dir = self.repo_path.join(model_name).join(version);
        if !dir.is_dir() && self.registry.get(model_name, Some(version)).is_none() {
            return Err(ConfigPatchError::App(AppError::ModelNotFound(format!(
                "{model_name}/{version}"
            ))));
        }
        if !req.patch.is_object() {
            return Err(ConfigPatchError::Invalid {
                message: "patch must be a JSON object (RFC 7386 merge-patch)".to_string(),
                warnings: vec![],
            });
        }

        // A patch echoing back what `GET /config` redacted would install `***` as
        // the secret (see `redaction_placeholder_path`). Rejected before the merge
        // so the message can name the field, and so a dry-run reports it too.
        if let Some(field) = redaction_placeholder_path(&req.patch, "") {
            return Err(ConfigPatchError::Invalid {
                message: format!(
                "patch sets `{field}` to `{REDACTED}`, which is the placeholder GET returns in \
                 place of a secret rather than a secret itself — a merge-patch leaves omitted \
                 fields untouched, so omit this one (or send the real value)"
            ),
                warnings: vec![],
            });
        }

        let path = dir.join("config.yaml");
        let original: Option<Vec<u8>> = match tokio::fs::read(&path).await {
            Ok(bytes) => Some(bytes),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(ConfigPatchError::App(AppError::Io(e))),
        };
        let current_etag = original.as_deref().map(content_etag);

        if !req.force {
            if let Some(if_match) = &req.if_match {
                if Some(if_match.as_str()) != current_etag.as_deref() {
                    return Err(ConfigPatchError::Conflict { current_etag });
                }
            }
        }

        // Merge against the on-disk tree — never the in-memory ModelConfig
        // (invariant: memory state is produced by load/reload only).
        let mut tree: Value = match &original {
            Some(bytes) => {
                let yaml: serde_yaml::Value =
                    serde_yaml::from_slice(bytes).map_err(|e| ConfigPatchError::Invalid {
                        message: format!(
                            "existing config.yaml is unparseable, refusing to patch: {e}"
                        ),
                        warnings: vec![],
                    })?;
                let value = serde_json::to_value(yaml)
                    .map_err(AppError::from)
                    .map_err(ConfigPatchError::App)?;
                if value.is_null() {
                    json!({})
                } else {
                    value
                }
            }
            None => json!({}),
        };
        merge_patch(&mut tree, &req.patch);

        let merged_yaml = serde_yaml::to_string(&tree).map_err(|e| {
            ConfigPatchError::App(AppError::Internal(format!("yaml serialize: {e}")))
        })?;

        // Warnings before validation so a dry-run of an invalid config still
        // reports unknown keys alongside the parse error.
        let mut warnings: Vec<String> = Vec::new();
        if let Value::Object(map) = &tree {
            let known = known_model_config_keys();
            for key in map.keys() {
                if !known.contains(key) {
                    warnings.push(format!(
                        "unknown key `{key}` is not a ModelConfig field and is ignored on load"
                    ));
                }
            }
        }

        if let Err(e) = crate::config::validate_model_config_yaml(&merged_yaml) {
            if req.mode == ConfigPatchMode::DryRun {
                let mut w = vec![format!("merged config is invalid: {e}")];
                w.extend(warnings);
                return Ok(PrepareOutcome::DryRun(json!({
                    "model": model_name,
                    "version": version,
                    "mode": req.mode.as_str(),
                    "valid": false,
                    "written": false,
                    "reloaded": false,
                    "etag": current_etag,
                    "warnings": w,
                })));
            }
            return Err(ConfigPatchError::Invalid {
                message: format!("merged config is invalid: {e}"),
                warnings,
            });
        }

        if req.mode == ConfigPatchMode::DryRun {
            return Ok(PrepareOutcome::DryRun(json!({
                "model": model_name,
                "version": version,
                "mode": req.mode.as_str(),
                "valid": true,
                "written": false,
                "reloaded": false,
                "etag": current_etag,
                "warnings": warnings,
            })));
        }

        let new_etag = content_etag(merged_yaml.as_bytes());
        Ok(PrepareOutcome::Ready(Box::new(PreparedPatch {
            path,
            original,
            // Re-checked at write time; force and absent if_match mean blind write.
            expected_etag: if !req.force && req.if_match.is_some() {
                current_etag
            } else {
                None
            },
            merged_yaml,
            new_etag,
            warnings,
            model: model_name.to_string(),
            version: version.to_string(),
            mode: req.mode,
        })))
    }
}

/// Persist a prepared patch: back up the current file, then atomically swap.
/// Holds the per-path lock across the etag re-check and the rename so two
/// patches validated against the same etag cannot both land (lost update).
///
/// # Errors
///
/// Returns [`ConfigPatchError::Conflict`] when the etag changed since
/// prepare, and [`ConfigPatchError::App`] wrapping [`AppError::Io`] when
/// the backup write or the atomic rename fails.
pub async fn write_prepared(prepared: &PreparedPatch) -> Result<(), ConfigPatchError> {
    let lock = config_write_lock(&prepared.path);
    let _guard = lock.lock().await;

    if let Some(expected) = &prepared.expected_etag {
        let current: Option<String> = match tokio::fs::read(&prepared.path).await {
            Ok(bytes) => Some(content_etag(&bytes)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(ConfigPatchError::App(AppError::Io(e))),
        };
        if current.as_deref() != Some(expected.as_str()) {
            return Err(ConfigPatchError::Conflict {
                current_etag: current,
            });
        }
    }

    if let Some(bytes) = &prepared.original {
        let bak = prepared.path.with_file_name("config.yaml.bak");
        tokio::fs::write(&bak, bytes)
            .await
            .map_err(|e| ConfigPatchError::App(AppError::Io(e)))?;
        // The .bak preserves pre-rotation secrets — never leave it more
        // permissive than the file it backs up.
        #[cfg(unix)]
        if let Ok(meta) = tokio::fs::metadata(&prepared.path).await {
            let _ = tokio::fs::set_permissions(&bak, meta.permissions()).await;
        }
    }
    atomic_write(&prepared.path, prepared.merged_yaml.as_bytes())
        .await
        .map_err(|e| ConfigPatchError::App(AppError::Io(e)))
}

/// Fold the reload outcome into the PATCH response. The write already
/// happened; a failed reload rolls the file back to its pre-write bytes.
///
/// # Errors
///
/// Returns [`ConfigPatchError::ReloadFailed`] when the reload errored —
/// after a best-effort rollback and service restore — carrying whether the
/// file was rolled back and the previous config restored.
pub async fn finish_apply_reload(
    worker_manager: &crate::worker::WorkerManager,
    prepared: PreparedPatch,
    reload: Result<bool, AppError>,
) -> Result<Value, ConfigPatchError> {
    match reload {
        Ok(true) => Ok(prepared.response(true, &[])),
        Ok(false) => Ok(prepared.response(
            false,
            &["version not loaded; written to disk only, a later load picks it up"],
        )),
        Err(e) => {
            match prepared.rollback().await {
                Ok(()) => {
                    // The rollback is itself a control-plane write —
                    // record it so the watcher does not fire a reload for
                    // the restored bytes. (A patch-created file rolls back
                    // to absence; there is no content etag to record.)
                    if let Some(bytes) = &prepared.original {
                        worker_manager.note_config_write(&prepared.path, content_etag(bytes));
                    }
                    // Service recovery: the failed reload left the
                    // version Failed with no workers. The file is back to
                    // the pre-patch bytes, so a recovering reload brings the
                    // version back up with the previous config — Rust- and
                    // Python-side consistent (workers read config.yaml from
                    // disk at startup, which is why the restore must run
                    // AFTER the rollback, not inside the first reload).
                    let restored = match worker_manager
                        .reload_model(&prepared.model, Some(&prepared.version))
                        .await
                    {
                        Ok(_) => true,
                        Err(re) => {
                            tracing::error!(
                                model = %prepared.model, version = %prepared.version,
                                error = %re,
                                "service restore after config rollback failed; \
                                 the version is not serving"
                            );
                            false
                        }
                    };
                    Err(ConfigPatchError::ReloadFailed {
                        message: if restored {
                            format!("{e}; service restored with the previous config")
                        } else {
                            format!("{e}; service restore failed — the version is not serving")
                        },
                        rolled_back: true,
                        restored,
                    })
                }
                Err(rb) => Err(ConfigPatchError::ReloadFailed {
                    message: format!(
                        "{e}; rollback also failed: {rb} — config.yaml left in the patched state"
                    ),
                    rolled_back: false,
                    restored: false,
                }),
            }
        }
    }
}

/// Shared core for the HTTP PATCH handler and the gRPC UpdateModelConfig RPC.
/// The response carries status/etag/warnings only — never the patch content,
/// so patched secrets are not echoed back.
impl AdminUseCase {
    /// # Errors
    ///
    /// Any error from [`Self::prepare_config_patch`],
    /// [`write_prepared`], or [`finish_apply_reload`].
    pub async fn model_version_config_patch(
        &self,
        model_name: &str,
        version: &str,
        req: &ConfigPatchRequest,
    ) -> Result<Value, ConfigPatchError> {
        let prepared = match self.prepare_config_patch(model_name, version, req).await? {
            PrepareOutcome::DryRun(report) => return Ok(report),
            PrepareOutcome::Ready(p) => p,
        };
        write_prepared(&prepared).await?;
        // Record the write so the file watcher recognizes the echo of this
        // atomic rename as control-plane-originated; the reload decision belongs
        // to this PATCH's mode, not to the watcher.
        self.worker_manager
            .note_config_write(&prepared.path, prepared.new_etag.clone());
        if req.mode == ConfigPatchMode::WriteOnly {
            return Ok(prepared.response(
                false,
                &["written to disk; the in-memory config changes on the next reload"],
            ));
        }
        let reload = self
            .worker_manager
            .reload_model_without_recovery(model_name, Some(version))
            .await;
        finish_apply_reload(&self.worker_manager, *prepared, reload).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The Display text is the log/audit rendering of each failure — pin it.
    /// The adapters render their own wire messages from the structured
    /// fields, so these strings never reach the wire directly.
    #[test]
    fn config_patch_error_display_and_source() {
        use std::error::Error;

        let app = ConfigPatchError::App(AppError::ModelNotFound("m".to_string()));
        assert_eq!(app.to_string(), "model not found: m");
        assert_eq!(
            app.source().map(|s| s.to_string()),
            Some("model not found: m".to_string())
        );

        let conflict = ConfigPatchError::Conflict {
            current_etag: Some("abc".to_string()),
        };
        assert_eq!(
            conflict.to_string(),
            "config.yaml changed since the provided etag"
        );
        assert!(conflict.source().is_none());

        let invalid = ConfigPatchError::Invalid {
            message: "bad key".to_string(),
            warnings: vec![],
        };
        assert_eq!(invalid.to_string(), "bad key");
        assert!(invalid.source().is_none());

        let reload = ConfigPatchError::ReloadFailed {
            message: "boom".to_string(),
            rolled_back: true,
            restored: false,
        };
        assert_eq!(reload.to_string(), "reload failed: boom");
        assert!(reload.source().is_none());
    }
}
