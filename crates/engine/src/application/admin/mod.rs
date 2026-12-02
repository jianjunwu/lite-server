//! Admin control-plane use cases shared by the HTTP and gRPC adapters.
//!
//! Repository lifecycle (delete/retire/drift), the upload and download
//! pipeline, the model/server config reads and patches, and the server
//! health/readiness aggregation live here so both transports run one
//! implementation and neither reaches through the other's handler module.
//! Transport adapters render the results; this module carries no axum or
//! tonic types.

mod config;
mod downloads;
mod health;
mod lifecycle;
mod openai;
mod uploads;

pub use config::{
    atomic_write, config_write_lock, finish_apply_reload, merge_patch, redact_tree, write_prepared,
    ConfigPatchError, ConfigPatchMode, ConfigPatchRequest, PrepareOutcome, PreparedPatch, REDACTED,
    REDACTED_SUBTREES, SERVER_REDACTED_SUBTREES,
};
pub use downloads::{run_pack, DownloadCleanup, DownloadSource, FileEntryInfo};
pub use health::{HealthSummary, ModelHealth, Readiness, VersionHealth};
pub use lifecycle::{
    configured_versions, dir_size_bytes, remove_linked_artifacts, remove_model_artifacts,
    versions_to_delete_keep, DriftDiskEntry, DriftMissingEntry,
};
pub use openai::{OpenAiModelDetail, OpenAiModelSummary};
pub use uploads::{
    acquire_file_op_permit, commit_staging, declared_unpacked_bytes, enforce_unpacked_size_cap,
    finalize_upload, model_op_lock, retain_artifact, run_unpack, version_op_lock, StagedUploadFile,
    StagingGuard, UploadOutcome,
};

use crate::config::{CliOverrides, Config};
use crate::registry::ModelRegistry;
use crate::worker::WorkerManager;
use std::path::PathBuf;
use std::sync::Arc;

/// Control-plane use case handle.
///
/// A narrow, transport-neutral dependency view over the composition state:
/// the registry and worker supervisor, the resolved config, the repository
/// root, and the CLI overrides used for server-config source attribution.
/// Adapters build one per call from their composition state, so fields
/// injected after construction (CLI overrides) are always current.
#[derive(Clone)]
pub struct AdminUseCase {
    pub(crate) registry: Arc<ModelRegistry>,
    pub(crate) worker_manager: Arc<WorkerManager>,
    pub(crate) config: Config,
    pub(crate) repo_path: PathBuf,
    pub(crate) cli_overrides: CliOverrides,
}

impl AdminUseCase {
    #[must_use]
    pub fn new(
        registry: Arc<ModelRegistry>,
        worker_manager: Arc<WorkerManager>,
        config: Config,
        repo_path: PathBuf,
        cli_overrides: CliOverrides,
    ) -> Self {
        Self {
            registry,
            worker_manager,
            config,
            repo_path,
            cli_overrides,
        }
    }

    /// F-03: every declared model auth policy, for the unknown-model gate —
    /// a probe that fails model resolution must not distinguish "no such
    /// model" from "no credentials" when any model declares `policies.auth`.
    pub fn all_auth_policies(&self) -> Vec<crate::config::AuthPolicy> {
        self.registry.all_auth_policies()
    }
}
