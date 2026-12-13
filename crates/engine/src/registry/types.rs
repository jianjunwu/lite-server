use ids::{ModelId, VersionId, WorkerId};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;
use std::time::SystemTime;

/// Serde adapters that keep the `ModelId`/`VersionId` invariants without
/// teaching the dependency-free `ids` crate about serde. The wire/snapshot
/// representation stays a plain JSON string.
mod id_serde {
    use super::{ModelId, VersionId, WorkerId};
    use serde::de::Error as _;
    use serde::{Deserialize, Deserializer, Serializer};

    pub mod model {
        use super::*;

        pub fn serialize<S: Serializer>(value: &ModelId, serializer: S) -> Result<S::Ok, S::Error> {
            serializer.serialize_str(value.as_str())
        }

        pub fn deserialize<'de, D: Deserializer<'de>>(
            deserializer: D,
        ) -> Result<ModelId, D::Error> {
            let raw = String::deserialize(deserializer)?;
            ModelId::try_new(raw).map_err(D::Error::custom)
        }
    }

    pub mod version {
        use super::*;

        pub fn serialize<S: Serializer>(
            value: &VersionId,
            serializer: S,
        ) -> Result<S::Ok, S::Error> {
            serializer.serialize_str(value.as_str())
        }

        pub fn deserialize<'de, D: Deserializer<'de>>(
            deserializer: D,
        ) -> Result<VersionId, D::Error> {
            let raw = String::deserialize(deserializer)?;
            VersionId::try_new(raw).map_err(D::Error::custom)
        }
    }

    pub mod worker {
        use super::*;

        pub fn serialize<S: Serializer>(
            value: &WorkerId,
            serializer: S,
        ) -> Result<S::Ok, S::Error> {
            serializer.serialize_u32(value.as_u32())
        }

        pub fn deserialize<'de, D: Deserializer<'de>>(
            deserializer: D,
        ) -> Result<WorkerId, D::Error> {
            u32::deserialize(deserializer).map(WorkerId::new)
        }
    }
}

/// Explicit lifecycle state machine for a model version.
///
/// ```text
/// Pending ──spawn──▶ Loading ──handshake──▶ WarmingUp ──ok──▶ Ready ◀──▶ Impaired
///                      │                         │                ▲            │
///                      │                         └──fail──▶ Failed       (coordinator
///                      └──load failure──▶ Failed                  reconciles)
///                                                                              │
///                                                         all workers gone ──▶ Degraded
/// ```
///
/// `WarmingUp`: workers have handshaked but the model is still being
/// warmed with dummy inference — it is NOT serving and must not receive
/// traffic (warmup blocks readiness). On success it transitions to
/// `Ready`; a warmup failure lands in `Failed` with `last_failure` set, just
/// like a load failure.
///
/// `Failed` is only set during load/warmup (startup crash / timeout / warmup
/// failure); runtime worker loss is `Impaired` while at least one worker still
/// serves, and `Degraded` once none does (outlier ejection auto-recovers from
/// either). The status coordinator is the sole writer of the
/// `Ready`/`Impaired`/`Degraded` transitions at runtime;
/// `Loading`→`WarmingUp`→`Ready` stays event-driven in the load path.
///
/// Serving axis — the only question request gates should ask: `Ready |
/// Impaired`. Use [`VersionStatus::is_serving`] rather than writing the match
/// by hand, and do not treat `Degraded` as "still takes traffic": conflating
/// the two is what previously made a single ejected worker 503 an entire model
/// while every readiness surface reported it serving.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VersionStatus {
    /// Registered, workers not yet spawned.
    Pending,
    /// Workers spawning / model weights loading.
    Loading,
    /// Workers handshaked; running warmup dummy inference before serving.
    /// NOT serving — excluded from readiness/routing until it reaches `Ready`.
    WarmingUp,
    /// All workers healthy, serving traffic.
    Ready,
    /// Serving with SOME workers ejected (circuit open). Requests are accepted
    /// and routing skips the impaired workers; the circuit's half-open probe
    /// recovers the slot lazily. This is the ordinary outcome of the outlier
    /// breaker, so it must keep taking traffic — refusing it would 503 the
    /// whole model because one worker tripped.
    Impaired,
    /// NOT serving: no worker is left in rotation (all ejected or dead). The
    /// outlier breaker cannot recover this by itself, so requests are refused
    /// until a replacement worker is up.
    Degraded,
    /// Load/warmup failed; does not accept requests.
    Failed,
    /// Unload in progress.
    Unloading,
}

impl VersionStatus {
    /// True when this version can serve requests: `Ready` (all workers
    /// healthy) or `Impaired` (some ejected, the rest still taking traffic).
    ///
    /// Single source of truth for the serving axis — request gates, readiness
    /// rollups, the gRPC health mapping and `routing_pick` must all agree, or a
    /// version reports one thing to an orchestrator and does another to a
    /// client.
    pub fn is_serving(self) -> bool {
        matches!(self, VersionStatus::Ready | VersionStatus::Impaired)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ModelType {
    LitAPI,
    Ensemble,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelEntry {
    #[serde(with = "id_serde::model")]
    pub name: ModelId,
    /// Internal map key: versions are keyed by the raw string so lookups do
    /// not re-validate; the value carries the typed identity.
    pub versions: HashMap<String, ModelVersion>,
    pub load_policy: LoadPolicy,
    pub max_loaded_versions: Option<usize>,
    /// Desired traffic weights per version. Survives version reload:
    /// `register` initializes `ModelVersion.weight` from this map.
    #[serde(default)]
    pub weights: HashMap<String, u32>,
    /// `orchestration.models[].default_version` as configured. The active
    /// pointer normally already is this version, so the value is only consulted
    /// when something removes the active version (`ModelRegistry::remove`) —
    /// there it distinguishes the operator's declared intent from an arbitrary
    /// co-loaded version.
    #[serde(default)]
    pub default_version: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum LoadPolicy {
    #[default]
    Explicit,
    All,
    Latest,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelVersion {
    #[serde(with = "id_serde::version")]
    pub version: VersionId,
    pub status: VersionStatus,
    pub config: crate::config::ModelConfig,
    pub model_type: ModelType,
    /// Runtime that executes this version, kept in sync with
    /// `config.backend` at registration.
    pub backend: crate::domain::BackendKind,
    /// Capabilities advertised by the version's workers, intersected across
    /// every worker. `None` means no worker has declared them (ensemble, or a
    /// version that has not handshaken yet); request gates only apply once a
    /// handshake has recorded a set.
    #[serde(default)]
    pub capabilities: Option<crate::domain::CapabilitySet>,
    /// Tensor input/output metadata advertised by the version's workers at
    /// handshake, surfaced on the KServe model-metadata endpoints. `None`
    /// means no worker declared any (ensemble, a version that has not
    /// handshaken yet, or workers advertising nothing); the endpoints then
    /// return empty arrays. Multi-worker merge policy lives in
    /// [`super::ModelRegistry::record_worker_metadata`].
    #[serde(default)]
    pub metadata: Option<crate::domain::WorkerMetadata>,
    pub model_dir: PathBuf,
    pub workers: Vec<WorkerInfo>,
    /// When the version first entered `Ready` (handshake completed). `None`
    /// while still Pending/Loading and preserved across any transition.
    #[serde(default)]
    pub loaded_at: Option<SystemTime>,
    /// Last time a request was routed to this version (coarse, 1s granularity;
    /// see [`super::ModelRegistry::touch_last_used`]). Drives LRU eviction.
    #[serde(default)]
    pub last_used_at: Option<SystemTime>,
    /// Traffic weight for weighted/canary routing. 0 = no weighted
    /// traffic (bare requests then fall back to the active version).
    #[serde(default)]
    pub weight: u32,
    /// KServe ModelStatus semantics: human-readable reason the version
    /// entered `Failed` (load crash, timeout, or warmup failure). Cleared on a
    /// successful load. Surfaced to `/health` and metrics for diagnosis.
    #[serde(default)]
    pub last_failure: Option<String>,
    #[serde(default)]
    pub policies: crate::config::ModelPolicies,
    /// Cached per-version CORS policy (Arc for cheap hot-path clone).
    /// ACAO depends on the request Origin so it cannot be pre-built into a
    /// HeaderMap; the `cors_middleware` reads this and reflects the matched
    /// origin. `#[serde(skip)]`: a Rust-side cache, never serialized.
    #[serde(skip)]
    pub cors: Option<std::sync::Arc<crate::config::CorsPolicy>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerInfo {
    #[serde(with = "id_serde::worker")]
    pub worker_id: WorkerId,
    pub device: String,
    pub endpoint: String,
    pub pid: Option<u32>,
    pub status: WorkerStatus,
    /// Reserved worker capacity report (cost units / available
    /// slots) for state-aware load scoring. Server-side only — the Python
    /// worker never sends it; populated from `ModelConfig` when present, else
    /// `None`. Not consumed this period (define-only).
    #[serde(default)]
    pub capacity: Option<WorkerCapacity>,
}

/// Reserved capacity fields a worker/reporter MAY supply for
/// state-aware routing. Define-only this period — parsed/recorded nowhere yet.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkerCapacity {
    /// Relative cost weight of one inference on this worker.
    pub cost_units: Option<u32>,
    /// Free scheduling slots currently advertised (e.g. KV-cache free slots).
    pub available_slots: Option<u32>,
}

/// Lifecycle state of a single worker slot. `#[non_exhaustive]`: new states
/// may be added, so downstream `match`es need a wildcard arm. Routing treats
/// anything other than `Ready` as not routable, so an unknown future state
/// must fail closed rather than be assumed servable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum WorkerStatus {
    Starting,
    Ready,
    Busy,
    Stopped,
}

impl ModelEntry {
    pub fn new(name: ModelId) -> Self {
        Self {
            name,
            versions: HashMap::new(),
            load_policy: LoadPolicy::default(),
            max_loaded_versions: None,
            weights: HashMap::new(),
            default_version: None,
        }
    }
}

/// One model version's health summary (server-wide status rollup).
#[derive(Debug, Clone)]
pub struct ServerStatusEntry {
    pub name: ModelId,
    pub version: VersionId,
    pub status: VersionStatus,
    pub workers: usize,
    pub loaded_at: Option<SystemTime>,
    /// Last failure reason when `status == Failed` (KServe ModelStatus).
    pub last_failure: Option<String>,
}

/// Server-wide health rollup consumed by the /health, /readyz and /startupz
/// handlers and the gRPC Health sync. Built by
/// [`crate::registry::ModelRegistry::server_status`]; sorted by (name,
/// version) for deterministic output.
#[derive(Debug, Clone, Default)]
pub struct ServerStatus {
    pub entries: Vec<ServerStatusEntry>,
}

impl ServerStatus {
    /// Any version able to serve traffic (`Ready` or `Impaired`).
    pub fn has_serving(&self) -> bool {
        self.entries.iter().any(|e| e.status.is_serving())
    }

    /// Versions still initializing (Pending / Loading / WarmingUp), as
    /// (name, version). `WarmingUp` counts as initializing so the
    /// startup probe (`/startupz`) stays 503 until warmup completes — a slow
    /// warmup must never trip liveness, and readiness must not turn green.
    pub fn initializing(&self) -> Vec<(String, String)> {
        self.entries
            .iter()
            .filter(|e| {
                matches!(
                    e.status,
                    VersionStatus::Pending | VersionStatus::Loading | VersionStatus::WarmingUp
                )
            })
            .map(|e| (e.name.to_string(), e.version.to_string()))
            .collect()
    }

    /// Versions that terminated in `Failed` (load/warmup failure), as
    /// (name, version). The startup probe uses this to distinguish "nothing
    /// serves because a load failed" from "still loading".
    pub fn failed(&self) -> Vec<(String, String)> {
        self.entries
            .iter()
            .filter(|e| e.status == VersionStatus::Failed)
            .map(|e| (e.name.to_string(), e.version.to_string()))
            .collect()
    }

    /// Names of models with at least one serving version (deduped).
    pub fn serving_model_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .entries
            .iter()
            .filter(|e| e.status.is_serving())
            .map(|e| e.name.to_string())
            .collect();
        names.dedup(); // entries sorted by name, so dedup suffices
        names
    }
}
