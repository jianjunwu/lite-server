// API response types, mirrored from lite-server handlers
// (src/http/handlers/admin.rs, health.rs; src/metrics/aggregator.rs).

export interface InstanceInfo {
  id: string;
  name: string;
  base_url: string;
  has_admin_key: boolean;
  readonly: boolean;
  /** Caller's role on this instance after per-instance grants (BFF-annotated). */
  effective_role?: 'viewer' | 'operator' | 'admin';
}

export interface ServerInfo {
  server: string;
  version: string;
  loaded_models: string[];
}

export interface HealthVersionEntry {
  version: string;
  status: string;
  workers: number;
  loaded_at: number | null;
  last_failure: string | null;
}

export interface HealthModelEntry {
  name: string;
  active_version: string | null;
  versions: HealthVersionEntry[];
}

export interface HealthSummary {
  status: 'ready' | 'not_ready';
  models: HealthModelEntry[];
}

export interface ModelListItem {
  name: string;
  version: string;
  status: string;
  model_type: string;
  workers: number;
}

export interface ModelList {
  models: ModelListItem[];
}

export interface VersionInfo {
  version: string;
  status: string;
  active: boolean;
  weight: number;
  workers: { ready: number; total: number };
  loaded_at: number | null;
  /** False for versions present in the repository but not loaded (merged view). */
  loaded?: boolean;
}

// POST /v2/repository/index — on-disk scan, includes models that are not
// loaded. One row per version; .lma artifacts report version: null.
export interface RepoIndexEntry {
  name: string;
  version: string | null;
  path: string;
  has_config: boolean;
  type: string;
  artifact_source?: string;
}

export interface RepoIndexResponse {
  models: RepoIndexEntry[];
}

/** GET /v2/repository/drift — configured versions absent on disk. */
export interface DriftMissingEntry {
  model: string;
  version: string;
}

/** On-disk versions nothing references, with retire-decision hints. */
export interface DriftDiskEntry {
  model: string;
  version: string;
  size_bytes: number;
  ensemble_referenced: boolean;
}

export interface RepositoryDriftResponse {
  configured_missing: DriftMissingEntry[];
  on_disk_unconfigured: DriftDiskEntry[];
}

export interface VersionsResponse {
  name: string;
  active_version: string | null;
  versions: VersionInfo[];
}

export interface ReadyResponse {
  name: string;
  version: string | null;
  ready: boolean;
  active_version: string | null;
}

export interface WorkerHealth {
  worker_id: number;
  healthy: boolean;
  ejected: boolean;
}

export interface ModelHealth {
  name: string;
  version: string;
  healthy_workers: number;
  total_workers: number;
  workers: WorkerHealth[];
}

/** One captured worker stderr line. `worker_id` is present when the request
 * did not filter to a single worker. */
export interface WorkerLogLine {
  seq: number;
  level: 'ERROR' | 'WARN' | 'INFO' | 'DEBUG' | string;
  text: string;
  worker_id?: number;
}

/** GET /v2/models/{model}/versions/{version}/logs */
export interface WorkerLogsResponse {
  model: string;
  version: string;
  worker_id: number | null;
  lines: WorkerLogLine[];
}

export interface TimelineEntry {
  timestamp: number;
  qps: number;
  p99_ms: number;
  queue_depth: number;
  active_workers: number;
  active_streams: number;
  // Extension fields — optional: instances older than the schema omit
  // them entirely (UI shows "unsupported"); tokens_per_s is null until the
  // model reports tokens via the worker callback channel.
  in_flight?: number;
  worker_saturation?: number;
  ttft_p99_ms?: number;
  tbt_p99_ms?: number;
  stream_bytes_per_s?: number;
  tokens_per_s?: number | null;
  rss_mb?: number;
  cpu_percent?: number;
  retries_per_s?: number;
  ejections_per_s?: number;
}

export interface TimelineSnapshot {
  model: string;
  version: string;
  entries: TimelineEntry[];
}

export interface TimelineAllResponse {
  snapshots: TimelineSnapshot[];
}

export interface AlertItem {
  model: string;
  version: string;
  rule: string;
  message: string;
  severity: 'warning' | 'critical';
  timestamp: number;
  value: number;
  threshold: number;
}

export interface AlertsResponse {
  alerts: AlertItem[];
}

/** latest worker-reported accelerator reading per device
 * (GET /metrics/accelerator). Value fields are null when the model did not
 * report that field; the array itself is empty until any model reports. */
export interface AcceleratorReading {
  device: string;
  accel: string;
  utilization_percent: number | null;
  memory_used_bytes: number | null;
  memory_total_bytes: number | null;
  temperature_celsius: number | null;
  /** Epoch seconds of the last report carrying this device. */
  updated_at: number;
}
