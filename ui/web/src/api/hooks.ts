import { useMemo } from 'react';
import { useQuery } from '@tanstack/react-query';
import { ApiError, apiFetch, apiFetchWithHeaders, bffFetch } from './client';
import { mergeModelList, mergeVersionList, type MergedModel, type MergedVersions } from './merge';
import type {
  AcceleratorReading,
  AlertsResponse,
  HealthSummary,
  InstanceInfo,
  ModelHealth,
  ModelList,
  ReadyResponse,
  RepoIndexResponse,
  RepositoryDriftResponse,
  ServerInfo,
  TimelineAllResponse,
  TimelineSnapshot,
  VersionsResponse,
  WorkerLogsResponse,
} from './types';

export function useInstances() {
  return useQuery({
    queryKey: ['bff', 'instances'],
    queryFn: () => bffFetch<{ instances: InstanceInfo[] }>('/api/instances'),
    refetchInterval: 30_000,
  });
}

/** Display name of the current instance for breadcrumbs: resolved from the
 * BFF instance list by the ?i= pin. */
export function useInstanceName(instanceId: string | null): string | null {
  const { data } = useInstances();
  if (!instanceId) return null;
  return data?.instances.find((i) => i.id === instanceId)?.name ?? null;
}

export function useServerInfo(instanceId: string | null) {
  return useQuery({
    queryKey: [instanceId, 'info'],
    queryFn: () => apiFetch<ServerInfo>(instanceId!, '/info'),
    enabled: instanceId !== null,
    retry: 1,
  });
}

export function useHealthSummary(instanceId: string | null) {
  return useQuery({
    queryKey: [instanceId, 'health'],
    queryFn: () => apiFetch<HealthSummary>(instanceId!, '/health'),
    enabled: instanceId !== null,
    refetchInterval: 10_000,
    retry: 1,
  });
}

export function useModels(instanceId: string | null) {
  return useQuery({
    queryKey: [instanceId, 'models'],
    queryFn: () => apiFetch<ModelList>(instanceId!, '/v2/models'),
    enabled: instanceId !== null,
    refetchInterval: 10_000,
  });
}

export function useVersions(instanceId: string | null, model: string, active = true) {
  return useQuery({
    queryKey: [instanceId, 'versions', model],
    queryFn: async (): Promise<VersionsResponse | null> => {
      try {
        return await apiFetch<VersionsResponse>(instanceId!, `/v2/models/${encodeURIComponent(model)}/versions`);
      } catch (err) {
        // Nothing loaded 404s here — that is a state (unloaded), not an error.
        if (err instanceof ApiError && err.status === 404) return null;
        throw err;
      }
    },
    // An empty model would poll /v2/models//versions (404) forever. `active`
    // lets the models page skip the runtime probe for collapsed/unloaded
    // cards (the repository scan already supplies their rows).
    enabled: instanceId !== null && model !== '' && active,
    refetchInterval: 10_000,
  });
}

/** On-disk repository scan (POST is the KServe shape; the call is read-only). */
export function useRepoIndex(instanceId: string | null) {
  return useQuery({
    queryKey: [instanceId, 'repo-index'],
    queryFn: () => apiFetch<RepoIndexResponse>(instanceId!, '/v2/repository/index', { method: 'POST' }),
    enabled: instanceId !== null,
    refetchInterval: 10_000,
    retry: 1,
  });
}

/** Config-vs-disk drift report (read-only): versions configured but absent
 * on disk, and disk versions nothing references. Admin-gated on the instance,
 * hence the `active` switch so viewers never poll it. */
export function useRepositoryDrift(
  instanceId: string | null,
  refetchInterval: number | false = 10_000,
  active = true,
) {
  return useQuery({
    queryKey: [instanceId, 'repository-drift'],
    queryFn: () => apiFetch<RepositoryDriftResponse>(instanceId!, '/v2/repository/drift'),
    enabled: instanceId !== null && active,
    refetchInterval,
    retry: 1,
  });
}

export interface MergedModelsResult {
  data: MergedModel[];
  isLoading: boolean;
  /** True on older servers without /v2/repository/index — the list then
   * degrades to the loaded-only view. */
  repoUnavailable: boolean;
  /** A source query settled in error. Callers must render an error state
   * instead of an empty/not-found state. */
  isError: boolean;
  error: Error | null;
  refetch: () => void;
}

/** Models page data: every model in the repository plus runtime state. */
export function useMergedModels(instanceId: string | null): MergedModelsResult {
  const repoQuery = useRepoIndex(instanceId);
  const modelsQuery = useModels(instanceId);
  const data = useMemo(
    () => mergeModelList(repoQuery.data?.models, modelsQuery.data?.models),
    [repoQuery.data, modelsQuery.data],
  );
  return {
    data,
    isLoading: modelsQuery.isLoading || repoQuery.isLoading,
    repoUnavailable: repoQuery.isError,
    isError: modelsQuery.isError || repoQuery.isError,
    error: modelsQuery.error ?? repoQuery.error,
    refetch: () => {
      void modelsQuery.refetch();
      void repoQuery.refetch();
    },
  };
}

export interface MergedVersionsResult extends MergedVersions {
  isLoading: boolean;
  /** The model exists in the on-disk repository. */
  inRepo: boolean;
  /** At least one version is currently loaded. */
  hasLoaded: boolean;
  /** A source query settled in error. Callers must render an error state
   * instead of an empty/not-found state. */
  isError: boolean;
  error: Error | null;
  refetch: () => void;
}

/** One model's versions: registry state overlaid on the repository scan.
 * `active=false` keeps repository rows but stops polling the runtime
 * /versions endpoint (unloaded cards would 404 forever). */
export function useMergedVersions(
  instanceId: string | null,
  model: string,
  active = true,
): MergedVersionsResult {
  const repoQuery = useRepoIndex(instanceId);
  const versionsQuery = useVersions(instanceId, model, active);
  const merged = useMemo(
    () =>
      mergeVersionList(
        (repoQuery.data?.models ?? []).filter((e) => e.name === model),
        versionsQuery.data ?? null,
      ),
    [repoQuery.data, versionsQuery.data, model],
  );
  return {
    ...merged,
    isLoading: versionsQuery.isLoading || repoQuery.isLoading,
    inRepo: (repoQuery.data?.models ?? []).some((e) => e.name === model),
    hasLoaded: merged.versions.some((v) => v.loaded),
    isError: versionsQuery.isError || repoQuery.isError,
    error: versionsQuery.error ?? repoQuery.error,
    refetch: () => {
      void versionsQuery.refetch();
      void repoQuery.refetch();
    },
  };
}

export function useModelReady(instanceId: string | null, model: string, version?: string, active = true) {
  const path = version
    ? `/v2/models/${encodeURIComponent(model)}/versions/${encodeURIComponent(version)}/ready`
    : `/v2/models/${encodeURIComponent(model)}/ready`;
  return useQuery({
    queryKey: [instanceId, 'ready', model, version ?? null],
    queryFn: () => apiFetch<ReadyResponse>(instanceId!, path),
    enabled: instanceId !== null && active,
    refetchInterval: 10_000,
  });
}

export function useModelHealth(instanceId: string | null, model: string, version?: string, active = true) {
  const path = version
    ? `/v2/models/${encodeURIComponent(model)}/versions/${encodeURIComponent(version)}/health`
    : `/v2/models/${encodeURIComponent(model)}/health`;
  return useQuery({
    queryKey: [instanceId, 'model-health', model, version ?? null],
    queryFn: () => apiFetch<ModelHealth>(instanceId!, path),
    enabled: instanceId !== null && active,
    refetchInterval: 10_000,
  });
}

/** Recent worker stderr lines for one version, optionally filtered to one
 * worker. Read-only admin data: callers gate it on `active`. */
export function useWorkerLogs(
  instanceId: string | null,
  model: string,
  version: string,
  workerId: number | null,
  limit = 200,
  active = true,
) {
  const params = new URLSearchParams();
  if (workerId !== null) params.set('worker_id', String(workerId));
  params.set('limit', String(limit));
  const path = `/v2/models/${encodeURIComponent(model)}/versions/${encodeURIComponent(version)}/logs?${params.toString()}`;
  return useQuery({
    queryKey: [instanceId, 'worker-logs', model, version, workerId, limit],
    queryFn: () => apiFetch<WorkerLogsResponse>(instanceId!, path),
    enabled: instanceId !== null && model !== '' && version !== '' && active,
    refetchInterval: 10_000,
    retry: 1,
  });
}

export interface TimelineAllResult extends TimelineAllResponse {
  /** X-Timeline-Coverage header: retention window in seconds. Undefined on
   * instances older than the schema. */
  coverageSeconds?: number;
  /** X-Timeline-Interval header: timeline point spacing in seconds. */
  intervalSeconds?: number;
}

function positiveHeader(headers: Headers, name: string): number | undefined {
  const v = Number(headers.get(name));
  return Number.isFinite(v) && v > 0 ? v : undefined;
}

export function useTimelineAll(instanceId: string | null, refetchInterval: number | false = 5_000, step?: number) {
  return useQuery({
    queryKey: [instanceId, 'timeline', step ?? null],
    queryFn: async (): Promise<TimelineAllResult> => {
      const path = step && step > 1 ? `/metrics/timeline?step=${step}` : '/metrics/timeline';
      const { data, headers } = await apiFetchWithHeaders<TimelineAllResponse>(instanceId!, path);
      return {
        ...data,
        coverageSeconds: positiveHeader(headers, 'x-timeline-coverage'),
        intervalSeconds: positiveHeader(headers, 'x-timeline-interval'),
      };
    },
    enabled: instanceId !== null,
    refetchInterval,
  });
}

export function useTimeline(instanceId: string | null, model: string, version?: string, refetchInterval = 5_000, active = true) {
  const path = version
    ? `/metrics/timeline/${encodeURIComponent(model)}/versions/${encodeURIComponent(version)}`
    : `/metrics/timeline/${encodeURIComponent(model)}`;
  return useQuery({
    queryKey: [instanceId, 'timeline', model, version ?? null],
    queryFn: () => apiFetch<TimelineSnapshot>(instanceId!, path),
    enabled: instanceId !== null && active,
    refetchInterval,
  });
}

export function useAlerts(instanceId: string | null, refetchInterval: number | false = 10_000) {
  return useQuery({
    queryKey: [instanceId, 'alerts'],
    queryFn: () => apiFetch<AlertsResponse>(instanceId!, '/metrics/alerts'),
    enabled: instanceId !== null,
    refetchInterval,
  });
}

/** per-device accelerator readings. `null` data on 404 — the instance
 * predates the endpoint or runs with features.accelerator_metrics off. */
export function useAcceleratorMetrics(instanceId: string | null, refetchInterval: number | false = 10_000, active = true) {
  return useQuery({
    queryKey: [instanceId, 'accelerator'],
    queryFn: async (): Promise<AcceleratorReading[] | null> => {
      try {
        return await apiFetch<AcceleratorReading[]>(instanceId!, '/metrics/accelerator');
      } catch (err) {
        if (err instanceof ApiError && err.status === 404) return null;
        throw err;
      }
    },
    enabled: instanceId !== null && active,
    refetchInterval,
  });
}
