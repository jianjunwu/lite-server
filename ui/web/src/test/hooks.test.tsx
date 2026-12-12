import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { renderHook, waitFor } from '@testing-library/react';
import type { ReactNode } from 'react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  useMergedModels,
  useMergedVersions,
  useRepoIndex,
  useRepositoryDrift,
  useVersions,
  useWorkerLogs,
} from '../api/hooks';

function wrapper({ children }: { children: ReactNode }) {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>;
}

const json = (body: unknown) =>
  new Response(JSON.stringify(body), { status: 200, headers: { 'content-type': 'application/json' } });

const notFound = () =>
  new Response(JSON.stringify({ error: 'model not found' }), {
    status: 404,
    headers: { 'content-type': 'application/json' },
  });

afterEach(() => vi.unstubAllGlobals());

describe('useVersions', () => {
  it('should_not_fetch_when_model_is_empty', async () => {
    const fetchMock = vi.fn();
    vi.stubGlobal('fetch', fetchMock);
    renderHook(() => useVersions('prod', ''), { wrapper });
    // An empty model would poll /v2/models//versions (404) every 10s.
    await new Promise((r) => setTimeout(r, 50));
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it('should_fetch_when_model_is_set', async () => {
    const fetchMock = vi.fn().mockResolvedValue(json({ versions: [], active_version: 'v1' }));
    vi.stubGlobal('fetch', fetchMock);
    renderHook(() => useVersions('prod', 'm'), { wrapper });
    await waitFor(() => expect(fetchMock).toHaveBeenCalled());
    expect(String(fetchMock.mock.calls[0][0])).toContain('/v2/models/m/versions');
  });

  it('should_resolve_null_on_404_because_unloaded_is_a_state_not_an_error', async () => {
    const fetchMock = vi.fn().mockResolvedValue(notFound());
    vi.stubGlobal('fetch', fetchMock);
    const { result } = renderHook(() => useVersions('prod', 'm'), { wrapper });
    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data).toBeNull();
  });

  it('should_not_fetch_runtime_versions_while_inactive', async () => {
    // A collapsed/unloaded model card must not poll /versions (404 forever).
    const fetchMock = vi.fn();
    vi.stubGlobal('fetch', fetchMock);
    renderHook(() => useVersions('prod', 'm', false), { wrapper });
    await new Promise((r) => setTimeout(r, 50));
    expect(fetchMock).not.toHaveBeenCalled();
  });
});

describe('useMergedVersions', () => {
  it('should_not_poll_runtime_versions_when_inactive_but_keep_repo_rows', async () => {
    const fetchMock = vi.fn((input: RequestInfo | URL) => {
      if (String(input).includes('/v2/repository/index')) {
        return Promise.resolve(
          json({ models: [{ name: 'm', version: '1', path: '/r/m/1', has_config: true, type: 'litapi' }] }),
        );
      }
      return Promise.resolve(notFound());
    });
    vi.stubGlobal('fetch', fetchMock);
    const { result } = renderHook(() => useMergedVersions('prod', 'm', false), { wrapper });
    await waitFor(() => expect(result.current.versions.length).toBe(1));
    const urls = fetchMock.mock.calls.map(([input]) => String(input));
    expect(urls.some((url) => url.includes('/versions'))).toBe(false);
    expect(result.current.versions[0]).toMatchObject({ version: '1', loaded: false });
  });
});

describe('useRepoIndex', () => {
  it('should_post_to_repository_index', async () => {
    const fetchMock = vi.fn().mockResolvedValue(json({ models: [] }));
    vi.stubGlobal('fetch', fetchMock);
    const { result } = renderHook(() => useRepoIndex('prod'), { wrapper });
    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    const [url, init] = fetchMock.mock.calls[0];
    expect(String(url)).toContain('/api/i/prod/v2/repository/index');
    expect((init as RequestInit).method).toBe('POST');
  });
});

describe('useRepositoryDrift', () => {
  it('should_get_the_instance_scoped_drift_report', async () => {
    const fetchMock = vi.fn().mockResolvedValue(
      json({
        configured_missing: [{ model: 'echo', version: 'v2' }],
        on_disk_unconfigured: [],
      }),
    );
    vi.stubGlobal('fetch', fetchMock);
    const { result } = renderHook(() => useRepositoryDrift('prod'), { wrapper });
    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    const [url, init] = fetchMock.mock.calls[0];
    expect(String(url)).toContain('/api/i/prod/v2/repository/drift');
    // GET: the report is read-only.
    expect((init as RequestInit).method).toBeUndefined();
    expect(result.current.data?.configured_missing).toHaveLength(1);
  });

  it('should_not_fetch_when_inactive_for_non_admin_viewers', async () => {
    const fetchMock = vi.fn();
    vi.stubGlobal('fetch', fetchMock);
    renderHook(() => useRepositoryDrift('prod', 10_000, false), { wrapper });
    await new Promise((r) => setTimeout(r, 50));
    expect(fetchMock).not.toHaveBeenCalled();
  });
});

describe('useMergedModels', () => {
  it('should_union_repo_and_loaded_models', async () => {
    const fetchMock = vi.fn((input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes('/v2/repository/index')) {
        return Promise.resolve(
          json({
            models: [
              { name: 'echo', version: '1', path: '/r/echo/1', has_config: true, type: 'litapi' },
              { name: 'ghost', version: '1', path: '/r/ghost/1', has_config: true, type: 'litapi' },
            ],
          }),
        );
      }
      if (url.includes('/v2/models')) {
        return Promise.resolve(
          json({ models: [{ name: 'echo', version: '1', status: 'ready', model_type: 'LitAPI', workers: 2 }] }),
        );
      }
      return Promise.resolve(notFound());
    });
    vi.stubGlobal('fetch', fetchMock);
    const { result } = renderHook(() => useMergedModels('prod'), { wrapper });
    await waitFor(() => expect(result.current.data.length).toBe(2));
    const byName = Object.fromEntries(result.current.data.map((m) => [m.name, m]));
    expect(byName.echo.status).toBe('ready');
    expect(byName.ghost.status).toBe('unloaded');
  });

  it('should_degrade_to_loaded_only_when_repo_index_fails', async () => {
    const fetchMock = vi.fn((input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes('/v2/repository/index')) return Promise.resolve(notFound());
      if (url.includes('/v2/models')) {
        return Promise.resolve(
          json({ models: [{ name: 'echo', version: '1', status: 'ready', model_type: 'LitAPI', workers: 1 }] }),
        );
      }
      return Promise.resolve(notFound());
    });
    vi.stubGlobal('fetch', fetchMock);
    const { result } = renderHook(() => useMergedModels('prod'), { wrapper });
    // useRepoIndex retries once (~1s backoff) — wait for the failure to settle.
    await waitFor(() => expect(result.current.repoUnavailable).toBe(true), { timeout: 3000 });
    expect(result.current.data.length).toBe(1);
    expect(result.current.data[0]).toMatchObject({ name: 'echo', status: 'ready' });
  });
});

describe('useWorkerLogs', () => {
  it('should_request_the_version_logs_with_worker_and_limit_params', async () => {
    const fetchMock = vi.fn().mockResolvedValue(
      json({ model: 'm', version: 'v1', worker_id: 2, lines: [] }),
    );
    vi.stubGlobal('fetch', fetchMock);
    const { result } = renderHook(() => useWorkerLogs('prod', 'm', 'v1', 2, 50), { wrapper });
    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    const url = String(fetchMock.mock.calls[0][0]);
    expect(url).toContain('/api/i/prod/v2/models/m/versions/v1/logs');
    expect(url).toContain('worker_id=2');
    expect(url).toContain('limit=50');
  });

  it('should_omit_worker_id_when_listing_every_worker', async () => {
    const fetchMock = vi.fn().mockResolvedValue(
      json({ model: 'm', version: 'v1', worker_id: null, lines: [] }),
    );
    vi.stubGlobal('fetch', fetchMock);
    const { result } = renderHook(() => useWorkerLogs('prod', 'm', 'v1', null), { wrapper });
    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    const url = String(fetchMock.mock.calls[0][0]);
    expect(url).not.toContain('worker_id=');
    expect(url).toContain('limit=200');
  });

  it('should_not_fetch_while_inactive', async () => {
    const fetchMock = vi.fn();
    vi.stubGlobal('fetch', fetchMock);
    renderHook(() => useWorkerLogs('prod', 'm', 'v1', null, 200, false), { wrapper });
    await new Promise((r) => setTimeout(r, 50));
    expect(fetchMock).not.toHaveBeenCalled();
  });
});
