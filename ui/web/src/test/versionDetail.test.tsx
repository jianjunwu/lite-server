import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen } from '@testing-library/react';
import { App as AntdApp } from 'antd';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import { afterEach, describe, expect, it, vi } from 'vitest';
import '../i18n';
import { VersionDetailPage } from '../pages/VersionDetailPage';
import type { HealthSummary } from '../api/types';

let mockTimeline: {
  data: { model: string; version: string; entries: Record<string, unknown>[] } | undefined;
  isLoading: boolean;
  error: Error | null;
} = { data: undefined, isLoading: false, error: null };
let mockHealthSummary: HealthSummary | undefined;
let mockWorkerLogs: {
  data: { model: string; version: string; worker_id: number | null; lines: Record<string, unknown>[] } | undefined;
  isLoading: boolean;
  isError?: boolean;
  error?: Error | null;
  refetch?: () => void;
} = { data: undefined, isLoading: false, isError: false, error: null };
let mockSummaryError: Error | null = null;
let mockConfigError: Error | null = null;

const loadedVersions = {
  versions: [
    {
      version: 'v1',
      status: 'ready',
      active: true,
      weight: 100,
      workers: { ready: 1, total: 2 },
      loaded_at: null,
      loaded: true,
    },
  ],
  activeVersion: 'v1',
  isLoading: false,
  inRepo: true,
  hasLoaded: true,
  isError: false,
  error: null as Error | null,
  refetch: vi.fn(),
};
let mockMergedVersions: Omit<typeof loadedVersions, 'activeVersion'> & {
  activeVersion: string | null;
} = loadedVersions;

const readyArgs: unknown[][] = [];
const healthArgs: unknown[][] = [];
const logsArgs: unknown[][] = [];
const timelineArgs: unknown[][] = [];
const configArgs: unknown[][] = [];

vi.mock('../api/hooks', () => ({
  useInstanceName: () => 'Prod',
  useMergedVersions: () => mockMergedVersions,
  useModelReady: (...args: unknown[]) => {
    readyArgs.push(args);
    return { data: { ready: true } };
  },
  useModelHealth: (...args: unknown[]) => {
    healthArgs.push(args);
    return { data: { healthy_workers: 1, total_workers: 2, workers: [] }, isLoading: false };
  },
  useHealthSummary: () => ({
    data: mockHealthSummary,
    isLoading: false,
    isError: mockSummaryError !== null,
    error: mockSummaryError,
    refetch: vi.fn(),
  }),
  useTimeline: (...args: unknown[]) => {
    timelineArgs.push(args);
    return mockTimeline;
  },
  useWorkerLogs: (...args: unknown[]) => {
    logsArgs.push(args);
    return mockWorkerLogs;
  },
}));

vi.mock('../api/config', () => ({
  useModelConfig: (...args: unknown[]) => {
    configArgs.push(args);
    return {
      data: mockConfigError ? undefined : { config: {}, sources: {}, redacted: [] },
      isLoading: false,
      isError: mockConfigError !== null,
      error: mockConfigError,
      refetch: vi.fn(),
    };
  },
}));

vi.mock('../context/InstanceContext', () => ({
  useInstance: () => ({ instanceId: 'prod', setInstanceId: vi.fn() }),
}));

vi.mock('../context/useEffectiveRole', () => ({
  useCanInstance: () => () => true,
  useEffectiveRole: () => 'operator',
}));

vi.mock('../context/ThemeModeContext', () => ({
  useThemeMode: () => ({ dark: false, toggle: vi.fn() }),
  useNeutrals: () => new Proxy({}, { get: () => '#888' }),
  useChartColors: () => ['#4F46E5'],
}));

vi.mock('../components/EChart', () => ({ EChart: () => null }));
vi.mock('../components/WorkerMatrix', () => ({ WorkerMatrix: () => null }));

function renderPage() {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <MemoryRouter initialEntries={['/models/echo/versions/v1?i=prod']}>
      <QueryClientProvider client={queryClient}>
        <AntdApp>
          <Routes>
            <Route path="/models/:name/versions/:version" element={<VersionDetailPage />} />
          </Routes>
        </AntdApp>
      </QueryClientProvider>
    </MemoryRouter>,
  );
}

afterEach(() => {
  mockTimeline = { data: undefined, isLoading: false, error: null };
  mockHealthSummary = undefined;
  mockSummaryError = null;
  mockConfigError = null;
  mockWorkerLogs = { data: undefined, isLoading: false, isError: false, error: null };
  mockMergedVersions = loadedVersions;
  readyArgs.length = 0;
  healthArgs.length = 0;
  logsArgs.length = 0;
  timelineArgs.length = 0;
  configArgs.length = 0;
});

describe('VersionDetailPage stat row', () => {
  it('should_show_qps_p99_worker_rss_and_streams_from_the_latest_point', () => {
    mockTimeline = {
      data: {
        model: 'echo',
        version: 'v1',
        entries: [{ qps: 42, p99_ms: 12, queue_depth: 3, rss_mb: 800, active_streams: 5 }],
      },
      isLoading: false,
      error: null,
    };
    renderPage();
    expect(screen.getByText('42')).toBeTruthy();
    expect(screen.getByText('12.0ms')).toBeTruthy();
    // Worker ready/total from the registry, not the timeline.
    expect(screen.getByText('1/2')).toBeTruthy();
    expect(screen.getByText('800')).toBeTruthy();
    expect(screen.getByText('MB')).toBeTruthy();
    expect(screen.getByText('5')).toBeTruthy();
    expect(screen.getByText('Active streams')).toBeTruthy();
  });

  it('should_render_dashes_when_no_timeline_point_is_available', () => {
    renderPage();
    expect(screen.getAllByText('-').length).toBeGreaterThanOrEqual(3);
  });
});

describe('VersionDetailPage unknown version', () => {
  it('should_render_not_found_and_disable_version_scoped_polls', () => {
    mockMergedVersions = {
      versions: [],
      activeVersion: null,
      isLoading: false,
      inRepo: false,
      hasLoaded: false,
      isError: false,
      error: null,
      refetch: vi.fn(),
    };
    renderPage();

    expect(screen.getByText('Version not found in the repository')).toBeTruthy();
    expect(screen.queryByRole('link', { name: /Playground/ })).toBeNull();
    // Version-scoped hooks must not poll a version that does not exist.
    expect(readyArgs.at(-1)?.at(-1)).toBe(false);
    expect(healthArgs.at(-1)?.at(-1)).toBe(false);
    expect(logsArgs.at(-1)?.at(-1)).toBe(false);
    expect(timelineArgs.at(-1)?.at(-1)).toBe(false);
    expect((configArgs.at(-1)?.[3] as { active?: boolean } | undefined)?.active).toBe(false);
  });
});

describe('VersionDetailPage last failure', () => {
  const healthWith = (lastFailure: string | null): HealthSummary => ({
    status: 'not_ready',
    models: [
      {
        name: 'echo',
        active_version: 'v1',
        versions: [{ version: 'v1', status: 'failed', workers: 0, loaded_at: null, last_failure: lastFailure }],
      },
    ],
  });

  it('should_render_the_last_failure_reason_for_this_version', () => {
    mockHealthSummary = healthWith('worker exited during warmup');
    renderPage();
    expect(screen.getByText('Last failure')).toBeTruthy();
    expect(screen.getByText('worker exited during warmup')).toBeTruthy();
  });

  it('should_show_a_clear_empty_state_when_the_version_has_no_failure', () => {
    mockHealthSummary = healthWith(null);
    renderPage();
    expect(screen.getByText('No recorded failure')).toBeTruthy();
  });
});

describe('VersionDetailPage query errors', () => {
  it('should_show_an_error_panel_instead_of_not_found_when_the_repository_scan_fails', () => {
    mockMergedVersions = {
      versions: [],
      activeVersion: null,
      isLoading: false,
      inRepo: false,
      hasLoaded: false,
      isError: true,
      error: new Error('repository index unavailable'),
      refetch: vi.fn(),
    };
    renderPage();

    expect(screen.getByText('Could not load this data')).toBeTruthy();
    expect(screen.getByText('repository index unavailable')).toBeTruthy();
    expect(screen.queryByText('Version not found in the repository')).toBeNull();
  });

  it('should_show_a_summary_error_instead_of_no_recorded_failure', () => {
    mockSummaryError = new Error('health summary unavailable');
    renderPage();

    expect(screen.getByText('Could not load this data')).toBeTruthy();
    expect(screen.getByText('health summary unavailable')).toBeTruthy();
    expect(screen.queryByText('No recorded failure')).toBeNull();
  });

  it('should_show_a_config_error_instead_of_unsupported', () => {
    mockConfigError = new Error('config request failed');
    renderPage();

    expect(screen.getByText('Could not load this data')).toBeTruthy();
    expect(screen.getByText('config request failed')).toBeTruthy();
    expect(screen.queryByText('Not available (instance unreachable or predates this feature)')).toBeNull();
  });

  it('should_show_a_logs_error_instead_of_an_empty_log_card', () => {
    mockWorkerLogs = {
      data: undefined,
      isLoading: false,
      isError: true,
      error: new Error('worker logs unavailable'),
    };
    renderPage();

    expect(screen.getByText('Could not load this data')).toBeTruthy();
    expect(screen.getByText('worker logs unavailable')).toBeTruthy();
    expect(screen.queryByText('No worker logs yet')).toBeNull();
  });
});

describe('VersionDetailPage worker logs', () => {
  it('should_render_captured_worker_log_lines', () => {
    mockWorkerLogs = {
      data: {
        model: 'echo',
        version: 'v1',
        worker_id: null,
        lines: [
          { worker_id: 0, seq: 1, level: 'INFO', text: 'worker started' },
          { worker_id: 1, seq: 2, level: 'ERROR', text: 'inference failed' },
        ],
      },
      isLoading: false,
    };
    renderPage();
    expect(screen.getByText('Worker logs')).toBeTruthy();
    expect(screen.getByText('worker started')).toBeTruthy();
    expect(screen.getByText('inference failed')).toBeTruthy();
  });

  it('should_show_an_empty_state_when_no_lines_were_captured', () => {
    mockWorkerLogs = {
      data: { model: 'echo', version: 'v1', worker_id: null, lines: [] },
      isLoading: false,
    };
    renderPage();
    expect(screen.getByText('No worker logs yet')).toBeTruthy();
  });
});
