import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen, waitFor } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, describe, expect, it, vi } from 'vitest';
import '../i18n';
import { OverviewPage } from '../pages/OverviewPage';

const prodInstances = {
  instances: [
    { id: 'prod', name: 'Prod', base_url: 'http://backend:8000', has_admin_key: false, readonly: false, effective_role: 'admin' },
  ],
};

const mockInstancesRefetch = vi.fn();
const mockInstancesQuery: {
  data: typeof prodInstances | undefined;
  isLoading: boolean;
  isError: boolean;
  error: Error | null;
  refetch: () => void;
} = { data: prodInstances, isLoading: false, isError: false, error: null, refetch: mockInstancesRefetch };

vi.mock('../api/hooks', () => ({
  useInstances: () => mockInstancesQuery,
}));

vi.mock('../components/EChart', () => ({ EChart: () => null }));

vi.mock('../context/ThemeModeContext', () => ({
  useNeutrals: () => new Proxy({}, { get: () => '#888' }),
}));

function stubInstanceApis() {
  vi.stubGlobal(
    'fetch',
    vi.fn((input: RequestInfo | URL) => {
      const url = String(input);
      let body: unknown = {};
      if (url.endsWith('/health')) {
        body = {
          models: [
            {
              name: 'echo',
              active_version: '1',
              versions: [{ version: '1', status: 'ready', workers: 1, loaded_at: 1, last_failure: null }],
            },
          ],
        };
      } else if (url.endsWith('/info')) {
        body = { version: '0.8.12' };
      } else if (url.includes('/metrics/timeline')) {
        body = { snapshots: [] };
      } else if (url.includes('/metrics/alerts')) {
        body = { alerts: [] };
      }
      return Promise.resolve(
        new Response(JSON.stringify(body), { status: 200, headers: { 'content-type': 'application/json' } }),
      );
    }),
  );
}

afterEach(() => {
  vi.unstubAllGlobals();
  mockInstancesQuery.data = prodInstances;
  mockInstancesQuery.isLoading = false;
  mockInstancesQuery.isError = false;
  mockInstancesQuery.error = null;
  mockInstancesRefetch.mockClear();
});

describe('OverviewPage scale group and instance cards', () => {
  it('should_show_the_scale_group_with_model_version_and_worker_totals', async () => {
    stubInstanceApis();
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(
      <MemoryRouter initialEntries={['/overview?i=prod']}>
        <QueryClientProvider client={queryClient}>
          <OverviewPage />
        </QueryClientProvider>
      </MemoryRouter>,
    );
    // 1 instance · 1 model · 1 version · 1 worker (from the health payload).
    // 'Instances' also titles the card section below the scale group.
    await waitFor(() => expect(screen.getAllByText('Instances').length).toBeGreaterThanOrEqual(2));
    await waitFor(() => expect(screen.getAllByText('1').length).toBeGreaterThanOrEqual(4));
    expect(screen.getByText('Models')).toBeTruthy();
    expect(screen.getByText('Versions')).toBeTruthy();
    expect(screen.getByText('Workers')).toBeTruthy();
  });

  it('should_show_fleet_p99_from_the_latest_timeline_point_instead_of_dash', async () => {
    stubInstanceApis();
    // Override the empty timeline stub: latest entry carries p99_ms > 0.
    vi.stubGlobal(
      'fetch',
      vi.fn((input: RequestInfo | URL) => {
        const url = String(input);
        let body: unknown = {};
        if (url.endsWith('/health')) {
          body = {
            models: [
              {
                name: 'echo',
                active_version: '1',
                versions: [{ version: '1', status: 'ready', workers: 1, loaded_at: 1, last_failure: null }],
              },
            ],
          };
        } else if (url.endsWith('/info')) {
          body = { version: '0.8.12' };
        } else if (url.includes('/metrics/timeline')) {
          body = {
            snapshots: [
              {
                model: 'echo',
                version: '1',
                entries: [{ timestamp: 100, qps: 0, p99_ms: 1.3 }],
              },
            ],
          };
        } else if (url.includes('/metrics/alerts')) {
          body = { alerts: [] };
        }
        return Promise.resolve(
          new Response(JSON.stringify(body), { status: 200, headers: { 'content-type': 'application/json' } }),
        );
      }),
    );
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(
      <MemoryRouter initialEntries={['/overview?i=prod']}>
        <QueryClientProvider client={queryClient}>
          <OverviewPage />
        </QueryClientProvider>
      </MemoryRouter>,
    );
    expect(await screen.findByText('1.3ms')).toBeTruthy();
    expect(screen.queryByText('-')).toBeNull();
  });

  it('should_update_fleet_p99_when_a_poll_returns_a_higher_latest_value', async () => {
    let calls = 0;
    vi.stubGlobal(
      'fetch',
      vi.fn((input: RequestInfo | URL) => {
        const url = String(input);
        let body: unknown = {};
        if (url.endsWith('/health')) {
          body = {
            models: [
              {
                name: 'echo',
                active_version: '1',
                versions: [{ version: '1', status: 'ready', workers: 1, loaded_at: 1, last_failure: null }],
              },
            ],
          };
        } else if (url.endsWith('/info')) {
          body = { version: '0.8.12' };
        } else if (url.includes('/metrics/timeline')) {
          calls += 1;
          body = {
            snapshots: [
              {
                model: 'echo',
                version: '1',
                entries: [{ timestamp: 100 + calls, qps: 0, p99_ms: calls === 1 ? 0 : 1.3 }],
              },
            ],
          };
        } else if (url.includes('/metrics/alerts')) {
          body = { alerts: [] };
        }
        return Promise.resolve(
          new Response(JSON.stringify(body), { status: 200, headers: { 'content-type': 'application/json' } }),
        );
      }),
    );
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(
      <MemoryRouter initialEntries={['/overview?i=prod']}>
        <QueryClientProvider client={queryClient}>
          <OverviewPage />
        </QueryClientProvider>
      </MemoryRouter>,
    );
    // First poll: p99 0 -> dash.
    await waitFor(() => expect(screen.getAllByText('-').length).toBeGreaterThanOrEqual(1));
    // Second poll (refetchInterval 10s): p99 1.3 -> the StatNum must update.
    await waitFor(() => expect(calls).toBeGreaterThanOrEqual(2), { timeout: 15000 });
    await waitFor(() => expect(screen.getByText('1.3ms')).toBeTruthy(), { timeout: 2000 });
  }, 25000);

  it('should_render_l0_instance_cards_that_link_into_the_instance_detail', async () => {
    stubInstanceApis();
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(
      <MemoryRouter initialEntries={['/overview?i=prod']}>
        <QueryClientProvider client={queryClient}>
          <OverviewPage />
        </QueryClientProvider>
      </MemoryRouter>,
    );
    // Anatomy: name, server version, count row — no model rows.
    expect(await screen.findByText('Prod')).toBeTruthy();
    expect(await screen.findByText('0.8.12')).toBeTruthy();
    expect(await screen.findByText('1 models · 1 versions · 1 workers')).toBeTruthy();
    expect(screen.queryByRole('link', { name: 'echo' })).toBeNull();
    const card = screen.getByText('Prod').closest('.ant-card') as HTMLElement;
    expect(card.closest('a')).toHaveAttribute('href', '/instances/prod?i=prod');
  });
});

describe('OverviewPage query errors', () => {
  function renderPage() {
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(
      <MemoryRouter initialEntries={['/overview?i=prod']}>
        <QueryClientProvider client={queryClient}>
          <OverviewPage />
        </QueryClientProvider>
      </MemoryRouter>,
    );
  }

  const statValue = (label: string) =>
    screen.getByText(label).previousElementSibling?.textContent;

  it('should_show_an_error_panel_instead_of_the_no_instances_state_when_the_list_fails', () => {
    mockInstancesQuery.data = undefined;
    mockInstancesQuery.isError = true;
    mockInstancesQuery.error = new Error('instances unavailable');
    renderPage();

    expect(screen.getByText('Could not load this data')).toBeTruthy();
    expect(screen.getByText('instances unavailable')).toBeTruthy();
    expect(screen.queryByText('No instances configured')).toBeNull();
  });

  it('should_mark_live_stats_unavailable_instead_of_reporting_zero_when_a_poll_fails', async () => {
    stubInstanceApis();
    const okFetch = vi.mocked(fetch);
    vi.stubGlobal(
      'fetch',
      vi.fn((input: RequestInfo | URL) => {
        const url = String(input);
        if (url.includes('/metrics/timeline') || url.includes('/metrics/alerts')) {
          return Promise.resolve(new Response('bad gateway', { status: 502 }));
        }
        return okFetch(input);
      }),
    );
    renderPage();

    expect(await screen.findByText('Some instance metrics could not be loaded')).toBeTruthy();
    expect(statValue('Fleet QPS')).toBe('-');
    expect(statValue('Active alerts')).toBe('-');
  });
});

describe('OverviewPage hero when every instance is unreachable', () => {
  function stubAllDown() {
    vi.stubGlobal(
      'fetch',
      vi.fn(() =>
        Promise.resolve(
          new Response('bad gateway', { status: 502, headers: { 'content-type': 'text/plain' } }),
        ),
      ),
    );
  }

  function renderPage() {
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(
      <MemoryRouter initialEntries={['/overview?i=prod']}>
        <QueryClientProvider client={queryClient}>
          <OverviewPage />
        </QueryClientProvider>
      </MemoryRouter>,
    );
  }

  it('should_state_unreachable_instead_of_claiming_zero_versions_ready', async () => {
    stubAllDown();
    renderPage();
    expect(await screen.findByText('All instances unreachable')).toBeTruthy();
    expect(screen.queryByText(/versions ready/)).toBeNull();
  });

  it('should_show_an_offline_indicator_instead_of_a_green_live_dot', async () => {
    stubAllDown();
    renderPage();
    expect(await screen.findByText('offline')).toBeTruthy();
    expect(screen.queryByText('live')).toBeNull();
  });
});
