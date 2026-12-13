import { render, screen } from '@testing-library/react';
import { App as AntdApp } from 'antd';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, describe, expect, it, vi } from 'vitest';
import '../i18n';
import { AlertsPage } from '../pages/AlertsPage';

const firingAlerts = {
  alerts: [
    {
      model: 'echo',
      version: 'v1',
      rule: 'high_latency',
      message: 'p99 too high',
      severity: 'critical',
      timestamp: 1,
      value: 2,
      threshold: 1,
    },
  ],
};

const mockAlertsRefetch = vi.fn();
const mockAlertsQuery: {
  data: typeof firingAlerts | undefined;
  isLoading: boolean;
  isError: boolean;
  error: Error | null;
  refetch: () => void;
} = { data: firingAlerts, isLoading: false, isError: false, error: null, refetch: mockAlertsRefetch };

vi.mock('../api/hooks', () => ({
  useAlerts: () => mockAlertsQuery,
}));

vi.mock('../context/InstanceContext', () => ({
  useInstance: () => ({ instanceId: 'prod' }),
}));

afterEach(() => {
  mockAlertsQuery.data = firingAlerts;
  mockAlertsQuery.isLoading = false;
  mockAlertsQuery.isError = false;
  mockAlertsQuery.error = null;
  mockAlertsRefetch.mockClear();
});

describe('AlertsPage links', () => {
  it('should_keep_the_alert_instance_pinned_in_the_version_link', () => {
    render(
      <MemoryRouter initialEntries={['/alerts?i=prod']}>
        <AntdApp>
          <AlertsPage />
        </AntdApp>
      </MemoryRouter>,
    );
    const link = screen.getByRole('link', { name: 'echo/v1' });
    const href = link.getAttribute('href') ?? '';
    expect(href).toContain('/models/echo/versions/v1');
    expect(href).toContain('i=prod');
  });
});

describe('AlertsPage query errors', () => {
  it('should_render_an_error_state_instead_of_claiming_no_alerts_are_firing', () => {
    mockAlertsQuery.data = undefined;
    mockAlertsQuery.isError = true;
    mockAlertsQuery.error = new Error('alerts input failure');
    render(
      <MemoryRouter initialEntries={['/alerts?i=prod']}>
        <AntdApp>
          <AlertsPage />
        </AntdApp>
      </MemoryRouter>,
    );

    expect(screen.getByText('Could not load this data')).toBeTruthy();
    expect(screen.getByText('alerts input failure')).toBeTruthy();
    expect(screen.getByRole('button', { name: 'Retry' })).toBeTruthy();
    expect(screen.queryByText('No alerts firing')).toBeNull();
    expect(screen.queryByText('No active alerts')).toBeNull();
    expect(screen.getByText('Alerts unavailable')).toBeTruthy();
  });
});
