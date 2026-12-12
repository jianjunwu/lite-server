import { render, screen } from '@testing-library/react';
import { App as AntdApp } from 'antd';
import { MemoryRouter } from 'react-router-dom';
import { describe, expect, it, vi } from 'vitest';
import '../i18n';
import { AlertsPage } from '../pages/AlertsPage';

vi.mock('../api/hooks', () => ({
  useAlerts: () => ({
    data: {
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
    },
    isLoading: false,
  }),
}));

vi.mock('../context/InstanceContext', () => ({
  useInstance: () => ({ instanceId: 'prod' }),
}));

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
