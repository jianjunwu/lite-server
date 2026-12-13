import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { App as AntdApp } from 'antd';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import '../i18n';
import { SettingsPage } from '../pages/SettingsPage';

vi.mock('../context/AuthContext', async (importOriginal) => {
  const mod = await importOriginal<typeof import('../context/AuthContext')>();
  return {
    ...mod,
    useAuth: () => ({
      user: { username: 'admin', role: 'admin', createdAt: '', mustChangePassword: false },
      can: () => true,
    }),
  };
});

const INSTANCES = [
  {
    id: 'prod',
    name: 'Prod',
    base_url: 'http://backend:8000',
    has_admin_key: false,
    readonly: false,
    effective_role: 'admin',
  },
];

function stubFetch() {
  vi.stubGlobal(
    'fetch',
    vi.fn((input: RequestInfo | URL): Promise<Response> => {
      const url = String(input);
      const body = url.includes('/api/instances') ? { instances: INSTANCES } : {};
      return Promise.resolve(
        new Response(JSON.stringify(body), { status: 200, headers: { 'content-type': 'application/json' } }),
      );
    }),
  );
}

function renderKeysTab() {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <MemoryRouter initialEntries={['/settings?i=prod&tab=keys']}>
      <QueryClientProvider client={queryClient}>
        <AntdApp>
          <SettingsPage />
        </AntdApp>
      </QueryClientProvider>
    </MemoryRouter>,
  );
}

beforeEach(() => {
  sessionStorage.clear();
});

afterEach(() => {
  vi.unstubAllGlobals();
});

describe('AdminKeysTab key presence', () => {
  it('should_update_the_saved_placeholder_immediately_after_save_and_clear', async () => {
    stubFetch();
    renderKeysTab();

    const input = await screen.findByPlaceholderText('x-admin-key');
    fireEvent.change(input, { target: { value: 'secret' } });
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));

    await waitFor(() => expect(screen.queryByPlaceholderText('x-admin-key')).toBeNull());
    expect(screen.getByPlaceholderText('••••••••')).toBeTruthy();
    expect(sessionStorage.getItem('lite-ui-admin-key:prod')).toBe('secret');

    fireEvent.click(screen.getByRole('button', { name: 'Clear' }));
    await waitFor(() => expect(screen.getByPlaceholderText('x-admin-key')).toBeTruthy());
    expect(sessionStorage.getItem('lite-ui-admin-key:prod')).toBeNull();
  });
});
