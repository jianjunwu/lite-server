import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { fireEvent, render, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { AuthProvider, useAuth } from '../context/AuthContext';
import { notifyBffUnauthorized } from '../api/client';

vi.mock('../api/auth', async (importOriginal) => {
  const mod = await importOriginal<typeof import('../api/auth')>();
  return {
    ...mod,
    authApi: {
      ...mod.authApi,
      me: vi.fn().mockRejectedValue(new Error('no session')),
      logout: vi.fn().mockResolvedValue({ ok: true }),
    },
  };
});

function LogoutButton() {
  const { logout } = useAuth();
  return <button onClick={() => void logout()}>logout</button>;
}

function seedAdminKeys() {
  sessionStorage.setItem('lite-ui-admin-key:prod', 'k1');
  sessionStorage.setItem('lite-ui-admin-key:other', 'k2');
  sessionStorage.setItem('unrelated', 'keep');
  // Playground custom headers/templates can carry credentials and request
  // bodies; they must not survive a session end either.
  localStorage.setItem('lite-ui-headers:prod:echo', '[{"name":"authorization","value":"secret"}]');
  localStorage.setItem('lite-ui-tpl:echo', '[{"name":"t","body":"{}"}]');
  localStorage.setItem('lite-ui-theme', 'dark');
}

function expectAdminKeysCleared() {
  expect(sessionStorage.getItem('lite-ui-admin-key:prod')).toBeNull();
  expect(sessionStorage.getItem('lite-ui-admin-key:other')).toBeNull();
  expect(sessionStorage.getItem('unrelated')).toBe('keep');
  expect(localStorage.getItem('lite-ui-headers:prod:echo')).toBeNull();
  expect(localStorage.getItem('lite-ui-tpl:echo')).toBeNull();
  expect(localStorage.getItem('lite-ui-theme')).toBe('dark');
}

afterEach(() => {
  sessionStorage.clear();
  localStorage.clear();
  vi.unstubAllGlobals();
});

describe('AuthProvider logout cleanup', () => {
  it('should_clear_browser_admin_keys_and_the_query_cache_on_logout', async () => {
    seedAdminKeys();
    const queryClient = new QueryClient();
    queryClient.setQueryData(['secret'], { value: 1 });
    render(
      <QueryClientProvider client={queryClient}>
        <AuthProvider>
          <LogoutButton />
        </AuthProvider>
      </QueryClientProvider>,
    );

    fireEvent.click(document.querySelector('button')!);
    await waitFor(() => expectAdminKeysCleared());
    expect(queryClient.getQueryCache().getAll()).toHaveLength(0);
  });

  it('should_clear_browser_admin_keys_and_the_query_cache_on_a_global_bff_401', async () => {
    seedAdminKeys();
    const queryClient = new QueryClient();
    queryClient.setQueryData(['secret'], { value: 1 });
    render(
      <QueryClientProvider client={queryClient}>
        <AuthProvider>
          <LogoutButton />
        </AuthProvider>
      </QueryClientProvider>,
    );

    notifyBffUnauthorized(401, { error: 'bff_unauthenticated' });
    await waitFor(() => expectAdminKeysCleared());
    expect(queryClient.getQueryCache().getAll()).toHaveLength(0);
  });
});
