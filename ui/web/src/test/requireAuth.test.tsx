import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { App as AntdApp } from 'antd';
import { MemoryRouter } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import '../i18n';
import { RequireAuth } from '../components/RequireAuth';

const { changePassword, refresh } = vi.hoisted(() => ({
  changePassword: vi.fn(),
  refresh: vi.fn(),
}));

vi.mock('../api/auth', async (importOriginal) => {
  const mod = await importOriginal<typeof import('../api/auth')>();
  return { ...mod, authApi: { ...mod.authApi, changePassword } };
});

vi.mock('../context/AuthContext', async (importOriginal) => {
  const mod = await importOriginal<typeof import('../context/AuthContext')>();
  return {
    ...mod,
    useAuth: () => ({
      user: { username: 'alice', role: 'admin', mustChangePassword: true },
      loading: false,
      refresh,
    }),
  };
});

function renderForcedChange() {
  render(
    <MemoryRouter>
      <AntdApp>
        <RequireAuth>
          <div>app</div>
        </RequireAuth>
      </AntdApp>
    </MemoryRouter>,
  );
}

function fillAndSubmit(newPassword: string) {
  fireEvent.change(screen.getByLabelText('Current password'), {
    target: { value: 'old-password' },
  });
  fireEvent.change(screen.getByLabelText('New password'), { target: { value: newPassword } });
  fireEvent.change(screen.getByLabelText('Confirm password'), {
    target: { value: newPassword },
  });
  fireEvent.click(screen.getByRole('button', { name: 'Change password' }));
}

beforeEach(() => {
  changePassword.mockReset();
  changePassword.mockResolvedValue(undefined);
  refresh.mockReset();
  refresh.mockResolvedValue(undefined);
});

describe('RequireAuth forced password change', () => {
  it('should_show_the_server_password_policy', () => {
    renderForcedChange();
    expect(
      screen.getByText(
        'At least 12 characters with 3 of: lowercase, uppercase, digits, symbols',
      ),
    ).toBeInTheDocument();
  });

  it('should_reject_a_password_shorter_than_12_characters', async () => {
    renderForcedChange();

    fillAndSubmit('Abcdefgh1'); // 9 characters: accepted before, rejected by the server

    await waitFor(() => {
      const errors = Array.from(document.querySelectorAll('.ant-form-item-explain-error'));
      expect(errors.some((el) => /12/.test(el.textContent ?? ''))).toBe(true);
    });
    expect(changePassword).not.toHaveBeenCalled();
  });
});
