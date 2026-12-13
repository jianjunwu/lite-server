import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';
import { AuthProvider, useAuth } from '../context/AuthContext';
import { TaskProvider, TaskSessionReset, useTasks } from '../context/TaskContext';

vi.mock('../api/auth', async (importOriginal) => {
  const mod = await importOriginal<typeof import('../api/auth')>();
  return {
    ...mod,
    authApi: {
      ...mod.authApi,
      me: vi.fn().mockRejectedValue(new Error('no session')),
      login: vi.fn().mockResolvedValue({
        user: { username: 'alice', role: 'admin', mustChangePassword: false },
      }),
      logout: vi.fn().mockResolvedValue({ ok: true }),
    },
  };
});

function Controls() {
  const { login, logout } = useAuth();
  const { tasks, addTask } = useTasks();
  return (
    <>
      <button onClick={() => addTask({ title: 't', kind: 'other' })}>seed</button>
      <button onClick={() => void login('alice', 'pw')}>login</button>
      <button onClick={() => void logout()}>logout</button>
      <span data-testid="count">{tasks.length}</span>
    </>
  );
}

describe('TaskSessionReset', () => {
  it('should_clear_tasks_when_the_authenticated_user_changes_or_logs_out', async () => {
    render(
      <TaskProvider>
        <QueryClientProvider client={new QueryClient()}>
          <AuthProvider>
            <TaskSessionReset />
            <Controls />
          </AuthProvider>
        </QueryClientProvider>
      </TaskProvider>,
    );

    fireEvent.click(screen.getByText('seed'));
    expect(screen.getByTestId('count')).toHaveTextContent('1');

    // A new authenticated user must not see the previous session's tasks.
    fireEvent.click(screen.getByText('login'));
    await waitFor(() => expect(screen.getByTestId('count')).toHaveTextContent('0'));

    fireEvent.click(screen.getByText('seed'));
    expect(screen.getByTestId('count')).toHaveTextContent('1');

    fireEvent.click(screen.getByText('logout'));
    await waitFor(() => expect(screen.getByTestId('count')).toHaveTextContent('0'));
  });
});
