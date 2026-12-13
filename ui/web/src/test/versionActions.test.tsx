import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { App as AntdApp } from 'antd';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import '../i18n';
import { ApiError } from '../api/client';
import { downloadModelPackage } from '../api/download';
import { modelOps } from '../api/mutations';
import { VersionActions } from '../components/VersionActions';
import type { VersionInfo } from '../api/types';

vi.mock('../api/download', () => ({ downloadModelPackage: vi.fn() }));

vi.mock('../context/InstanceContext', () => ({
  useInstance: () => ({ instanceId: 'prod' }),
}));

const updateTask = vi.fn();
const dismissTask = vi.fn();
vi.mock('../context/TaskContext', () => ({
  useTasks: () => ({ addTask: () => 'task-1', updateTask, dismissTask }),
}));

const runLifecycle = vi.fn();
vi.mock('../components/useLifecycleOp', async (importOriginal) => ({
  ...(await importOriginal<object>()),
  useLifecycleOp: () => ({ runLifecycle, pending: null }),
}));

const version: VersionInfo = {
  version: '1',
  status: 'ready',
  active: false,
  weight: 1,
  workers: { ready: 1, total: 1 },
  loaded_at: null,
};

function renderActions(v: VersionInfo = version) {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  render(
    <QueryClientProvider client={queryClient}>
      <AntdApp>
        <VersionActions model="m" version={v} />
      </AntdApp>
    </QueryClientProvider>,
  );
}

beforeEach(() => {
  vi.mocked(downloadModelPackage).mockReset();
  updateTask.mockClear();
  dismissTask.mockClear();
  runLifecycle.mockClear();
});

afterEach(() => {
  vi.restoreAllMocks();
});

describe('VersionActions download task', () => {
  it('should_register_abort_on_the_task_and_dismiss_on_a_user_cancel', async () => {
    const abortHandle = vi.fn();
    let rejectPromise: (err: unknown) => void = () => {};
    vi.mocked(downloadModelPackage).mockReturnValue({
      promise: new Promise((_resolve, reject) => {
        rejectPromise = reject;
      }),
      abort: abortHandle,
    });
    renderActions();

    fireEvent.click(screen.getByRole('button', { name: 'Download' }));

    // The running task carries an abort callback wired to the handle.
    await waitFor(() =>
      expect(updateTask).toHaveBeenCalledWith(
        'task-1',
        expect.objectContaining({ abort: expect.any(Function) }),
      ),
    );
    const registration = updateTask.mock.calls.find(
      ([, patch]) => typeof (patch as { abort?: unknown }).abort === 'function',
    );
    (registration![1] as { abort: () => void }).abort();
    expect(abortHandle).toHaveBeenCalledTimes(1);

    // A user cancel is not a failure: finish the task without an error state.
    rejectPromise(new ApiError(0, null, null, 'download cancelled'));
    await waitFor(() => expect(dismissTask).toHaveBeenCalledWith('task-1'));
    expect(updateTask).not.toHaveBeenCalledWith(
      'task-1',
      expect.objectContaining({ status: 'error' }),
    );
  });

  it('should_not_offer_cancel_for_non_resumable_fallback_downloads', async () => {
    vi.mocked(downloadModelPackage).mockReturnValue({
      promise: new Promise(() => {}),
      abort: vi.fn(),
      cancellable: false,
    });
    renderActions();

    fireEvent.click(screen.getByRole('button', { name: 'Download' }));
    await waitFor(() => expect(downloadModelPackage).toHaveBeenCalled());
    const registration = updateTask.mock.calls.find(
      ([, patch]) => 'abort' in (patch as Record<string, unknown>),
    );
    expect(registration).toBeUndefined();
  });
});

describe('VersionActions delete confirmation', () => {
  it('should_keep_the_modal_open_and_the_typed_confirmation_on_failure', async () => {
    vi.spyOn(modelOps, 'deleteVersion').mockRejectedValue(
      new ApiError(500, null, null, 'boom'),
    );
    renderActions();

    fireEvent.click(screen.getByRole('button', { name: 'Delete' }));
    const body = await screen.findByText(/Type the version name to confirm/);
    const modal = body.closest('.ant-modal') as HTMLElement;
    const input = within(modal).getByPlaceholderText('1') as HTMLInputElement;
    fireEvent.change(input, { target: { value: '1' } });
    fireEvent.click(within(modal).getByRole('button', { name: 'Delete' }));

    await waitFor(() => expect(modelOps.deleteVersion).toHaveBeenCalledTimes(1));
    await screen.findByText('boom');

    // A failed delete must not discard the confirmation the user typed.
    expect((within(modal).getByPlaceholderText('1') as HTMLInputElement).value).toBe('1');
    expect(within(modal).getByRole('button', { name: 'Delete' })).toBeEnabled();
  });

  it('should_close_and_clear_the_modal_after_a_successful_delete', async () => {
    vi.spyOn(modelOps, 'deleteVersion').mockResolvedValue(undefined);
    renderActions();

    fireEvent.click(screen.getByRole('button', { name: 'Delete' }));
    const body = await screen.findByText(/Type the version name to confirm/);
    const modal = body.closest('.ant-modal') as HTMLElement;
    const input = within(modal).getByPlaceholderText('1') as HTMLInputElement;
    fireEvent.change(input, { target: { value: '1' } });
    fireEvent.click(within(modal).getByRole('button', { name: 'Delete' }));

    // Antd leaves the closed dialog's DOM in place (hidden), so assert it
    // leaves the accessibility tree rather than reading the stale input.
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());
  });
});

describe('VersionActions unloaded version', () => {
  const unloaded: VersionInfo = {
    version: '2',
    status: 'unloaded',
    active: false,
    weight: 0,
    workers: { ready: 0, total: 0 },
    loaded_at: null,
    loaded: false,
  };

  it('should_offer_load_and_delete_but_no_runtime_ops', () => {
    renderActions(unloaded);
    expect(screen.getByRole('button', { name: 'Load' })).toBeTruthy();
    expect(screen.getByRole('button', { name: 'Delete' })).toBeTruthy();
    expect(screen.queryByRole('button', { name: 'Unload' })).toBeNull();
    expect(screen.queryByRole('button', { name: 'Activate' })).toBeNull();
    expect(screen.queryByRole('button', { name: 'Reload' })).toBeNull();
  });

  it('should_decorate_unloaded_actions_with_icons', () => {
    renderActions(unloaded);
    // Icons are aria-hidden; the accessible name stays the action text.
    expect(screen.getByRole('button', { name: 'Download' }).querySelector('.anticon-download')).toBeTruthy();
    expect(screen.getByRole('button', { name: 'Load' }).querySelector('.anticon-rocket')).toBeTruthy();
    expect(screen.getByRole('button', { name: 'Delete' }).querySelector('.anticon-delete')).toBeTruthy();
  });

  it('should_keep_runtime_ops_for_loaded_versions', () => {
    renderActions(version);
    expect(screen.getByRole('button', { name: 'Unload' })).toBeTruthy();
    expect(screen.queryByRole('button', { name: 'Load' })).toBeNull();
  });

  it('should_decorate_runtime_actions_with_icons', () => {
    renderActions(version);
    expect(screen.getByRole('button', { name: 'Download' }).querySelector('.anticon-download')).toBeTruthy();
    expect(screen.getByRole('button', { name: 'Reload' }).querySelector('.anticon-reload')).toBeTruthy();
    expect(screen.getByRole('button', { name: 'Unload' }).querySelector('.anticon-stop')).toBeTruthy();
    expect(screen.getByRole('button', { name: 'Delete' }).querySelector('.anticon-delete')).toBeTruthy();
  });

  it('should_decorate_activate_with_the_aim_icon_on_inactive_versions', () => {
    renderActions({ ...version, active: false });
    expect(screen.getByRole('button', { name: 'Activate' }).querySelector('.anticon-aim')).toBeTruthy();
  });

  it('should_track_load_through_the_lifecycle_watcher', async () => {
    renderActions(unloaded);
    fireEvent.click(screen.getByRole('button', { name: 'Load' }));
    fireEvent.click(await screen.findByRole('button', { name: 'OK' }));
    await waitFor(() => expect(runLifecycle).toHaveBeenCalledWith('load', 'm', '2'));
  });

  it('should_track_unload_through_the_lifecycle_watcher', async () => {
    renderActions(version);
    fireEvent.click(screen.getByRole('button', { name: 'Unload' }));
    fireEvent.click(await screen.findByRole('button', { name: 'OK' }));
    await waitFor(() => expect(runLifecycle).toHaveBeenCalledWith('unload', 'm', '1'));
  });
});
