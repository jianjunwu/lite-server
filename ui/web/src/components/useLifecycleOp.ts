import { App } from 'antd';
import { useQueryClient } from '@tanstack/react-query';
import { useCallback, useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { ApiError, apiFetch } from '../api/client';
import { modelOps, withAdminKeyRetry } from '../api/mutations';
import type { VersionsResponse } from '../api/types';
import { useInstance } from '../context/InstanceContext';
import { useTasks } from '../context/TaskContext';
import { statusKind } from './StatusBadge';

export type LifecycleAction = 'load' | 'unload' | 'reload' | 'activate';

/** How a lifecycle transition ends: the target state was reached, or the
 * server put the version into a terminal error state. */
export type SettleOutcome = 'success' | 'error';

export const LIFECYCLE_POLL_MS = 3_000;
export const LIFECYCLE_TIMEOUT_MS = 10 * 60_000;

/** Terminal outcome per action, judged against the registry's version list.
 * `null` response = the versions endpoint 404'd (nothing loaded).
 *
 * A version in an error state never reaches the target state, so it ends the
 * watch immediately instead of leaving the task to hit the timeout. Only an
 * `error` status is terminal for unload; transient `loading`/`unloading`
 * states still mean the transition is in flight. */
export function settleOutcome(
  action: LifecycleAction,
  resp: VersionsResponse | null,
  version: string,
): SettleOutcome | null {
  const v = resp?.versions.find((x) => x.version === version);
  switch (action) {
    case 'load':
    case 'reload':
      if (v === undefined) return null;
      if (statusKind(v.status) === 'ready') return 'success';
      return statusKind(v.status) === 'error' ? 'error' : null;
    case 'activate':
      return resp?.active_version === version ? 'success' : null;
    case 'unload':
      if (v === undefined) return 'success';
      // A failed version stays in the registry, so the unload can never
      // complete; report the failure rather than waiting for the timeout.
      return statusKind(v.status) === 'error' ? 'error' : null;
  }
}

export function isSettled(action: LifecycleAction, resp: VersionsResponse | null, version: string): boolean {
  return settleOutcome(action, resp, version) !== null;
}

const MUTATE: Record<LifecycleAction, (inst: string, model: string, version: string) => Promise<unknown>> = {
  load: modelOps.loadVersion,
  unload: modelOps.unloadVersion,
  reload: modelOps.reloadVersion,
  activate: modelOps.activateVersion,
};

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

/** Task-store key phase before the server accepts: drives button spinners. */
export function lifecycleKey(action: LifecycleAction, model: string, version: string): string {
  return `${action}:${model}:${version}`;
}

/**
 * Lifecycle ops are accepted asynchronously: the mutation returns long before
 * the registry reaches the target state, which used to leave the user staring
 * at a silent screen. This hook fires the mutation, then tracks the
 * transition as a task in the bell — polling the versions endpoint until the
 * state settles or a generous timeout trips.
 *
 * The watch belongs to the calling view: unmounting stops the loop so a
 * logged-out or navigated-away user gets no toast or query invalidation from
 * a previous session.
 */
export function useLifecycleOp() {
  const { t } = useTranslation();
  const { message } = App.useApp();
  const { instanceId } = useInstance();
  const { addTask, updateTask } = useTasks();
  const queryClient = useQueryClient();
  const [pending, setPending] = useState<string | null>(null);
  // Reset in the effect body so React StrictMode's simulated remount does not
  // leave a freshly mounted watcher permanently cancelled.
  const cancelled = useRef(false);
  useEffect(() => {
    cancelled.current = false;
    return () => {
      cancelled.current = true;
    };
  }, []);

  const runLifecycle = useCallback(
    async (action: LifecycleAction, model: string, version: string) => {
      if (!instanceId) return;
      setPending(lifecycleKey(action, model, version));
      try {
        await withAdminKeyRetry(instanceId, () => MUTATE[action](instanceId, model, version));
      } catch (err) {
        if (!cancelled.current) message.error(err instanceof Error ? err.message : String(err));
        return;
      } finally {
        setPending(null);
      }
      if (cancelled.current) return;
      await queryClient.invalidateQueries({ queryKey: [instanceId] });
      if (cancelled.current) return;
      const taskId = addTask({
        title: t(`ops.task.${action}`, { model, version }),
        kind: 'load',
        detail: t('ops.taskWaiting'),
      });

      // Background watch — the caller returns here; the task settles later.
      const deadline = Date.now() + LIFECYCLE_TIMEOUT_MS;
      const watch = async () => {
        for (;;) {
          await sleep(LIFECYCLE_POLL_MS);
          if (cancelled.current) return;
          let resp: VersionsResponse | null = null;
          let fetchFailed = false;
          try {
            resp = await apiFetch<VersionsResponse>(
              instanceId,
              `/v2/models/${encodeURIComponent(model)}/versions`,
            );
          } catch (err) {
            // 404 = nothing loaded (a valid verdict for unload); anything else
            // is transient and simply skips this round — the deadline decides.
            if (!(err instanceof ApiError && err.status === 404)) fetchFailed = true;
          }
          // The view may have unmounted while the request was in flight.
          if (cancelled.current) return;
          if (!fetchFailed) {
            const outcome = settleOutcome(action, resp, version);
            if (outcome === 'success') {
              const done = t(`ops.taskDone.${action}`, { model, version });
              updateTask(taskId, { status: 'success', progress: 100, detail: done });
              message.success(done);
              await queryClient.invalidateQueries({ queryKey: [instanceId] });
              return;
            }
            if (outcome === 'error') {
              const v = resp?.versions.find((x) => x.version === version);
              updateTask(taskId, {
                status: 'error',
                detail: t('ops.taskFailed', { model, version, status: v?.status ?? 'error' }),
              });
              return;
            }
          }
          if (Date.now() >= deadline) {
            updateTask(taskId, {
              status: 'error',
              detail: t('ops.taskTimeout', { minutes: LIFECYCLE_TIMEOUT_MS / 60_000 }),
            });
            return;
          }
          // Transient fetch errors skip the state update; the deadline above
          // still terminates the watch.
          if (fetchFailed) continue;
          const v = resp?.versions.find((x) => x.version === version);
          updateTask(taskId, {
            detail: v
              ? t('ops.taskState', { status: v.status, ready: v.workers.ready, total: v.workers.total })
              : t('ops.taskWaiting'),
          });
        }
      };
      watch().catch((err: unknown) => {
        if (!cancelled.current) {
          updateTask(taskId, {
            status: 'error',
            detail: err instanceof Error ? err.message : String(err),
          });
        }
      });
    },
    [instanceId, addTask, updateTask, message, queryClient, t],
  );

  return { runLifecycle, pending };
}
