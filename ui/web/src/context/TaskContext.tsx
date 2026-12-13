import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  type ReactNode,
} from 'react';
import { useAuth } from './AuthContext';

export type TaskStatus = 'running' | 'success' | 'error';

export interface UiTask {
  id: string;
  title: string;
  kind: 'upload' | 'download' | 'load' | 'other';
  status: TaskStatus;
  /** 0-100 when known. */
  progress?: number;
  detail?: string;
  /** Cancels the in-flight work; set only while the task is running. */
  abort?: () => void;
  createdAt: number;
}

interface TaskContextValue {
  tasks: UiTask[];
  addTask: (task: Omit<UiTask, 'id' | 'createdAt' | 'status'> & { status?: TaskStatus }) => string;
  updateTask: (id: string, patch: Partial<Omit<UiTask, 'id'>>) => void;
  dismissTask: (id: string) => void;
  clearFinished: () => void;
  /** Drops every task, e.g. when the authenticated user changes. */
  resetTasks: () => void;
}

const TaskContext = createContext<TaskContextValue | null>(null);

let nextId = 1;

export function TaskProvider({ children }: { children: ReactNode }) {
  const [tasks, setTasks] = useState<UiTask[]>([]);

  const addTask: TaskContextValue['addTask'] = useCallback((task) => {
    const id = `task-${nextId++}`;
    setTasks((prev) => [
      { ...task, id, status: task.status ?? 'running', createdAt: Date.now() },
      ...prev,
    ]);
    return id;
  }, []);

  const updateTask: TaskContextValue['updateTask'] = useCallback((id, patch) => {
    setTasks((prev) => prev.map((t) => (t.id === id ? { ...t, ...patch } : t)));
  }, []);

  const dismissTask = useCallback((id: string) => {
    setTasks((prev) => prev.filter((t) => t.id !== id));
  }, []);

  const clearFinished = useCallback(() => {
    setTasks((prev) => prev.filter((t) => t.status === 'running'));
  }, []);

  const resetTasks = useCallback(() => {
    setTasks([]);
  }, []);

  const value = useMemo(
    () => ({ tasks, addTask, updateTask, dismissTask, clearFinished, resetTasks }),
    [tasks, addTask, updateTask, dismissTask, clearFinished, resetTasks],
  );

  return <TaskContext.Provider value={value}>{children}</TaskContext.Provider>;
}

/**
 * Task state lives at the app root, outside the session. Reset it whenever the
 * authenticated user changes so a previous session's notifications and
 * progress do not bleed into the next login.
 */
export function TaskSessionReset() {
  const { user } = useAuth();
  const { resetTasks } = useTasks();
  const userKey = user?.username ?? null;
  const previousUser = useRef(userKey);
  useEffect(() => {
    if (previousUser.current !== userKey) {
      resetTasks();
      previousUser.current = userKey;
    }
  }, [userKey, resetTasks]);
  return null;
}

export function useTasks(): TaskContextValue {
  const ctx = useContext(TaskContext);
  if (!ctx) throw new Error('useTasks must be used within TaskProvider');
  return ctx;
}
