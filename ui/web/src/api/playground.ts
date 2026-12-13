import { ApiError, errorMessage, getAdminKey, notifyBffUnauthorized } from './client';

const enc = encodeURIComponent;

// ---- SSE parsing ----------------------------------------------------------

/**
 * Incremental SSE frame parser: feed raw text chunks, get back complete
 * `data:` payloads. Frames are separated by a blank line; multi-line data
 * fields are joined with \n. The stream ends with a literal [DONE] payload.
 */
export class SseParser {
  private buffer = '';

  push(chunk: string): string[] {
    this.buffer += chunk;
    const events: string[] = [];
    // Frames are separated by a blank line; both LF and CRLF are legal.
    let match: RegExpExecArray | null;
    while ((match = /\r?\n\r?\n/.exec(this.buffer)) !== null) {
      const frame = this.buffer.slice(0, match.index);
      this.buffer = this.buffer.slice(match.index + match[0].length);
      const data = frame
        .split(/\r?\n/)
        .filter((line) => line.startsWith('data:'))
        .map((line) => line.slice(5).replace(/^ /, ''))
        .join('\n');
      if (data) events.push(data);
    }
    return events;
  }
}

export const SSE_DONE = '[DONE]';

// ---- endpoints ------------------------------------------------------------

function modelPath(model: string, version: string | null, tail: string): string {
  return version
    ? `/v2/models/${enc(model)}/versions/${enc(version)}/${tail}`
    : `/v2/models/${enc(model)}/${tail}`;
}

function authHeaders(instanceId: string): Record<string, string> {
  const headers: Record<string, string> = {
    'content-type': 'application/json',
    'x-requested-with': 'lite-ui',
  };
  const key = getAdminKey(instanceId);
  if (key) headers['x-admin-key'] = key;
  return headers;
}

// ---- custom headers (localStorage, per instance+model) ---------------------

export interface HeaderRow {
  name: string;
  value: string;
}

const hdrKey = (inst: string, model: string) => `lite-ui-headers:${inst}:${model}`;

export function loadHeaders(inst: string, model: string): HeaderRow[] {
  try {
    const raw = localStorage.getItem(hdrKey(inst, model));
    const parsed = raw ? (JSON.parse(raw) as unknown) : [];
    return Array.isArray(parsed) ? (parsed as HeaderRow[]) : [];
  } catch {
    return [];
  }
}

export function saveHeaders(inst: string, model: string, rows: HeaderRow[]) {
  localStorage.setItem(hdrKey(inst, model), JSON.stringify(rows));
}

/** Merge user rows over the transport defaults (case-insensitive names, later
 * rows win). `x-requested-with` is the BFF's CSRF contract and always wins
 * over user input. Note: `authorization` is stripped by the BFF proxy. */
export function mergeHeaders(instanceId: string, extra: HeaderRow[]): Record<string, string> {
  const headers = authHeaders(instanceId);
  for (const row of extra) {
    const key = row.name.trim().toLowerCase();
    if (!key) continue;
    headers[key] = row.value;
  }
  headers['x-requested-with'] = 'lite-ui';
  return headers;
}

export interface UnaryResult {
  status: number;
  durationMs: number;
  requestId: string | null;
  /** Pretty-printed JSON when parseable, raw text otherwise. */
  text: string;
  /** Response headers (lower-cased by the Headers API). */
  headers: Record<string, string>;
}

export async function inferUnary(
  instanceId: string,
  model: string,
  version: string | null,
  body: string,
  signal?: AbortSignal,
  extraHeaders: HeaderRow[] = [],
): Promise<UnaryResult> {
  const started = performance.now();
  const res = await fetch(`/api/i/${enc(instanceId)}${modelPath(model, version, 'infer')}`, {
    method: 'POST',
    headers: mergeHeaders(instanceId, extraHeaders),
    body,
    signal,
  });
  const raw = await res.text();
  const durationMs = performance.now() - started;
  let text = raw;
  try {
    text = JSON.stringify(JSON.parse(raw), null, 2);
  } catch {
    // Keep raw.
  }
  if (!res.ok) {
    let message = `HTTP ${res.status}`;
    try {
      const parsed: unknown = JSON.parse(raw);
      // Raw fetch bypasses client.ts — report an expired BFF session here.
      notifyBffUnauthorized(res.status, parsed);
      message = errorMessage(parsed, res.status);
    } catch {
      // Non-JSON error body: keep the status line.
    }
    throw new ApiError(res.status, res.headers.get('x-request-id'), raw, message);
  }
  return { status: res.status, durationMs, requestId: res.headers.get('x-request-id'), text, headers: Object.fromEntries(res.headers.entries()) };
}

export interface StreamCallbacks {
  onEvent: (payload: string) => void;
  onDone: (durationMs: number) => void;
  onError: (err: Error) => void;
  /** Fired once the response headers arrive (before the first event). */
  onHeaders?: (headers: Record<string, string>) => void;
  /**
   * Fired instead of `onDone` when the caller aborts the stream. Aborting is
   * not a successful completion, so callers that care must distinguish the
   * two; when omitted the promise still settles through `onDone`.
   */
  onAborted?: (durationMs: number) => void;
}

/** POST /events and consume the SSE stream; returns an abort function. */
export function streamEvents(
  instanceId: string,
  model: string,
  version: string | null,
  body: string,
  cb: StreamCallbacks,
  extraHeaders: HeaderRow[] = [],
): () => void {
  const controller = new AbortController();
  const started = performance.now();

  (async () => {
    const headers = mergeHeaders(instanceId, extraHeaders);
    // SSE is a transport contract, not a user preference: a custom header
    // must not downgrade the request to a buffered JSON response.
    headers['accept'] = 'text/event-stream';
    const res = await fetch(`/api/i/${enc(instanceId)}${modelPath(model, version, 'events')}`, {
      method: 'POST',
      headers,
      body,
      signal: controller.signal,
    });
    if (!res.ok) {
      const text = await res.text().catch(() => '');
      let message = `HTTP ${res.status}`;
      // Raw fetch bypasses client.ts — report an expired BFF session and
      // surface the instance's own message here, not just the status line.
      try {
        const parsed: unknown = JSON.parse(text);
        notifyBffUnauthorized(res.status, parsed);
        message = errorMessage(parsed, res.status);
      } catch {
        // Non-JSON error body: never a BFF session marker.
      }
      throw new ApiError(res.status, res.headers.get('x-request-id'), text, message);
    }
    cb.onHeaders?.(Object.fromEntries(res.headers.entries()));
    const reader = res.body!.getReader();
    const decoder = new TextDecoder();
    const parser = new SseParser();
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      for (const payload of parser.push(decoder.decode(value, { stream: true }))) {
        if (payload === SSE_DONE) {
          // Release the connection instead of waiting for the upstream to
          // close it on its own.
          await reader.cancel().catch(() => {});
          cb.onDone(performance.now() - started);
          return;
        }
        cb.onEvent(payload);
      }
    }
    // Connection closed without [DONE] — treat as done (server finished early).
    cb.onDone(performance.now() - started);
  })().catch((err) => {
    if (controller.signal.aborted) {
      // Aborted (Stop button / page unmount): the promise must still settle
      // so callers awaiting send() do not hang, but a stopped run is not a
      // success. Callers that pass onAborted get that signal; legacy callers
      // keep the onDone fallback.
      const elapsed = performance.now() - started;
      if (cb.onAborted) cb.onAborted(elapsed);
      else cb.onDone(elapsed);
      return;
    }
    cb.onError(err instanceof Error ? err : new Error(String(err)));
  });

  return () => controller.abort();
}

// ---- request templates (localStorage, per model) ---------------------------

export interface RequestTemplate {
  name: string;
  body: string;
}

const tplKey = (model: string) => `lite-ui-tpl:${model}`;

export function listTemplates(model: string): RequestTemplate[] {
  try {
    const raw = localStorage.getItem(tplKey(model));
    const parsed = raw ? (JSON.parse(raw) as unknown) : [];
    return Array.isArray(parsed) ? (parsed as RequestTemplate[]) : [];
  } catch {
    return [];
  }
}

export function saveTemplate(model: string, name: string, body: string) {
  const list = listTemplates(model).filter((t) => t.name !== name);
  list.push({ name, body });
  localStorage.setItem(tplKey(model), JSON.stringify(list));
}

export function deleteTemplate(model: string, name: string) {
  localStorage.setItem(tplKey(model), JSON.stringify(listTemplates(model).filter((t) => t.name !== name)));
}

// ---- history (module memory; cleared on page refresh) ----------------------

export interface HistoryEntry {
  id: number;
  at: number;
  model: string;
  versionA: string | null;
  versionB: string | null;
  mode: 'unary' | 'stream';
  body: string;
  ok: boolean;
  durationMs: number | null;
}

let history: HistoryEntry[] = [];
let historySeq = 1;
const listeners = new Set<() => void>();

export function addHistory(entry: Omit<HistoryEntry, 'id' | 'at'>) {
  history = [{ ...entry, id: historySeq++, at: Date.now() }, ...history].slice(0, 50);
  listeners.forEach((fn) => fn());
}

export function getHistory(): HistoryEntry[] {
  return history;
}

export function subscribeHistory(fn: () => void): () => void {
  listeners.add(fn);
  return () => listeners.delete(fn);
}

/** localStorage prefixes that may hold secrets, request bodies, or responses. */
const PLAYGROUND_STORAGE_PREFIXES = ['lite-ui-headers:', 'lite-ui-tpl:'];

/**
 * Remove everything the playground persisted for the current session: custom
 * headers (which can carry credentials), request templates, and the in-memory
 * history of bodies/responses. Unrelated `lite-ui-*` preferences such as the
 * theme are left untouched. Called when a session ends so the next user in the
 * same browser cannot see the previous user's requests.
 */
export function resetPlaygroundStorage() {
  for (let i = localStorage.length - 1; i >= 0; i -= 1) {
    const key = localStorage.key(i);
    if (key && PLAYGROUND_STORAGE_PREFIXES.some((prefix) => key.startsWith(prefix))) {
      localStorage.removeItem(key);
    }
  }
  history = [];
  historySeq = 1;
  listeners.forEach((fn) => fn());
}
