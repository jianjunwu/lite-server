//! Resumable model download (>1GiB files).
//!
//! With the File System Access API the download streams straight to disk
//! via Range requests: progress ({etag, offset}) lives in localStorage, so
//! an interrupted download resumes with `Range: bytes={offset}-` guarded by
//! `If-Range` (a changed representation answers 200 and the download simply
//! restarts from zero). Browsers without the API fall back to plain anchor
//! navigation — the old behavior, no resume.

import { ApiError, getAdminKey, notifyBffUnauthorized } from './client';

// Not yet in the TS dom lib version this project pins.
declare global {
  interface Window {
    showSaveFilePicker?: (opts?: {
      suggestedName?: string;
    }) => Promise<FileSystemFileHandle>;
  }
}

const enc = encodeURIComponent;

/** Persist resume state at most once per this many bytes. */
const PERSIST_EVERY_BYTES = 4 * 1024 * 1024;

export interface DownloadHandle {
  promise: Promise<{ fileName: string }>;
  abort: () => void;
}

export interface DownloadOptions {
  onProgress?: (percent: number, loaded: number, total: number) => void;
}

interface ResumeState {
  etag: string;
  offset: number;
  fileName: string;
}

function storageKey(inst: string, model: string, version: string): string {
  return `lite-ui-download:${inst}:${model}:${version}`;
}

function loadState(key: string): ResumeState | null {
  try {
    const raw = localStorage.getItem(key);
    return raw ? (JSON.parse(raw) as ResumeState) : null;
  } catch {
    return null;
  }
}

export function canResumeDownload(): boolean {
  return typeof window !== 'undefined' && typeof window.showSaveFilePicker === 'function';
}

function suggestedName(model: string, version: string): string {
  return `${model}_v${version}.lma`;
}

/** Total representation length from a 200 (Content-Length) or 206 (Content-Range). */
function totalFrom(res: Response): number {
  const contentRange = res.headers.get('content-range');
  const match = contentRange?.match(/\/(\d+)$/);
  if (match) return Number(match[1]);
  return Number(res.headers.get('content-length') ?? 0);
}

export function downloadModelPackage(
  instanceId: string,
  model: string,
  version: string,
  opts: DownloadOptions = {},
): DownloadHandle {
  const url = `/api/i/${enc(instanceId)}/v2/repository/models/${enc(model)}/versions/${enc(version)}/download`;

  if (!canResumeDownload()) {
    // Fallback: no resume possible — hand the URL to the browser wholesale.
    const promise = (async () => {
      const a = document.createElement('a');
      a.href = url;
      a.download = suggestedName(model, version);
      document.body.appendChild(a);
      a.click();
      a.remove();
      return { fileName: suggestedName(model, version) };
    })();
    return { promise, abort: () => {} };
  }

  const controller = new AbortController();
  const key = storageKey(instanceId, model, version);

  const promise = (async (): Promise<{ fileName: string }> => {
    const stored = loadState(key);
    const fileName = stored?.fileName ?? suggestedName(model, version);
    let handle: FileSystemFileHandle | null = null;
    let resumeFrom = 0;

    // Resume is only safe when the picked file already holds exactly the
    // stored prefix AND the stored representation is still identifiable by
    // its ETag. Validate before the ranged request, so a mismatch never
    // produces bytes we cannot place.
    if (stored && stored.offset > 0 && stored.etag) {
      try {
        handle = await window.showSaveFilePicker!({ suggestedName: fileName });
      } catch (err) {
        if (err instanceof DOMException && err.name === 'AbortError') {
          throw new ApiError(0, null, null, 'download cancelled');
        }
        throw err;
      }
      if (controller.signal.aborted) throw new ApiError(0, null, null, 'download cancelled');
      let size = -1;
      try {
        size = (await handle.getFile()).size;
      } catch {
        size = -1;
      }
      if (size === stored.offset) {
        resumeFrom = stored.offset;
      } else {
        // The chosen file is not the partial one we remembered (new file,
        // different file, or truncated): forget the prefix and rewrite.
        localStorage.removeItem(key);
      }
    }

    // A 416 answers a Range the representation no longer satisfies: drop the
    // stale resume state and redo the request from zero exactly once.
    let retriedFromZero = false;
    let res: Response;
    for (;;) {
      // Plain object, not a Headers instance: undici's Headers classifies
      // `range` as a no-cors-forbidden name and silently drops it, which
      // would turn every resume into a full re-download.
      const headers: Record<string, string> = { 'x-requested-with': 'lite-ui' };
      const adminKey = getAdminKey(instanceId);
      if (adminKey) headers['x-admin-key'] = adminKey;
      if (resumeFrom > 0) {
        headers['range'] = `bytes=${resumeFrom}-`;
        headers['if-range'] = stored!.etag;
      }
      try {
        res = await fetch(url, { headers, signal: controller.signal });
      } catch (err) {
        if (controller.signal.aborted) throw new ApiError(0, null, null, 'download cancelled');
        throw new ApiError(0, null, null, err instanceof Error ? err.message : 'network error');
      }
      if (res.status === 416 && resumeFrom > 0 && !retriedFromZero) {
        retriedFromZero = true;
        resumeFrom = 0;
        localStorage.removeItem(key);
        await res.body?.cancel().catch(() => {});
        continue;
      }
      break;
    }
    if (!res.ok) {
      const body = await res.json().catch(() => null);
      notifyBffUnauthorized(res.status, body);
      throw new ApiError(res.status, res.headers.get('x-request-id'), body, `HTTP ${res.status}`);
    }

    const etag = res.headers.get('etag') ?? '';
    const total = totalFrom(res);
    // A 206 resumes at the stored offset; a 200 (no range support, a stale
    // If-Range, or a 416 retry) replaces the file from byte 0.
    const resuming = res.status === 206 && resumeFrom > 0;
    let offset = resuming ? resumeFrom : 0;

    if (!handle) {
      try {
        handle = await window.showSaveFilePicker!({ suggestedName: fileName });
      } catch (err) {
        // The response body is still streaming — abort and cancel it so the
        // connection frees immediately instead of relaying the whole pack.
        controller.abort();
        await res.body?.cancel().catch(() => {});
        if (err instanceof DOMException && err.name === 'AbortError') {
          throw new ApiError(0, null, null, 'download cancelled');
        }
        throw err;
      }
    }

    let writable: FileSystemWritableFileStream;
    try {
      // keepExistingData only for a validated 206: every other path must
      // truncate, or bytes from a previous attempt remain past the new end.
      writable = await handle.createWritable({ keepExistingData: resuming });
    } catch (err) {
      controller.abort();
      await res.body?.cancel().catch(() => {});
      throw err;
    }

    const persist = () => {
      localStorage.setItem(key, JSON.stringify({ etag, offset, fileName } satisfies ResumeState));
    };

    let sincePersist = 0;
    const report = () => {
      if (total > 0) opts.onProgress?.(Math.round((offset / total) * 100), offset, total);
    };
    const reader = res.body?.getReader();
    try {
      if (reader) {
        for (;;) {
          const { done, value } = await reader.read();
          if (done) break;
          await writable.write({ type: 'write', position: offset, data: value });
          offset += value.byteLength;
          sincePersist += value.byteLength;
          if (sincePersist >= PERSIST_EVERY_BYTES) {
            persist();
            sincePersist = 0;
          }
          report();
        }
      }
      await writable.close();
    } catch (err) {
      // Keep the written bytes and the resume state — the next attempt
      // picks up at `offset`. Release the writer and the response stream.
      persist();
      await writable.abort().catch(() => {});
      try {
        await reader?.cancel();
      } catch {
        // Already errored/closed by the network failure.
      }
      await res.body?.cancel().catch(() => {});
      if (controller.signal.aborted) throw new ApiError(0, null, null, 'download cancelled');
      // A real write/network error must surface as itself, not as a cancel.
      throw err instanceof Error ? err : new Error(String(err));
    }

    localStorage.removeItem(key);
    report();
    return { fileName };
  })();

  return { promise, abort: () => controller.abort() };
}

/** Test-only surface. */
export const __test__ = { storageKey };
