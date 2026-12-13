//! Resumable model download (>1GiB files).
//!
//! With the File System Access API the download streams straight to disk
//! via Range requests: progress ({etag, offset}) lives in localStorage, so
//! an interrupted download resumes with `Range: bytes={offset}-` guarded by
//! `If-Range` (a changed representation answers 200 and the download simply
//! restarts from zero). Browsers without the API fall back to plain anchor
//! navigation — the old behavior, no resume.

import { ApiError, notifyBffUnauthorized } from './client';
import { resolveAdminKeyForTransfer } from './mutations';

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

/** Fingerprint window: enough to tell two same-size partial files apart. */
const PREFIX_HASH_LIMIT = 64 * 1024;

/** The authenticated fallback keeps the whole package in memory as a Blob, so
 * it is capped; larger artifacts need the streamed File System Access path. */
const AUTHENTICATED_FALLBACK_LIMIT_BYTES = 1024 * 1024 * 1024;

/** Save an in-memory response as a file through a temporary object URL. */
function saveBlob(blob: Blob, fileName: string) {
  const objectUrl = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = objectUrl;
  a.download = fileName;
  document.body.appendChild(a);
  a.click();
  a.remove();
  // Revoke after the click has been dispatched; revoking synchronously can
  // cancel the download in some browsers. Capture the function now so a
  // later global teardown cannot leave the URL allocated.
  const revoke = URL.revokeObjectURL?.bind(URL);
  if (revoke) setTimeout(() => revoke(objectUrl), 0);
}

export interface DownloadHandle {
  promise: Promise<{ fileName: string }>;
  abort: () => void;
  /** False for the anchor fallback, which cannot cancel the browser download. */
  cancellable?: boolean;
}

export interface DownloadOptions {
  onProgress?: (percent: number, loaded: number, total: number) => void;
}

interface ResumeState {
  etag: string;
  offset: number;
  fileName: string;
  /** SHA-256 of the first min(offset, 64 KiB) bytes that were written. */
  prefixHash?: string;
}

async function sha256Hex(bytes: Uint8Array): Promise<string | null> {
  const subtle =
    typeof globalThis.crypto !== 'undefined' ? globalThis.crypto.subtle : undefined;
  if (!subtle) return null;
  try {
    const digest = await subtle.digest('SHA-256', bytes);
    return Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, '0')).join('');
  } catch {
    return null;
  }
}

/** jsdom's Blob has no arrayBuffer(); fall back to FileReader. */
async function readBlobBytes(blob: Blob): Promise<Uint8Array> {
  const withArrayBuffer = blob as Blob & { arrayBuffer?: () => Promise<ArrayBuffer> };
  if (typeof withArrayBuffer.arrayBuffer === 'function') {
    return new Uint8Array(await withArrayBuffer.arrayBuffer());
  }
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => resolve(new Uint8Array(reader.result as ArrayBuffer));
    reader.onerror = () => reject(reader.error);
    reader.readAsArrayBuffer(blob);
  });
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
    // Fallback: no resume and no cancel handle. A browser-side admin key
    // cannot ride on an anchor navigation (it takes no headers), so when one
    // is stored the package is fetched with the header and saved from a Blob.
    // Without a key the browser-owned anchor download stays the cheapest path.
    const promise = (async (): Promise<{ fileName: string }> => {
      // A download stream cannot be retried after a 401 without restarting
      // the transfer, so prompt for the key before the first request.
      const adminKey = await resolveAdminKeyForTransfer(instanceId);
      if (adminKey === null) throw new ApiError(0, null, null, 'download cancelled');
      const fileName = suggestedName(model, version);
      const headers: Record<string, string> = { 'x-requested-with': 'lite-ui' };
      if (adminKey) headers['x-admin-key'] = adminKey;
      const request = async (init: RequestInit): Promise<Response> => {
        try {
          return await fetch(url, { ...init, headers: { ...headers, ...init.headers } });
        } catch (err) {
          throw new ApiError(0, null, null, err instanceof Error ? err.message : 'network error');
        }
      };
      const fail = async (res: Response): Promise<never> => {
        const body = await res.json().catch(() => null);
        notifyBffUnauthorized(res.status, body);
        throw new ApiError(res.status, res.headers.get('x-request-id'), body, `HTTP ${res.status}`);
      };

      if (adminKey) {
        const res = await request({ method: 'GET' });
        if (!res.ok) await fail(res);
        const declared = Number(res.headers.get('content-length') ?? 0);
        if (declared > AUTHENTICATED_FALLBACK_LIMIT_BYTES) {
          await res.body?.cancel().catch(() => {});
          const limitMiB = Math.floor(AUTHENTICATED_FALLBACK_LIMIT_BYTES / (1024 * 1024));
          throw new ApiError(
            0,
            null,
            null,
            `download is too large for the authenticated in-browser fallback (limit ${limitMiB} MiB)`,
          );
        }
        saveBlob(await res.blob(), fileName);
        return { fileName };
      }

      let res = await request({ method: 'HEAD' });
      if (!res.ok) {
        // Some servers reject HEAD; a one-byte ranged GET is equivalent.
        res = await request({ headers: { range: 'bytes=0-0' } });
        if (res.ok) await res.body?.cancel().catch(() => {});
      }
      if (!res.ok) await fail(res);

      const a = document.createElement('a');
      a.href = url;
      a.download = fileName;
      document.body.appendChild(a);
      a.click();
      a.remove();
      return { fileName };
    })();
    return { promise, abort: () => {}, cancellable: false };
  }

  const controller = new AbortController();
  const key = storageKey(instanceId, model, version);

  const promise = (async (): Promise<{ fileName: string }> => {
    // Same as the anchor fallback: the stream cannot be replayed, so resolve
    // the admin key before opening the picker or issuing any request.
    const adminKey = await resolveAdminKeyForTransfer(instanceId);
    if (controller.signal.aborted || adminKey === null) {
      throw new ApiError(0, null, null, 'download cancelled');
    }

    const stored = loadState(key);
    const fileName = stored?.fileName ?? suggestedName(model, version);
    let handle: FileSystemFileHandle | null = null;
    let resumeFrom = 0;
    let resumePrefixHash: string | null = null;

    // The picker requires transient user activation, which expires after a
    // few seconds. A cold pack can take minutes to send its first byte, so
    // opening the picker only after the response arrives throws a
    // SecurityError in Chromium/Edge. Choose the destination before issuing
    // any request, on both the resume and fresh paths.
    const pickFile = async (): Promise<FileSystemFileHandle> => {
      let picked: FileSystemFileHandle;
      try {
        picked = await window.showSaveFilePicker!({ suggestedName: fileName });
      } catch (err) {
        if (err instanceof DOMException && err.name === 'AbortError') {
          throw new ApiError(0, null, null, 'download cancelled');
        }
        throw err;
      }
      if (controller.signal.aborted) throw new ApiError(0, null, null, 'download cancelled');
      return picked;
    };

    // Resume is only safe when the picked file already holds exactly the
    // stored prefix AND the stored representation is still identifiable by
    // its ETag. Size alone cannot tell two same-size partials apart, so a
    // fingerprint of the first bytes is compared too. A mismatch forgets
    // the state and rewrites from zero.
    if (stored && stored.offset > 0 && stored.etag) {
      handle = await pickFile();
      let existing: File | null = null;
      try {
        existing = await handle.getFile();
      } catch {
        existing = null;
      }
      let prefixMatches = existing !== null && existing.size === stored.offset;
      if (prefixMatches && stored.prefixHash && existing) {
        try {
          const length = Math.min(stored.offset, PREFIX_HASH_LIMIT);
          const bytes = await readBlobBytes(existing.slice(0, length));
          prefixMatches = (await sha256Hex(bytes)) === stored.prefixHash;
        } catch {
          prefixMatches = false;
        }
      }
      if (prefixMatches && existing) {
        resumeFrom = stored.offset;
        resumePrefixHash = stored.prefixHash ?? null;
        // Legacy state predates fingerprints: seed one from the existing
        // file so a later pause can still be validated.
        if (!resumePrefixHash) {
          try {
            const length = Math.min(stored.offset, PREFIX_HASH_LIMIT);
            resumePrefixHash = await sha256Hex(await readBlobBytes(existing.slice(0, length)));
          } catch {
            resumePrefixHash = null;
          }
        }
      } else {
        // The chosen file is not the partial one we remembered (new file,
        // different file, truncated, or different content): forget the
        // resumable prefix and rewrite.
        localStorage.removeItem(key);
      }
    }

    if (!handle) {
      // Fresh download, or stored state unusable from the outset (offset 0
      // or missing ETag): pick before the request for the same activation
      // reason as the resume path.
      handle = await pickFile();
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
    // Retain the first min(offset, 64 KiB) bytes written this run (or keep
    // the stored hash on a validated 206) to fingerprint the partial file.
    let prefixHash: string | null = resuming ? resumePrefixHash : null;
    let prefixBuffer: Uint8Array | null = resuming ? null : new Uint8Array(PREFIX_HASH_LIMIT);
    let prefixLength = 0;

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

    const persist = async () => {
      let hash = prefixHash;
      if (!hash && prefixBuffer) {
        hash = await sha256Hex(prefixBuffer.subarray(0, prefixLength));
        // Cache it: the prefix never changes, and persisting happens every
        // few megabytes.
        prefixHash = hash;
      }
      const state: ResumeState = { etag, offset, fileName };
      if (hash) state.prefixHash = hash;
      localStorage.setItem(key, JSON.stringify(state));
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
          if (prefixBuffer && prefixLength < PREFIX_HASH_LIMIT) {
            const take = Math.min(value.byteLength, PREFIX_HASH_LIMIT - prefixLength);
            prefixBuffer.set(value.subarray(0, take), prefixLength);
            prefixLength += take;
          }
          offset += value.byteLength;
          sincePersist += value.byteLength;
          if (sincePersist >= PERSIST_EVERY_BYTES) {
            await persist();
            sincePersist = 0;
          }
          report();
        }
      }
      await writable.close();
    } catch (err) {
      // Keep the written bytes and the resume state — the next attempt
      // picks up at `offset`. Release the writer and the response stream.
      await persist();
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
export const __test__ = { storageKey, AUTHENTICATED_FALLBACK_LIMIT_BYTES };
