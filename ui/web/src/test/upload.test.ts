import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

// Mock the legacy multipart path so the small-file fallback is observable;
// keep the real key-prompt helpers available to the chunked path.
vi.mock('../api/mutations', async (importOriginal) => {
  const mod = await importOriginal<typeof import('../api/mutations')>();
  return {
    ...mod,
    uploadModelFiles: vi.fn(() => ({
      promise: Promise.resolve({ success: true, model: 'm', version: '1', files: [], loaded: true }),
      abort: vi.fn(),
    })),
  };
});

import { setKeyRequester, uploadModelFiles } from '../api/mutations';
import {
  isVersionExistsConflict,
  ownershipDenial,
  uploadModelChunked,
  uploadModelFilesResumable,
  __test__,
} from '../api/upload';
import { ApiError, isCancelledError } from '../api/client';

interface RecordedReq {
  url: string;
  method: string;
  body?: Blob;
  headers?: HeadersInit;
}

function adminKeyOf(req: RecordedReq | undefined): string | null {
  return req?.headers ? new Headers(req.headers).get('x-admin-key') : null;
}

/** A stateful fake of the chunked-upload API, driven through global fetch. */
function makeServer(opts: {
  chunkSize?: number;
  failFirstChunkOnce?: boolean;
  sessionExists?: boolean;
} = {}) {
  const chunkSize = opts.chunkSize ?? 8;
  const requests: RecordedReq[] = [];
  const chunks = new Map<string, Blob>();
  const sessions = new Set<string>();
  let sessionCounter = 0;
  let failedOnce = false;

  const json = (data: unknown, status = 200) =>
    new Response(JSON.stringify(data), {
      status,
      headers: { 'content-type': 'application/json' },
    });

  const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input);
    const method = init?.method ?? 'GET';
    requests.push({
      url,
      method,
      body: init?.body instanceof Blob ? init.body : undefined,
      headers: init?.headers,
    });

    const base = '/api/i/prod/v2/repository/models/m/versions/1/upload-sessions';
    if (url === base && method === 'POST') {
      const body = JSON.parse(String(init?.body)) as { files: { name: string; size: number }[] };
      const sid = `sess-${++sessionCounter}`;
      sessions.add(sid);
      for (const f of body.files) {
        for (let ci = 0; ci < Math.ceil(f.size / chunkSize); ci++) {
          if (opts.sessionExists && ci === 0) chunks.set(`0/${ci}`, new Blob(['x'.repeat(chunkSize)]));
        }
      }
      return json({ session_id: sid, chunk_size: chunkSize }, 201);
    }
    const getMatch = url.match(/upload-sessions\/([^/?]+)$/);
    if (getMatch && method === 'GET') {
      if (opts.sessionExists) {
        // Chunk 0 already landed in a previous browser session.
        return json({
          session_id: getMatch[1],
          chunk_size: chunkSize,
          state: 'uploading',
          files: [{ name: 'w.bin', size: 24, received_chunks: [0], complete: false }],
        });
      }
      if (!sessions.has(getMatch[1])) return json({ error: 'upload session not found' }, 404);
      // Rebuild the bitmap from what actually landed (the server's own
      // resume semantics): a retried complete must not re-receive chunks.
      const received = [...chunks.keys()]
        .filter((k) => k.startsWith('0/'))
        .map((k) => Number(k.slice(2)))
        .sort((a, b) => a - b);
      return json({
        session_id: getMatch[1],
        chunk_size: chunkSize,
        state: 'uploading',
        files: [{ name: 'w.bin', size: 24, received_chunks: received, complete: false }],
      });
    }
    const putMatch = url.match(/upload-sessions\/([^/]+)\/files\/(\d+)\/chunks\/(\d+)$/);
    if (putMatch && method === 'PUT') {
      if (opts.failFirstChunkOnce && !failedOnce) {
        failedOnce = true;
        return json({ error: 'boom' }, 500);
      }
      chunks.set(`${putMatch[2]}/${putMatch[3]}`, init?.body as Blob);
      return json({ received: Number(putMatch[3]) });
    }
    const completeMatch = url.match(/upload-sessions\/([^/]+)\/complete/);
    if (completeMatch && method === 'POST') {
      return json({ success: true, model: 'm', version: '1', files: ['w.bin'], loaded: true });
    }
    throw new Error(`unexpected request: ${method} ${url}`);
  });

  return { fetchMock, requests, chunks };
}

function fileOf(chunks: string[]): File {
  return new File(chunks, 'w.bin', { lastModified: 1234 });
}

async function blobText(b: Blob | undefined): Promise<string> {
  // jsdom's Blob lacks .text() — read via FileReader.
  if (!b) return '';
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => resolve(String(reader.result));
    reader.onerror = () => reject(reader.error);
    reader.readAsText(b);
  });
}

beforeEach(() => {
  localStorage.clear();
  sessionStorage.clear();
  vi.mocked(uploadModelFiles).mockClear();
});

afterEach(() => {
  vi.unstubAllGlobals();
  setKeyRequester(null);
});

describe('uploadModelChunked', () => {
  it('should_init_put_all_chunks_and_complete', async () => {
    const server = makeServer({ chunkSize: 8 });
    vi.stubGlobal('fetch', server.fetchMock);

    const file = fileOf(['abcdefgh', 'ijklmnop', 'qrst']); // 20 bytes → 3 chunks
    const handle = uploadModelChunked('prod', 'm', '1', [file], { retryDelayMs: 0 });
    const result = await handle.promise;

    expect(result.success).toBe(true);
    const methods = server.requests.map((r) => `${r.method} ${r.url}`);
    expect(methods[0]).toContain('POST');
    expect(methods[0]).toContain('upload-sessions');
    const puts = server.requests.filter((r) => r.method === 'PUT');
    expect(puts).toHaveLength(3);
    const assembled = (await Promise.all(puts.map((p) => blobText(p.body)))).join('');
    expect(assembled).toBe('abcdefghijklmnopqrst');
    expect(methods[methods.length - 1]).toContain('complete');
    // Session record cleaned after success.
    expect(localStorage.getItem(__test__.storageKey('prod', 'm', '1'))).toBeNull();
  });

  it('should_resume_from_server_bitmap_and_skip_received_chunks', async () => {
    const server = makeServer({ chunkSize: 8, sessionExists: true });
    vi.stubGlobal('fetch', server.fetchMock);

    // A stored session for the same file fingerprint.
    const file = fileOf(['abcdefgh', 'ijklmnop', 'qrstuvwx']); // 24 bytes
    localStorage.setItem(
      __test__.storageKey('prod', 'm', '1'),
      JSON.stringify({
        sessionId: 'sess-existing',
        fingerprints: [`w.bin:${file.size}:1234`],
      }),
    );

    const handle = uploadModelChunked('prod', 'm', '1', [file], { retryDelayMs: 0 });
    await handle.promise;

    const puts = server.requests.filter((r) => r.method === 'PUT');
    // Chunk 0 was already on the server — only 1 and 2 are sent.
    expect(puts).toHaveLength(2);
    expect(puts.every((p) => !p.url.endsWith('/chunks/0'))).toBe(true);
    // No init POST — the stored session was reused.
    expect(
      server.requests.some(
        (r) => r.method === 'POST' && r.url.endsWith('upload-sessions'),
      ),
    ).toBe(false);
  });

  it('should_reinit_when_the_stored_session_is_gone', async () => {
    const server = makeServer({ chunkSize: 8, sessionExists: false });
    vi.stubGlobal('fetch', server.fetchMock);

    const file = fileOf(['abcdefgh']);
    localStorage.setItem(
      __test__.storageKey('prod', 'm', '1'),
      JSON.stringify({ sessionId: 'sess-gone', fingerprints: [`w.bin:${file.size}:1234`] }),
    );

    const handle = uploadModelChunked('prod', 'm', '1', [file], { retryDelayMs: 0 });
    await handle.promise;

    expect(
      server.requests.some((r) => r.method === 'POST' && r.url.endsWith('upload-sessions')),
    ).toBe(true);
    expect(server.requests.filter((r) => r.method === 'PUT')).toHaveLength(1);
  });

  it('should_retry_a_failed_chunk_with_backoff', async () => {
    const server = makeServer({ chunkSize: 8, failFirstChunkOnce: true });
    vi.stubGlobal('fetch', server.fetchMock);

    const file = fileOf(['abcdefgh']);
    const handle = uploadModelChunked('prod', 'm', '1', [file], { retryDelayMs: 0 });
    const result = await handle.promise;

    expect(result.success).toBe(true);
    // One failed PUT + one successful retry.
    expect(server.requests.filter((r) => r.method === 'PUT')).toHaveLength(2);
  });

  it('should_report_progress_as_chunks_land', async () => {
    const server = makeServer({ chunkSize: 8 });
    vi.stubGlobal('fetch', server.fetchMock);

    const progress: Array<[number, number, number]> = [];
    const file = fileOf(['abcdefgh', 'ijklmnop']);
    const handle = uploadModelChunked('prod', 'm', '1', [file], {
      retryDelayMs: 0,
      onProgress: (percent, loaded, total) => progress.push([percent, loaded, total]),
    });
    await handle.promise;

    expect(progress.length).toBeGreaterThanOrEqual(2);
    const last = progress[progress.length - 1];
    expect(last).toEqual([100, 16, 16]);
  });

  it('should_reject_on_abort_without_completing', async () => {
    const server = makeServer({ chunkSize: 8 });
    // Never-resolving PUT to keep the upload in flight.
    server.fetchMock.mockImplementation(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.endsWith('upload-sessions')) {
        return new Response(JSON.stringify({ session_id: 'sess-1', chunk_size: 8 }), {
          status: 201,
        });
      }
      if (init?.method === 'PUT') {
        return new Promise<Response>((_resolve, reject) => {
          init.signal?.addEventListener('abort', () =>
            reject(new DOMException('aborted', 'AbortError')),
          );
        });
      }
      throw new Error(`unexpected: ${url}`);
    });
    vi.stubGlobal('fetch', server.fetchMock);

    const file = fileOf(['abcdefgh']);
    const handle = uploadModelChunked('prod', 'm', '1', [file], { retryDelayMs: 0 });
    handle.abort();
    await expect(handle.promise).rejects.toThrow(/cancelled|aborted/i);
    expect(server.requests.some((r) => r.url.includes('complete'))).toBe(false);
  });

  it('should_pass_force_to_the_complete_url', async () => {
    const server = makeServer({ chunkSize: 8 });
    vi.stubGlobal('fetch', server.fetchMock);

    const file = fileOf(['abcdefgh']);
    const handle = uploadModelChunked('prod', 'm', '1', [file], { retryDelayMs: 0, force: true });
    await handle.promise;

    const complete = server.requests.find((r) => r.url.includes('complete'));
    expect(complete?.url).toContain('force=true');
  });

  it('should_resume_with_force_after_a_409_without_reuploading_chunks', async () => {
    const server = makeServer({ chunkSize: 8 });
    // The first complete answers 409 (version exists); the retry succeeds.
    let conflicted = false;
    const baseMock = server.fetchMock.getMockImplementation();
    server.fetchMock.mockImplementation(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.includes('complete') && !conflicted) {
        conflicted = true;
        return new Response(
          JSON.stringify({
            error: {
              type: 'conflict_error',
              code: 'conflict',
              message: 'version 1 of model m already exists; pass ?force=true to overwrite',
              param: null,
            },
          }),
          { status: 409, headers: { 'content-type': 'application/json' } },
        );
      }
      return baseMock!(input, init);
    });
    vi.stubGlobal('fetch', server.fetchMock);

    const file = fileOf(['abcdefgh']);
    const first = uploadModelChunked('prod', 'm', '1', [file], { retryDelayMs: 0 });
    const err = await first.promise.catch((e: unknown) => e);
    expect(isVersionExistsConflict(err)).toBe(true);
    // The session record survives the 409 — the force retry resumes it.
    expect(localStorage.getItem(__test__.storageKey('prod', 'm', '1'))).not.toBeNull();

    server.requests.length = 0;
    const second = uploadModelChunked('prod', 'm', '1', [file], { retryDelayMs: 0, force: true });
    const result = await second.promise;
    expect(result.success).toBe(true);
    // Zero chunk PUTs: everything was already on the server.
    expect(server.requests.filter((r) => r.method === 'PUT')).toHaveLength(0);
    const complete = server.requests.find((r) => r.url.includes('complete'));
    expect(complete?.url).toContain('force=true');
  });
});

describe('uploadModelChunked cancellation', () => {
  const jsonResponse = (body: unknown, status = 200) =>
    new Response(JSON.stringify(body), {
      status,
      headers: { 'content-type': 'application/json' },
    });

  /** A request that only settles when its AbortSignal fires, emulating the
   * browser rejecting an in-flight fetch with AbortError. */
  function pendingUntilAbort(init?: RequestInit): Promise<Response> {
    return new Promise<Response>((_resolve, reject) => {
      init?.signal?.addEventListener('abort', () =>
        reject(new DOMException('The user aborted a request.', 'AbortError')),
      );
    });
  }

  async function expectCancelled(handle: ReturnType<typeof uploadModelChunked>) {
    const err = await handle.promise.catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect((err as ApiError).message).toBe('upload cancelled');
    expect(isCancelledError(err)).toBe(true);
  }

  it('should_report_upload_cancelled_when_aborted_during_session_init', async () => {
    const fetchMock = vi.fn((_input: RequestInfo | URL, init?: RequestInit) =>
      pendingUntilAbort(init),
    );
    vi.stubGlobal('fetch', fetchMock);

    const handle = uploadModelChunked('prod', 'm', '1', [fileOf(['abcdefgh'])], {
      retryDelayMs: 0,
    });
    handle.abort();
    await expectCancelled(handle);
  });

  it('should_report_upload_cancelled_when_aborted_during_a_chunk_put', async () => {
    const fetchMock = vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (init?.method === 'POST' && url.endsWith('upload-sessions')) {
        return Promise.resolve(jsonResponse({ session_id: 'sess-1', chunk_size: 8 }, 201));
      }
      if (init?.method === 'PUT') return pendingUntilAbort(init);
      throw new Error(`unexpected: ${url}`);
    });
    vi.stubGlobal('fetch', fetchMock);

    const handle = uploadModelChunked('prod', 'm', '1', [fileOf(['abcdefgh'])], {
      retryDelayMs: 0,
    });
    await vi.waitFor(() =>
      expect(fetchMock.mock.calls.some((c) => c[1]?.method === 'PUT')).toBe(true),
    );
    handle.abort();
    await expectCancelled(handle);
  });

  it('should_report_upload_cancelled_when_aborted_during_complete', async () => {
    const fetchMock = vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (init?.method === 'POST' && url.endsWith('upload-sessions')) {
        return Promise.resolve(jsonResponse({ session_id: 'sess-1', chunk_size: 8 }, 201));
      }
      if (init?.method === 'PUT') {
        return Promise.resolve(jsonResponse({ received: 0 }));
      }
      if (init?.method === 'POST' && url.includes('/complete')) {
        return pendingUntilAbort(init);
      }
      throw new Error(`unexpected: ${url}`);
    });
    vi.stubGlobal('fetch', fetchMock);

    const handle = uploadModelChunked('prod', 'm', '1', [fileOf(['abcdefgh'])], {
      retryDelayMs: 0,
    });
    await vi.waitFor(() =>
      expect(fetchMock.mock.calls.some((c) => String(c[0]).includes('/complete'))).toBe(true),
    );
    handle.abort();
    await expectCancelled(handle);
  });

  it('should_keep_genuine_network_errors_distinct_from_cancellation', async () => {
    const fetchMock = vi.fn(async (_input: RequestInfo | URL, _init?: RequestInit) => {
      throw new TypeError('Failed to fetch');
    });
    vi.stubGlobal('fetch', fetchMock);

    const file = fileOf(['abcdefgh']);
    const handle = uploadModelChunked('prod', 'm', '1', [file], { retryDelayMs: 0 });
    const err = await handle.promise.catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect((err as ApiError).status).toBe(0);
    // The init request failed for real; the user did not cancel anything.
    expect((err as ApiError).message).toBe('Failed to fetch');
    expect(isCancelledError(err)).toBe(false);
  });
});

describe('upload admin key prompt', () => {
  it('should_prompt_for_the_key_and_send_it_before_the_first_request', async () => {
    const prompt = vi.fn(async () => 'typed-key');
    setKeyRequester(prompt);
    const server = makeServer({ chunkSize: 8 });
    vi.stubGlobal('fetch', server.fetchMock);

    const handle = uploadModelChunked('prod', 'm', '1', [fileOf(['abcdefgh'])], {
      retryDelayMs: 0,
    });
    await handle.promise;

    expect(prompt).toHaveBeenCalledWith('prod');
    const init = server.requests.find(
      (r) => r.method === 'POST' && r.url.endsWith('upload-sessions'),
    );
    expect(adminKeyOf(init)).toBe('typed-key');
  });

  it('should_abort_without_a_request_when_the_key_prompt_is_cancelled', async () => {
    setKeyRequester(async () => null);
    const server = makeServer({ chunkSize: 8 });
    vi.stubGlobal('fetch', server.fetchMock);

    const handle = uploadModelChunked('prod', 'm', '1', [fileOf(['abcdefgh'])], {
      retryDelayMs: 0,
    });
    await expect(handle.promise).rejects.toThrow('upload cancelled');
    expect(server.requests).toHaveLength(0);
  });
});

describe('error classification', () => {
  it('should_detect_the_version_exists_conflict_only', () => {
    const conflict = new ApiError(
      409,
      null,
      {
        error: {
          type: 'conflict_error',
          code: 'conflict',
          message: 'version 1 of model m already exists; pass ?force=true to overwrite',
          param: null,
        },
      },
      'conflict',
    );
    expect(isVersionExistsConflict(conflict)).toBe(true);
    // Other 409s (missing chunks, session completing, too many sessions)
    // must NOT trigger the overwrite flow.
    const other = new ApiError(
      409,
      null,
      {
        error: {
          type: 'conflict_error',
          code: 'conflict',
          message: "file 'w.bin' is missing 2 chunks",
          param: null,
        },
      },
      'conflict',
    );
    expect(isVersionExistsConflict(other)).toBe(false);
    expect(isVersionExistsConflict(new ApiError(500, null, null, 'boom'))).toBe(false);
    expect(isVersionExistsConflict(new Error('nope'))).toBe(false);
  });

  it('should_extract_ownership_denial_details', () => {
    const denied = new ApiError(
      403,
      null,
      { error: 'forbidden', reason: 'not_version_owner', owner: 'op1' },
      'forbidden',
    );
    expect(ownershipDenial(denied)).toEqual({ reason: 'not_version_owner', owner: 'op1' });
    const adminOnly = new ApiError(403, null, { error: 'forbidden', reason: 'admin_required' }, 'forbidden');
    expect(ownershipDenial(adminOnly)).toEqual({ reason: 'admin_required', owner: undefined });
    // CSRF 403s and role 403s have a different shape — not ownership denials.
    expect(ownershipDenial(new ApiError(403, null, { error: 'csrf_header_missing' }, 'forbidden'))).toBeNull();
    expect(ownershipDenial(new ApiError(401, null, null, 'nope'))).toBeNull();
  });
});

describe('uploadModelFilesResumable', () => {
  it('should_use_legacy_multipart_for_small_files', async () => {
    const server = makeServer();
    vi.stubGlobal('fetch', server.fetchMock);

    const file = fileOf(['tiny']);
    const handle = uploadModelFilesResumable('prod', 'm', '1', [file]);
    await handle.promise;

    expect(uploadModelFiles).toHaveBeenCalledTimes(1);
    expect(server.requests).toHaveLength(0);
  });
});
