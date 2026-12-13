import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { downloadModelPackage, __test__ } from '../api/download';
import { ApiError, setAdminKey } from '../api/client';
import { setKeyRequester } from '../api/mutations';

interface WriteRec {
  position: number;
  data: Uint8Array;
}

interface PickerOptions {
  /** Size of the file already on disk; the resume paths read this first. */
  fileSize?: number;
  /** Existing file content when the resume check needs to read the prefix. */
  fileContent?: string;
  /** Fail the first write, as a disk fault would. */
  writeError?: Error;
}

function installPicker(opts: PickerOptions = {}) {
  const writes: WriteRec[] = [];
  const order: string[] = [];
  const state = {
    closed: false,
    aborted: false,
    writableOpts: [] as Array<{ keepExistingData?: boolean }>,
  };
  let failedWrite = false;
  const writable = {
    write: vi.fn(async (chunk: { type: string; position?: number; data: Uint8Array }) => {
      if (opts.writeError && !failedWrite) {
        failedWrite = true;
        throw opts.writeError;
      }
      writes.push({ position: chunk.position ?? -1, data: chunk.data });
    }),
    close: vi.fn(async () => {
      state.closed = true;
    }),
    abort: vi.fn(async () => {
      state.aborted = true;
    }),
  };
  const getFile = vi.fn(async () => {
    order.push('getFile');
    if (opts.fileContent !== undefined) return new File([opts.fileContent], 'partial');
    return { size: opts.fileSize ?? 0 } as File;
  });
  const picker = vi.fn(async (_opts?: { suggestedName?: string }) => {
    order.push('pick');
    return {
      createWritable: async (o: { keepExistingData?: boolean }) => {
        state.writableOpts.push(o);
        return writable;
      },
      getFile,
    };
  });
  (window as unknown as { showSaveFilePicker: unknown }).showSaveFilePicker = picker;
  return { writes, state, picker, getFile, order };
}

function streamOf(parts: string[]): ReadableStream<Uint8Array> {
  return new ReadableStream({
    start(controller) {
      for (const p of parts) controller.enqueue(new TextEncoder().encode(p));
      controller.close();
    },
  });
}

function okResponse(parts: string[], init?: { status?: number; headers?: Record<string, string> }) {
  return new Response(streamOf(parts), {
    status: init?.status ?? 200,
    headers: init?.headers,
  });
}

beforeEach(() => {
  localStorage.clear();
  sessionStorage.clear();
});

afterEach(() => {
  vi.unstubAllGlobals();
  setKeyRequester(null);
  delete (window as unknown as { showSaveFilePicker?: unknown }).showSaveFilePicker;
});

describe('downloadModelPackage', () => {
  it('should_stream_fresh_download_to_disk_and_clear_state', async () => {
    const { writes, state } = installPicker();
    const fetchMock = vi.fn(async (_input: RequestInfo | URL, _init?: RequestInit) =>
      okResponse(['01234', '56789'], { headers: { etag: '"e1"', 'content-length': '10' } }),
    );
    vi.stubGlobal('fetch', fetchMock);

    const progress: Array<[number, number, number]> = [];
    const handle = downloadModelPackage('prod', 'm', '1', {
      onProgress: (p, loaded, total) => progress.push([p, loaded, total]),
    });
    const result = await handle.promise;

    expect(result.fileName).toBe('m_v1.lma');
    expect(writes.map((w) => w.position)).toEqual([0, 5]);
    expect(writes.map((w) => new TextDecoder().decode(w.data)).join('')).toBe('0123456789');
    expect(state.closed).toBe(true);
    // A fresh download must truncate whatever was already at the chosen path;
    // appending would leave stale bytes past the new end.
    expect(state.writableOpts).toEqual([{ keepExistingData: false }]);
    expect(localStorage.getItem(__test__.storageKey('prod', 'm', '1'))).toBeNull();
    expect(progress[progress.length - 1]).toEqual([100, 10, 10]);
    // No Range header on a fresh download.
    const reqHeaders = (fetchMock.mock.calls[0][1] as RequestInit).headers as Record<string, string>;
    expect('range' in reqHeaders).toBe(false);
  });

  it('should_open_the_save_picker_before_starting_a_fresh_download', async () => {
    // The picker needs the click's transient user activation. A cold pack can
    // stall for minutes before the first byte, so fetching first would let
    // the activation expire and make showSaveFilePicker throw SecurityError.
    const { order } = installPicker();
    const fetchMock = vi.fn(async (_input: RequestInfo | URL, _init?: RequestInit) => {
      order.push('fetch');
      return okResponse(['0123456789'], { headers: { etag: '"e1"', 'content-length': '10' } });
    });
    vi.stubGlobal('fetch', fetchMock);

    const handle = downloadModelPackage('prod', 'm', '1');
    await handle.promise;

    expect(order).toEqual(['pick', 'fetch']);
  });

  it('should_resume_from_stored_offset_with_if_range', async () => {
    const { writes, state, getFile, order } = installPicker({ fileSize: 5 });
    localStorage.setItem(
      __test__.storageKey('prod', 'm', '1'),
      JSON.stringify({ etag: '"e1"', offset: 5, fileName: 'm_v1.lma' }),
    );
    const fetchMock = vi.fn(async (_input: RequestInfo | URL, _init?: RequestInit) => {
      order.push('fetch');
      return okResponse(['56789'], {
        status: 206,
        headers: {
          etag: '"e1"',
          'content-range': 'bytes 5-9/10',
          'content-length': '5',
        },
      });
    });
    vi.stubGlobal('fetch', fetchMock);

    const handle = downloadModelPackage('prod', 'm', '1');
    await handle.promise;

    // Resume is only safe once the picked file is known to hold exactly the
    // stored prefix; that check must happen before the ranged request.
    expect(getFile).toHaveBeenCalledTimes(1);
    expect(order).toEqual(['pick', 'getFile', 'fetch']);
    const reqHeaders = (fetchMock.mock.calls[0][1] as RequestInit).headers as Record<string, string>;
    expect(reqHeaders['range']).toBe('bytes=5-');
    expect(reqHeaders['if-range']).toBe('"e1"');
    expect(state.writableOpts).toEqual([{ keepExistingData: true }]);
    expect(writes.map((w) => w.position)).toEqual([5]);
  });

  it('should_restart_from_zero_and_truncate_when_the_target_file_size_mismatches', async () => {
    // localStorage remembers 5 bytes, but the picked file is empty (or a
    // different file): appending at 5 would corrupt the artifact.
    const { writes, state, getFile, order } = installPicker({ fileSize: 0 });
    localStorage.setItem(
      __test__.storageKey('prod', 'm', '1'),
      JSON.stringify({ etag: '"e1"', offset: 5, fileName: 'm_v1.lma' }),
    );
    const fetchMock = vi.fn(async (_input: RequestInfo | URL, _init?: RequestInit) => {
      order.push('fetch');
      return okResponse(['0123456789'], { headers: { etag: '"e1"', 'content-length': '10' } });
    });
    vi.stubGlobal('fetch', fetchMock);

    const handle = downloadModelPackage('prod', 'm', '1');
    await handle.promise;

    expect(getFile).toHaveBeenCalledTimes(1);
    expect(order).toEqual(['pick', 'getFile', 'fetch']);
    const reqHeaders = (fetchMock.mock.calls[0][1] as RequestInit).headers as Record<string, string>;
    // No usable prefix → no ranged request at all.
    expect('range' in reqHeaders).toBe(false);
    expect(state.writableOpts).toEqual([{ keepExistingData: false }]);
    expect(writes.map((w) => w.position)).toEqual([0]);
    expect(writes.map((w) => new TextDecoder().decode(w.data)).join('')).toBe('0123456789');
  });

  it('should_retry_from_zero_once_and_truncate_when_the_server_answers_416', async () => {
    // A 416 means the stored offset no longer addresses this representation
    // (replaced artifact, stale state). Drop the resume state and redo the
    // request from byte 0 — exactly once.
    const { writes, state, order } = installPicker({ fileSize: 5 });
    localStorage.setItem(
      __test__.storageKey('prod', 'm', '1'),
      JSON.stringify({ etag: '"e1"', offset: 5, fileName: 'm_v1.lma' }),
    );
    const staleCancel = vi.fn();
    const fetchMock = vi.fn(async (_input: RequestInfo | URL, _init?: RequestInit) => {
      order.push('fetch');
      if (fetchMock.mock.calls.length === 1) {
        return new Response(
          new ReadableStream({
            start(controller) {
              controller.enqueue(new TextEncoder().encode('{"error":"range"}'));
            },
            cancel: staleCancel,
          }),
          { status: 416, headers: { 'content-type': 'application/json' } },
        );
      }
      return okResponse(['0123456789'], { headers: { etag: '"e1"', 'content-length': '10' } });
    });
    vi.stubGlobal('fetch', fetchMock);

    const handle = downloadModelPackage('prod', 'm', '1');
    await handle.promise;

    expect(fetchMock).toHaveBeenCalledTimes(2);
    const first = (fetchMock.mock.calls[0][1] as RequestInit).headers as Record<string, string>;
    const second = (fetchMock.mock.calls[1][1] as RequestInit).headers as Record<string, string>;
    expect(first['range']).toBe('bytes=5-');
    expect('range' in second).toBe(false);
    // The doomed 416 body must be released before the retry request.
    expect(staleCancel).toHaveBeenCalled();
    expect(state.writableOpts).toEqual([{ keepExistingData: false }]);
    expect(writes.map((w) => w.position)).toEqual([0]);
    expect(localStorage.getItem(__test__.storageKey('prod', 'm', '1'))).toBeNull();
  });

  it('should_restart_from_zero_when_server_returns_200_to_a_ranged_request', async () => {
    const { writes, state, picker } = installPicker({ fileSize: 5 });
    localStorage.setItem(
      __test__.storageKey('prod', 'm', '1'),
      JSON.stringify({ etag: '"stale"', offset: 5, fileName: 'm_v1.lma' }),
    );
    // ETag changed server-side: the ranged request gets a full 200 body.
    const fetchMock = vi.fn(async (_input: RequestInfo | URL, _init?: RequestInit) =>
      okResponse(['0123456789'], { headers: { etag: '"e2"', 'content-length': '10' } }),
    );
    vi.stubGlobal('fetch', fetchMock);

    const handle = downloadModelPackage('prod', 'm', '1');
    await handle.promise;

    // The full body replaces the file: do not keep the stale 5 bytes.
    expect(picker).toHaveBeenCalledTimes(1);
    expect(state.writableOpts).toEqual([{ keepExistingData: false }]);
    expect(writes[0].position).toBe(0);
    expect(writes.map((w) => new TextDecoder().decode(w.data)).join('')).toBe('0123456789');
  });

  it('should_keep_state_for_resume_after_a_network_failure', async () => {
    const { state } = installPicker();
    const fetchMock = vi.fn(async (_input: RequestInfo | URL, _init?: RequestInit) => {
      // One chunk, then the connection dies mid-stream.
      let sent = false;
      return new Response(
        new ReadableStream({
          pull(controller) {
            if (!sent) {
              sent = true;
              controller.enqueue(new TextEncoder().encode('01234'));
            } else {
              controller.error(new Error('connection reset'));
            }
          },
        }),
        { headers: { etag: '"e1"', 'content-length': '10' } },
      );
    });
    vi.stubGlobal('fetch', fetchMock);

    const handle = downloadModelPackage('prod', 'm', '1');
    await expect(handle.promise).rejects.toThrow();

    const stored = JSON.parse(localStorage.getItem(__test__.storageKey('prod', 'm', '1'))!);
    expect(stored.offset).toBe(5);
    expect(stored.etag).toBe('"e1"');
    // The partial stream stays resumable and the writable is released, not
    // left holding a file lock.
    expect(state.aborted).toBe(true);
    expect(state.closed).toBe(false);
  });

  it('should_surface_and_release_a_write_failure_instead_of_calling_it_cancelled', async () => {
    const { state } = installPicker({ writeError: new Error('no space left') });
    const cancelSpy = vi.fn();
    const fetchMock = vi.fn(async (_input: RequestInfo | URL, _init?: RequestInit) =>
      new Response(
        new ReadableStream({
          start(controller) {
            controller.enqueue(new TextEncoder().encode('01234'));
          },
          cancel: cancelSpy,
        }),
        { headers: { etag: '"e1"', 'content-length': '10' } },
      ),
    );
    vi.stubGlobal('fetch', fetchMock);

    const handle = downloadModelPackage('prod', 'm', '1');
    await expect(handle.promise).rejects.toThrow('no space left');

    // A real disk/stream failure must not be reported as a user cancel, and
    // both the writer and the response body must be released.
    expect(state.aborted).toBe(true);
    expect(cancelSpy).toHaveBeenCalled();
  });

  it('should_not_fetch_when_the_picker_is_cancelled', async () => {
    // The picker runs before the request on the fresh path, so cancelling it
    // must abandon the download rather than start a pack nobody will save.
    (window as unknown as { showSaveFilePicker: unknown }).showSaveFilePicker = vi.fn(
      async () => {
        throw new DOMException('The user aborted a request', 'AbortError');
      },
    );
    const fetchMock = vi.fn();
    vi.stubGlobal('fetch', fetchMock);

    const handle = downloadModelPackage('prod', 'm', '1');
    await expect(handle.promise).rejects.toBeInstanceOf(ApiError);
    await expect(handle.promise).rejects.toThrow('download cancelled');
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it('should_rethrow_and_release_the_stream_when_createWritable_fails', async () => {
    (window as unknown as { showSaveFilePicker: unknown }).showSaveFilePicker = vi.fn(
      async () => ({
        createWritable: async () => {
          throw new Error('disk full');
        },
      }),
    );
    const cancelSpy = vi.fn();
    const fetchMock = vi.fn(async (_input: RequestInfo | URL, _init?: RequestInit) =>
      new Response(
        new ReadableStream({
          start(controller) {
            controller.enqueue(new TextEncoder().encode('01234'));
          },
          cancel: cancelSpy,
        }),
        { headers: { etag: '"e1"', 'content-length': '10' } },
      ),
    );
    vi.stubGlobal('fetch', fetchMock);

    const handle = downloadModelPackage('prod', 'm', '1');
    await expect(handle.promise).rejects.toThrow('disk full');
    expect(cancelSpy).toHaveBeenCalled();
  });

  it('should_fall_back_to_anchor_navigation_without_fs_access_api', async () => {
    // No showSaveFilePicker installed; the URL is preflighted first.
    const fetchMock = vi.fn(async (_input: RequestInfo | URL, _init?: RequestInit) =>
      new Response(null, { status: 200 }),
    );
    vi.stubGlobal('fetch', fetchMock);
    const click = vi
      .spyOn(HTMLAnchorElement.prototype, 'click')
      .mockImplementation(() => {});
    const handle = downloadModelPackage('prod', 'm', '1');
    await handle.promise;
    expect(click).toHaveBeenCalledTimes(1);
    expect((fetchMock.mock.calls[0][1] as RequestInit).method).toBe('HEAD');
    // A plain anchor cannot be cancelled; do not advertise one.
    expect(handle.cancellable).toBe(false);
    click.mockRestore();
  });

  it('should_fail_the_fallback_without_navigating_when_the_preflight_rejects', async () => {
    const fetchMock = vi.fn(async () =>
      new Response(JSON.stringify({ error: 'not found' }), {
        status: 404,
        headers: { 'content-type': 'application/json' },
      }),
    );
    vi.stubGlobal('fetch', fetchMock);
    const click = vi
      .spyOn(HTMLAnchorElement.prototype, 'click')
      .mockImplementation(() => {});
    const handle = downloadModelPackage('prod', 'm', '1');
    await expect(handle.promise).rejects.toThrow('HTTP 404');
    expect(click).not.toHaveBeenCalled();
    click.mockRestore();
  });

  it('should_preflight_with_a_ranged_get_when_head_is_unsupported', async () => {
    const fetchMock = vi.fn(async (_input: RequestInfo | URL, init?: RequestInit) => {
      if (init?.method === 'HEAD') return new Response(null, { status: 405 });
      return new Response(new Uint8Array([0]), { status: 206 });
    });
    vi.stubGlobal('fetch', fetchMock);
    const click = vi
      .spyOn(HTMLAnchorElement.prototype, 'click')
      .mockImplementation(() => {});
    const handle = downloadModelPackage('prod', 'm', '1');
    await handle.promise;
    expect(fetchMock).toHaveBeenCalledTimes(2);
    const ranged = (fetchMock.mock.calls[1][1] as RequestInit).headers as Record<string, string>;
    expect(ranged.range).toBe('bytes=0-0');
    expect(click).toHaveBeenCalledTimes(1);
    click.mockRestore();
  });
});

describe('authenticated anchor fallback', () => {
  function stubObjectUrls() {
    const createObjectURL = vi.fn(() => 'blob:mock-package');
    const revokeObjectURL = vi.fn();
    vi.stubGlobal('URL', { createObjectURL, revokeObjectURL });
    return { createObjectURL, revokeObjectURL };
  }

  it('should_fetch_with_the_browser_admin_key_instead_of_an_anonymous_anchor', async () => {
    // No File System Access API: the fallback would normally be an anchor,
    // which cannot attach headers. The BFF has no server-side key here, so an
    // anchor navigation would 401 while the preflight (with the header) passed.
    setAdminKey('prod', 'browser-key');
    const payload = new Blob(['package-bytes']);
    const fetchMock = vi.fn(async (_input: RequestInfo | URL, _init?: RequestInit) =>
      new Response(payload, {
        status: 200,
        headers: { etag: '"e1"', 'content-length': String(payload.size) },
      }),
    );
    vi.stubGlobal('fetch', fetchMock);
    const { createObjectURL } = stubObjectUrls();
    const click = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => {});

    const handle = downloadModelPackage('prod', 'm', '1');
    const result = await handle.promise;

    expect(result.fileName).toBe('m_v1.lma');
    // One authenticated request carrying the header, not a header-less HEAD.
    expect(fetchMock).toHaveBeenCalledTimes(1);
    const [url, init] = fetchMock.mock.calls[0];
    expect(String(url)).toContain('/versions/1/download');
    expect((init?.method ?? 'GET')).toBe('GET');
    expect((init?.headers as Record<string, string>)['x-admin-key']).toBe('browser-key');
    expect(createObjectURL).toHaveBeenCalledTimes(1);
    expect(click).toHaveBeenCalledTimes(1);
    expect(handle.cancellable).toBe(false);
    click.mockRestore();
  });

  it('should_reject_an_authenticated_fallback_above_the_size_cap', async () => {
    setAdminKey('prod', 'browser-key');
    const fetchMock = vi.fn(async () =>
      new Response('x', {
        status: 200,
        headers: {
          'content-length': String(__test__.AUTHENTICATED_FALLBACK_LIMIT_BYTES + 1),
        },
      }),
    );
    vi.stubGlobal('fetch', fetchMock);
    const { createObjectURL } = stubObjectUrls();
    const click = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => {});

    const handle = downloadModelPackage('prod', 'm', '1');
    await expect(handle.promise).rejects.toThrow(/too large/i);
    await expect(handle.promise).rejects.toBeInstanceOf(ApiError);
    // Never materialize an over-cap package as an in-memory Blob.
    expect(createObjectURL).not.toHaveBeenCalled();
    expect(click).not.toHaveBeenCalled();
    click.mockRestore();
  });

  it('should_keep_the_anonymous_anchor_when_no_browser_admin_key_is_stored', async () => {
    const fetchMock = vi.fn(
      async (_input: RequestInfo | URL, _init?: RequestInit) => new Response(null, { status: 200 }),
    );
    vi.stubGlobal('fetch', fetchMock);
    const { createObjectURL } = stubObjectUrls();
    const click = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => {});

    const handle = downloadModelPackage('prod', 'm', '1');
    await handle.promise;

    expect((fetchMock.mock.calls[0][1] as RequestInit).method).toBe('HEAD');
    expect(createObjectURL).not.toHaveBeenCalled();
    expect(click).toHaveBeenCalledTimes(1);
    click.mockRestore();
  });
});

describe('download admin key prompt', () => {
  it('should_prompt_for_the_key_and_send_it_before_the_first_request', async () => {
    const prompt = vi.fn(async () => 'typed-key');
    setKeyRequester(prompt);
    installPicker();
    const fetchMock = vi.fn(async (_input: RequestInfo | URL, _init?: RequestInit) =>
      okResponse(['0123456789'], { headers: { etag: '"e1"', 'content-length': '10' } }),
    );
    vi.stubGlobal('fetch', fetchMock);

    await downloadModelPackage('prod', 'm', '1').promise;

    expect(prompt).toHaveBeenCalledWith('prod');
    const headers = (fetchMock.mock.calls[0][1] as RequestInit).headers as Record<string, string>;
    expect(headers['x-admin-key']).toBe('typed-key');
  });

  it('should_abort_without_a_request_when_the_key_prompt_is_cancelled', async () => {
    setKeyRequester(async () => null);
    const { picker } = installPicker();
    const fetchMock = vi.fn();
    vi.stubGlobal('fetch', fetchMock);

    const handle = downloadModelPackage('prod', 'm', '1');

    await expect(handle.promise).rejects.toThrow('download cancelled');
    expect(fetchMock).not.toHaveBeenCalled();
    expect(picker).not.toHaveBeenCalled();
  });

  it('should_prompt_for_a_key_in_the_anchor_fallback_when_none_is_stored', async () => {
    setKeyRequester(async () => 'typed-key');
    const payload = new Blob(['package-bytes']);
    const fetchMock = vi.fn(
      async (_input: RequestInfo | URL, _init?: RequestInit) =>
        new Response(payload, {
          status: 200,
          headers: { etag: '"e1"', 'content-length': String(payload.size) },
        }),
    );
    vi.stubGlobal('fetch', fetchMock);
    vi.stubGlobal('URL', { createObjectURL: vi.fn(() => 'blob:mock'), revokeObjectURL: vi.fn() });
    const click = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => {});

    await downloadModelPackage('prod', 'm', '1').promise;

    // The prompted key turns the header-less anchor navigation into an
    // authenticated fetch, exactly as a stored key already does.
    expect(fetchMock).toHaveBeenCalledTimes(1);
    const headers = (fetchMock.mock.calls[0][1] as RequestInit).headers as Record<string, string>;
    expect(headers['x-admin-key']).toBe('typed-key');
    click.mockRestore();
  });
});

describe('download resume fingerprint', () => {
  // SHA-256("01234")
  const HASH_01234 = 'c565fe03ca9b6242e01dfddefe9bba3d98b270e19cd02fd85ceaf75e2b25bf12';

  it('should_restart_when_a_same_size_file_has_a_different_prefix', async () => {
    // The stored resume state expects the partial file to start with
    // "01234"; the user picked a different 5-byte file ("xxxxx"). Size alone
    // would accept it and splice two artifacts together.
    const { writes, state, order } = installPicker({ fileContent: 'xxxxx' });
    localStorage.setItem(
      __test__.storageKey('prod', 'm', '1'),
      JSON.stringify({ etag: '"e1"', offset: 5, fileName: 'm_v1.lma', prefixHash: HASH_01234 }),
    );
    const fetchMock = vi.fn(async (_input: RequestInfo | URL, _init?: RequestInit) => {
      order.push('fetch');
      return okResponse(['0123456789'], { headers: { etag: '"e1"', 'content-length': '10' } });
    });
    vi.stubGlobal('fetch', fetchMock);

    const handle = downloadModelPackage('prod', 'm', '1');
    await handle.promise;

    expect(order).toEqual(['pick', 'getFile', 'fetch']);
    const reqHeaders = (fetchMock.mock.calls[0][1] as RequestInit).headers as Record<string, string>;
    expect('range' in reqHeaders).toBe(false);
    expect(state.writableOpts).toEqual([{ keepExistingData: false }]);
    expect(writes.map((w) => w.position)).toEqual([0]);
    expect(localStorage.getItem(__test__.storageKey('prod', 'm', '1'))).toBeNull();
  });

  it('should_resume_when_the_existing_prefix_matches_the_fingerprint', async () => {
    const { writes, state, order } = installPicker({ fileContent: '01234' });
    localStorage.setItem(
      __test__.storageKey('prod', 'm', '1'),
      JSON.stringify({ etag: '"e1"', offset: 5, fileName: 'm_v1.lma', prefixHash: HASH_01234 }),
    );
    const fetchMock = vi.fn(async (_input: RequestInfo | URL, _init?: RequestInit) => {
      order.push('fetch');
      return okResponse(['56789'], {
        status: 206,
        headers: { etag: '"e1"', 'content-range': 'bytes 5-9/10', 'content-length': '5' },
      });
    });
    vi.stubGlobal('fetch', fetchMock);

    const handle = downloadModelPackage('prod', 'm', '1');
    await handle.promise;

    const reqHeaders = (fetchMock.mock.calls[0][1] as RequestInit).headers as Record<string, string>;
    expect(reqHeaders['range']).toBe('bytes=5-');
    expect(state.writableOpts).toEqual([{ keepExistingData: true }]);
    expect(writes.map((w) => w.position)).toEqual([5]);
  });

  it('should_persist_the_prefix_fingerprint_when_a_download_pauses', async () => {
    installPicker();
    const fetchMock = vi.fn(async (_input: RequestInfo | URL, _init?: RequestInit) => {
      let sent = false;
      return new Response(
        new ReadableStream({
          pull(controller) {
            if (!sent) {
              sent = true;
              controller.enqueue(new TextEncoder().encode('01234'));
            } else {
              controller.error(new Error('connection reset'));
            }
          },
        }),
        { headers: { etag: '"e1"', 'content-length': '10' } },
      );
    });
    vi.stubGlobal('fetch', fetchMock);

    await expect(downloadModelPackage('prod', 'm', '1').promise).rejects.toThrow();

    const stored = JSON.parse(localStorage.getItem(__test__.storageKey('prod', 'm', '1'))!);
    expect(stored.offset).toBe(5);
    expect(stored.prefixHash).toBe(HASH_01234);
  });
});
