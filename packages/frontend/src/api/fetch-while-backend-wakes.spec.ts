import { describe, expect, it, vi } from 'vitest';

import { BACKEND_WAKING_HEADER, fetchWhileBackendWakes, isBackendWakingResponse } from './fetch-while-backend-wakes';

const waking = ({ retryAfter = '1' }: { retryAfter?: string } = {}) =>
  new Response(null, { status: 503, headers: { [BACKEND_WAKING_HEADER]: '1', 'Retry-After': retryAfter } });
const ok = () => new Response('{}', { status: 200 });

const noSleep = vi.fn(async () => {});

describe('isBackendWakingResponse', () => {
  it('matches only the proxy-generated waking 503', () => {
    expect(isBackendWakingResponse({ response: waking() })).toBe(true);
    expect(isBackendWakingResponse({ response: new Response(null, { status: 503 }) })).toBe(false);
    expect(isBackendWakingResponse({ response: new Response(null, { status: 502 }) })).toBe(false);
    expect(isBackendWakingResponse({ response: ok() })).toBe(false);
  });
});

describe('fetchWhileBackendWakes', () => {
  it('resends until the backend answers', async () => {
    const fetchImpl = vi
      .fn<typeof fetch>()
      .mockResolvedValueOnce(waking())
      .mockResolvedValueOnce(waking())
      .mockResolvedValue(ok());

    const response = await fetchWhileBackendWakes({ input: '/api/v1/accounts', fetchImpl, sleep: noSleep });

    expect(response.status).toBe(200);
    expect(fetchImpl).toHaveBeenCalledTimes(3);
  });

  it('resends a POST with the same body, since a waking backend never received it', async () => {
    const fetchImpl = vi.fn<typeof fetch>().mockResolvedValueOnce(waking()).mockResolvedValue(ok());
    const init = { method: 'POST', body: '{"a":1}' };

    await fetchWhileBackendWakes({ input: '/api/v1/x', init, fetchImpl, sleep: noSleep });

    expect(fetchImpl).toHaveBeenNthCalledWith(2, '/api/v1/x', init);
  });

  it('returns other errors immediately, including a plain 502 or 503', async () => {
    for (const status of [502, 503, 500]) {
      const fetchImpl = vi.fn<typeof fetch>().mockResolvedValue(new Response(null, { status }));

      const response = await fetchWhileBackendWakes({ input: '/x', fetchImpl, sleep: noSleep });

      expect(response.status).toBe(status);
      expect(fetchImpl).toHaveBeenCalledTimes(1);
    }
  });

  it('waits the Retry-After delay, capped at 5s', async () => {
    const sleep = vi.fn<(args: { ms: number }) => Promise<void>>(async () => {});
    const fetchImpl = vi
      .fn<typeof fetch>()
      .mockResolvedValueOnce(waking({ retryAfter: '2' }))
      .mockResolvedValueOnce(waking({ retryAfter: '60' }))
      .mockResolvedValue(ok());

    await fetchWhileBackendWakes({ input: '/x', fetchImpl, sleep });

    expect(sleep.mock.calls.map(([arg]) => arg.ms)).toEqual([2000, 5000]);
  });

  it('gives up and returns the waking response once the wait budget is spent', async () => {
    let clock = 0;
    const sleep = vi.fn(async ({ ms }: { ms: number }) => {
      clock += ms;
    });
    const fetchImpl = vi.fn<typeof fetch>().mockImplementation(async () => waking());

    const response = await fetchWhileBackendWakes({
      input: '/x',
      fetchImpl,
      sleep,
      maxWaitMs: 3_000,
      now: () => clock,
    });

    expect(isBackendWakingResponse({ response })).toBe(true);
    expect(fetchImpl).toHaveBeenCalledTimes(4);
  });

  it('stops waiting when the request is aborted', async () => {
    const controller = new AbortController();
    const fetchImpl = vi.fn<typeof fetch>().mockResolvedValue(waking());
    const pending = fetchWhileBackendWakes({ input: '/x', init: { signal: controller.signal }, fetchImpl });

    await Promise.resolve();
    controller.abort(new DOMException('Aborted', 'AbortError'));

    await expect(pending).rejects.toThrow('Aborted');
  });
});
