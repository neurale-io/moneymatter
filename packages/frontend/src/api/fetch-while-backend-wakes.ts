/**
 * On a scale-to-zero host the backend sleeps when unused, and the first
 * requests after a visit reach it while it is still waking. The frontend's
 * nginx answers those with `503` + `X-Backend-Waking: 1`, but only when it
 * never connected to the backend, so the request cannot have run and resending
 * it is safe for any method. This waits and resends instead of surfacing an
 * error; every other response is returned untouched.
 */

export const BACKEND_WAKING_HEADER = 'X-Backend-Waking';

/** Long enough for the backend, and Postgres/Redis behind it, to finish waking. */
const MAX_WAIT_MS = 60_000;
const DEFAULT_RETRY_DELAY_MS = 1_000;
const MAX_RETRY_DELAY_MS = 5_000;

export const isBackendWakingResponse = ({ response }: { response: Response }): boolean =>
  response.status === 503 && response.headers.get(BACKEND_WAKING_HEADER) === '1';

const retryDelayMs = ({ response }: { response: Response }): number => {
  const seconds = Number(response.headers.get('Retry-After'));
  if (!Number.isFinite(seconds) || seconds <= 0) return DEFAULT_RETRY_DELAY_MS;
  return Math.min(seconds * 1000, MAX_RETRY_DELAY_MS);
};

const abortableSleep = ({ ms, signal }: { ms: number; signal?: AbortSignal | null }) =>
  new Promise<void>((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason);
      return;
    }
    const timer = setTimeout(resolve, ms);
    signal?.addEventListener(
      'abort',
      () => {
        clearTimeout(timer);
        reject(signal.reason);
      },
      { once: true },
    );
  });

export const fetchWhileBackendWakes = async ({
  input,
  init,
  fetchImpl = fetch,
  sleep = abortableSleep,
  maxWaitMs = MAX_WAIT_MS,
  now = Date.now,
}: {
  input: RequestInfo | URL;
  init?: RequestInit;
  fetchImpl?: typeof fetch;
  sleep?: typeof abortableSleep;
  maxWaitMs?: number;
  now?: () => number;
}): Promise<Response> => {
  const deadline = now() + maxWaitMs;
  for (;;) {
    const response = await fetchImpl(input, init);
    if (!isBackendWakingResponse({ response })) return response;

    const delay = retryDelayMs({ response });
    if (now() + delay > deadline) return response;
    await sleep({ ms: delay, signal: init?.signal });
  }
};
