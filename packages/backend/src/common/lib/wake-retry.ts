import { IDLE_SLEEP_ENABLED } from '@common/lib/idle-sleep';
import { logger } from '@js/utils/logger';

/**
 * Under idle sleep (see idle-sleep.ts) Postgres and Redis may be asleep when
 * the backend next needs them. A scale-to-zero host wakes a sleeping service on
 * the first connection attempt but refuses that attempt while it boots, so
 * opening a connection is retried for a short window instead of failing the
 * request that happened to arrive first.
 *
 * Only connection-level failures are retried: no statement ran, so a retry
 * cannot repeat a write. Without idle sleep the first failure is returned as is.
 */

const RETRYABLE_CODES = new Set([
  'ECONNREFUSED',
  'ECONNRESET',
  'ETIMEDOUT',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'EAI_AGAIN',
  // A compose service's hostname disappears while its container restarts.
  'ENOTFOUND',
  // Postgres `cannot_connect_now`: "the database system is starting up".
  '57P03',
]);

const DEFAULT_WINDOW_MS = 30_000;
const FIRST_DELAY_MS = 250;
const MAX_DELAY_MS = 2_000;

/**
 * True when `error`, or any error it wraps, is a refused or dropped connection.
 * Node reports a failed connect to a dual-stack host as an AggregateError of
 * per-address errors; Sequelize and pg nest the driver error as
 * `parent`/`original`/`cause`.
 */
export const isWakingConnectionError = (error: unknown, depth = 0): boolean => {
  if (!error || typeof error !== 'object' || depth > 5) return false;
  const candidate = error as {
    code?: unknown;
    parent?: unknown;
    original?: unknown;
    cause?: unknown;
    errors?: unknown;
  };
  if (typeof candidate.code === 'string' && RETRYABLE_CODES.has(candidate.code)) return true;
  const nested = [candidate.parent, candidate.original, candidate.cause];
  if (Array.isArray(candidate.errors)) nested.push(...candidate.errors);
  return nested.some((inner) => isWakingConnectionError(inner, depth + 1));
};

const sleep = ({ ms }: { ms: number }) => new Promise<void>((resolve) => setTimeout(resolve, ms));

export const retryWhileWaking = async <T>({
  fn,
  label,
  enabled = IDLE_SLEEP_ENABLED,
  windowMs = DEFAULT_WINDOW_MS,
}: {
  fn: () => Promise<T>;
  /** Names the dependency in logs, e.g. "postgres". */
  label: string;
  enabled?: boolean;
  windowMs?: number;
}): Promise<T> => {
  if (!enabled) return fn();

  const deadline = Date.now() + windowMs;
  let delay = FIRST_DELAY_MS;
  for (let attempt = 1; ; attempt++) {
    try {
      const result = await fn();
      if (attempt > 1) logger.info(`[Wake retry] ${label} reachable after ${attempt} attempts`);
      return result;
    } catch (error) {
      if (!isWakingConnectionError(error) || Date.now() + delay > deadline) throw error;
      if (attempt === 1) logger.info(`[Wake retry] ${label} not reachable yet (waking?), retrying`);
      await sleep({ ms: delay });
      delay = Math.min(delay * 2, MAX_DELAY_MS);
    }
  }
};
