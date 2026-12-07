import { logger } from '@js/utils/logger';

/**
 * Idle sleep lets a low-traffic deployment on a scale-to-zero host (e.g.
 * Railway serverless, which sleeps a service after ~10 minutes without
 * outbound traffic) go network-silent when nobody is using it, so the backend,
 * Postgres and Redis can all sleep and wake on the next request.
 *
 * Opt-in via IDLE_SLEEP_ENABLED=true. When on:
 * - BullMQ workers pause after IDLE_SLEEP_AFTER_MS without activity (their
 *   job-polling loop and stalled-job checker otherwise hit Redis every few
 *   seconds forever) and resume on the next request. Jobs enqueued meanwhile
 *   wait in Redis until then.
 * - Redis and Postgres connections send no TCP keepalive probes, and the
 *   Postgres pool keeps no idle connections.
 * - The Redis server must not probe either: run it with `--tcp-keepalive 0`
 *   (its default sends a probe per client connection every 300s, and each
 *   probe makes the backend answer).
 *
 * Trade-off: cron-driven work and queued jobs only run while the app is awake.
 */
export const IDLE_SLEEP_ENABLED = process.env.IDLE_SLEEP_ENABLED === 'true';

const DEFAULT_IDLE_AFTER_MS = 5 * 60_000;

/**
 * TCP keepalive initial delay for ioredis connections. ioredis enables keepalive
 * for any number, 0 included (0 means the OS default delay), and offers no way to
 * turn it off. Under idle sleep it is therefore the largest idle time Linux
 * accepts (TCP_KEEPIDLE caps at 32767s, ~9h), far past a host's sleep window.
 */
export const REDIS_KEEP_ALIVE_MS = IDLE_SLEEP_ENABLED ? 32_767_000 : 10_000;

/** The slice of a BullMQ Worker that idle sleep drives. */
interface PausableWorker {
  name: string;
  pause: () => Promise<void>;
  resume: () => void;
}

export const createIdleSleepController = ({ enabled, idleAfterMs }: { enabled: boolean; idleAfterMs: number }) => {
  const workers = new Set<PausableWorker>();
  let idleTimer: ReturnType<typeof setTimeout> | undefined;
  let paused = false;
  // Resuming while a pause is still waiting for active jobs would let the
  // pause's tail stop the stalled-job checker of a running worker, so a resume
  // always waits for the pending pause first.
  let pausing: Promise<void> = Promise.resolve();

  const pauseAll = () => {
    paused = true;
    logger.info(`[Idle sleep] No activity for ${Math.round(idleAfterMs / 1000)}s, pausing ${workers.size} workers`);
    pausing = Promise.all(
      [...workers].map((worker) =>
        worker.pause().catch((error) => {
          logger.error({ message: `[Idle sleep] Failed to pause worker ${worker.name}`, error });
        }),
      ),
    ).then(() => undefined);
  };

  const armIdleTimer = () => {
    if (idleTimer) clearTimeout(idleTimer);
    idleTimer = setTimeout(pauseAll, idleAfterMs);
    // The timer must never keep the process alive on its own (tests, shutdown).
    idleTimer.unref?.();
  };

  const registerWorker = ({ worker }: { worker: PausableWorker }) => {
    if (!enabled) return;
    workers.add(worker);
    if (paused) {
      // Created on demand while idle (e.g. a per-connection sync worker): match the others.
      pausing = Promise.all([pausing, worker.pause()]).then(() => undefined);
      return;
    }
    armIdleTimer();
  };

  const markActivity = () => {
    if (!enabled) return;
    armIdleTimer();
    if (!paused) return;
    paused = false;
    logger.info(`[Idle sleep] Activity detected, resuming ${workers.size} workers`);
    void pausing.then(() => {
      // Activity may have flipped back to idle while the pause was settling.
      if (paused) return;
      for (const worker of workers) worker.resume();
    });
  };

  return { registerWorker, markActivity, isPaused: () => paused };
};

const parsedIdleAfterMs = Number(process.env.IDLE_SLEEP_AFTER_MS);

const idleSleep = createIdleSleepController({
  enabled: IDLE_SLEEP_ENABLED,
  idleAfterMs: Number.isFinite(parsedIdleAfterMs) && parsedIdleAfterMs > 0 ? parsedIdleAfterMs : DEFAULT_IDLE_AFTER_MS,
});

export const registerIdleSleepWorker = idleSleep.registerWorker;
export const markIdleSleepActivity = idleSleep.markActivity;
