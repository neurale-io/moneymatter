import { logger } from '@js/utils/logger';
import { RedisConnection } from 'bullmq';

/**
 * Idle sleep lets a low-traffic deployment on a scale-to-zero host (e.g.
 * Railway serverless, which sleeps a service after ~10 minutes without
 * outbound traffic) go network-silent when nobody is using it, so the backend,
 * Postgres and Redis can all sleep and wake on the next request.
 *
 * Opt-in via IDLE_SLEEP_ENABLED=true. When on:
 * - After IDLE_SLEEP_AFTER_MS without activity, BullMQ workers pause (their
 *   job-polling loop and stalled-job checker otherwise hit Redis every few
 *   seconds forever) and every Redis connection closes. The next request or
 *   scheduled job reopens them (`ensureIdleSleepAwake`) before it touches
 *   Redis, then resumes the workers. Jobs enqueued meanwhile wait in Redis.
 * - Connections are closed, not just left idle, because a sleeping host drops
 *   them and an open client's automatic reconnect wakes Redis straight back up.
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

/** The slice of an ioredis client that idle sleep drives. */
interface ClosableRedisClient {
  status: string;
  disconnect: () => void;
  connect: () => Promise<unknown>;
  once: (event: 'ready', listener: () => void) => unknown;
  removeListener: (event: 'ready', listener: () => void) => unknown;
}

/** How long a wake waits for the Redis connections before letting work through anyway. */
const RECONNECT_TIMEOUT_MS = 30_000;

/**
 * A disconnected ioredis client does not reconnect by itself (unlike a dropped
 * one), so the wake reopens it and waits until it is ready.
 */
const reopenClient = async ({ client }: { client: ClosableRedisClient }) => {
  if (client.status === 'ready') return;
  if (client.status === 'end' || client.status === 'wait') {
    // A refused first attempt leaves ioredis retrying in the background, so
    // the outcome is the 'ready' event below, not this promise.
    client.connect().catch(() => undefined);
  }
  await new Promise<void>((resolve) => {
    const onReady = () => {
      clearTimeout(timer);
      resolve();
    };
    const timer = setTimeout(() => {
      client.removeListener('ready', onReady);
      resolve();
    }, RECONNECT_TIMEOUT_MS);
    timer.unref?.();
    client.once('ready', onReady);
  });
};

export const createIdleSleepController = ({ enabled, idleAfterMs }: { enabled: boolean; idleAfterMs: number }) => {
  const workers = new Set<PausableWorker>();
  // Getters, because BullMQ hands out its client only once the connection initialises.
  const redisClients = new Set<() => Promise<ClosableRedisClient>>();
  let idleTimer: ReturnType<typeof setTimeout> | undefined;
  let paused = false;
  // Pause and wake each run to completion before the other starts: resuming
  // while a pause still waits for active jobs would let the pause's tail stop
  // the stalled-job checker of a running worker, or close a connection the
  // wake just reopened.
  let transition: Promise<void> = Promise.resolve();

  // One connection that failed to initialise must not stop the others.
  const forEachClient = (fn: (client: ClosableRedisClient) => void | Promise<void>) =>
    Promise.all(
      [...redisClients].map(async (getClient) => {
        try {
          await fn(await getClient());
        } catch (error) {
          logger.error({ message: '[Idle sleep] Redis connection not available', error: error as Error });
        }
      }),
    );

  const closeConnections = () =>
    forEachClient((client) => {
      if (client.status !== 'end') client.disconnect();
    });

  const pauseAll = () => {
    paused = true;
    logger.info(
      `[Idle sleep] No activity for ${Math.round(idleAfterMs / 1000)}s: pausing ${workers.size} workers, closing ${redisClients.size} Redis connections`,
    );
    // Workers registered after this point are paused by registerWorker itself.
    const workersToPause = [...workers];
    transition = transition
      .then(async () => {
        await Promise.all(
          workersToPause.map((worker) =>
            worker.pause().catch((error) => {
              logger.error({ message: `[Idle sleep] Failed to pause worker ${worker.name}`, error });
            }),
          ),
        );
        // Open but idle connections are what keep Redis awake: when it sleeps it
        // drops them, and their automatic reconnect wakes it straight back up.
        await closeConnections();
      })
      .catch((error) => logger.error({ message: '[Idle sleep] Failed to go idle', error }));
  };

  const armIdleTimer = () => {
    if (idleTimer) clearTimeout(idleTimer);
    idleTimer = setTimeout(pauseAll, idleAfterMs);
    // The timer must never keep the process alive on its own (tests, shutdown).
    idleTimer.unref?.();
  };

  const wake = () => {
    paused = false;
    logger.info(
      `[Idle sleep] Activity: reopening ${redisClients.size} Redis connections, resuming ${workers.size} workers`,
    );
    transition = transition
      .then(async () => {
        await forEachClient((client) => reopenClient({ client }));
        // Activity may have flipped back to idle while reconnecting.
        if (paused) return;
        for (const worker of workers) worker.resume();
      })
      .catch((error) => logger.error({ message: '[Idle sleep] Failed to wake', error }));
    return transition;
  };

  /**
   * Marks activity and, when idle, waits until Redis connections are back.
   * Requests and scheduled jobs call this before touching Redis or queues.
   */
  const ensureAwake = async () => {
    if (!enabled) return;
    armIdleTimer();
    if (paused) await wake();
    else await transition;
  };

  /** Fire-and-forget form for callers that cannot wait (e.g. stream keepalives). */
  const markActivity = () => {
    void ensureAwake();
  };

  const registerWorker = ({ worker }: { worker: PausableWorker }) => {
    if (!enabled) return;
    workers.add(worker);
    if (paused) {
      // Created on demand while idle (e.g. a per-connection sync worker): match the others.
      transition = transition.then(() => worker.pause()).catch(() => undefined);
      return;
    }
    armIdleTimer();
  };

  const registerRedisClient = ({ getClient }: { getClient: () => Promise<ClosableRedisClient> }) => {
    if (!enabled) return;
    redisClients.add(getClient);
  };

  return { registerWorker, registerRedisClient, ensureAwake, markActivity, isPaused: () => paused };
};

const parsedIdleAfterMs = Number(process.env.IDLE_SLEEP_AFTER_MS);

const idleSleep = createIdleSleepController({
  enabled: IDLE_SLEEP_ENABLED,
  idleAfterMs: Number.isFinite(parsedIdleAfterMs) && parsedIdleAfterMs > 0 ? parsedIdleAfterMs : DEFAULT_IDLE_AFTER_MS,
});

export const registerIdleSleepWorker = idleSleep.registerWorker;
export const registerIdleSleepRedisClient = idleSleep.registerRedisClient;
export const ensureIdleSleepAwake = idleSleep.ensureAwake;
export const markIdleSleepActivity = idleSleep.markActivity;

/**
 * Every BullMQ queue and worker opens its Redis connections through
 * RedisConnection, including ones created at runtime (per-connection sync
 * workers, import queues), so registering them here covers all of them
 * without each queue module knowing about idle sleep.
 */
if (IDLE_SLEEP_ENABLED) {
  const prototype = RedisConnection.prototype as unknown as {
    init: (this: { client: Promise<ClosableRedisClient> }) => Promise<void>;
  };
  const init = prototype.init;
  prototype.init = function initWithIdleSleep(this: { client: Promise<ClosableRedisClient> }) {
    registerIdleSleepRedisClient({ getClient: () => this.client });
    return init.call(this);
  };
}
