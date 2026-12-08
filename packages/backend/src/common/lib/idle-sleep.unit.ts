import { afterEach, beforeEach, describe, expect, it, jest } from '@jest/globals';
import { EventEmitter } from 'node:events';

import { createIdleSleepController } from './idle-sleep';

const IDLE_AFTER_MS = 60_000;

const createFakeWorker = ({ name = 'test-queue' }: { name?: string } = {}) => ({
  name,
  pause: jest.fn(async () => {}),
  resume: jest.fn(() => {}),
});

// Lets the promise chains behind pause/resume settle under fake timers.
const flushPromises = async () => {
  for (let i = 0; i < 20; i++) await Promise.resolve();
};

/** Mimics the ioredis lifecycle: disconnect() ends it, connect() reconnects and later emits 'ready'. */
const createFakeRedisClient = () => {
  const emitter = new EventEmitter();
  const client = {
    status: 'ready',
    disconnect: jest.fn(() => {
      client.status = 'end';
    }),
    connect: jest.fn(async () => {
      client.status = 'connecting';
    }),
    once: (event: 'ready', listener: () => void) => emitter.once(event, listener),
    removeListener: (event: 'ready', listener: () => void) => emitter.removeListener(event, listener),
    becomeReady: () => {
      client.status = 'ready';
      emitter.emit('ready');
    },
  };
  return client;
};

describe('createIdleSleepController', () => {
  beforeEach(() => {
    jest.useFakeTimers();
  });

  afterEach(() => {
    jest.useRealTimers();
  });

  it('pauses registered workers once the idle window passes without activity', async () => {
    const controller = createIdleSleepController({ enabled: true, idleAfterMs: IDLE_AFTER_MS });
    const worker = createFakeWorker();
    controller.registerWorker({ worker });

    jest.advanceTimersByTime(IDLE_AFTER_MS - 1);
    expect(worker.pause).not.toHaveBeenCalled();

    jest.advanceTimersByTime(1);
    await flushPromises();
    expect(worker.pause).toHaveBeenCalledTimes(1);
    expect(controller.isPaused()).toBe(true);
  });

  it('restarts the idle window on every activity', () => {
    const controller = createIdleSleepController({ enabled: true, idleAfterMs: IDLE_AFTER_MS });
    const worker = createFakeWorker();
    controller.registerWorker({ worker });

    jest.advanceTimersByTime(IDLE_AFTER_MS - 1_000);
    controller.markActivity();
    jest.advanceTimersByTime(IDLE_AFTER_MS - 1_000);

    expect(worker.pause).not.toHaveBeenCalled();
  });

  it('resumes paused workers on the next activity, only after the pause settled', async () => {
    const controller = createIdleSleepController({ enabled: true, idleAfterMs: IDLE_AFTER_MS });
    let finishPause: (() => void) | undefined;
    const worker = createFakeWorker();
    worker.pause.mockImplementation(
      () =>
        new Promise<void>((resolve) => {
          finishPause = resolve;
        }),
    );
    controller.registerWorker({ worker });

    jest.advanceTimersByTime(IDLE_AFTER_MS);
    controller.markActivity();
    await flushPromises();
    // Still waiting for the active jobs the pause is draining.
    expect(worker.resume).not.toHaveBeenCalled();

    finishPause?.();
    await flushPromises();
    expect(worker.resume).toHaveBeenCalledTimes(1);
    expect(controller.isPaused()).toBe(false);
  });

  it('pauses a worker registered while idle straight away', async () => {
    const controller = createIdleSleepController({ enabled: true, idleAfterMs: IDLE_AFTER_MS });
    controller.registerWorker({ worker: createFakeWorker({ name: 'first' }) });
    jest.advanceTimersByTime(IDLE_AFTER_MS);

    const lateWorker = createFakeWorker({ name: 'late' });
    controller.registerWorker({ worker: lateWorker });
    await flushPromises();

    expect(lateWorker.pause).toHaveBeenCalledTimes(1);
  });

  it('never touches workers when disabled', async () => {
    const controller = createIdleSleepController({ enabled: false, idleAfterMs: IDLE_AFTER_MS });
    const worker = createFakeWorker();
    controller.registerWorker({ worker });

    jest.advanceTimersByTime(IDLE_AFTER_MS * 10);
    controller.markActivity();
    await flushPromises();

    expect(worker.pause).not.toHaveBeenCalled();
    expect(worker.resume).not.toHaveBeenCalled();
  });

  describe('Redis connections', () => {
    it('closes registered connections once idle, after the workers paused', async () => {
      const controller = createIdleSleepController({ enabled: true, idleAfterMs: IDLE_AFTER_MS });
      const worker = createFakeWorker();
      const client = createFakeRedisClient();
      controller.registerWorker({ worker });
      controller.registerRedisClient({ getClient: async () => client });

      jest.advanceTimersByTime(IDLE_AFTER_MS);
      await flushPromises();

      expect(worker.pause).toHaveBeenCalledTimes(1);
      expect(client.disconnect).toHaveBeenCalledTimes(1);
      expect(client.status).toBe('end');
    });

    it('reopens connections on wake and holds the caller and the workers until they are ready', async () => {
      const controller = createIdleSleepController({ enabled: true, idleAfterMs: IDLE_AFTER_MS });
      const worker = createFakeWorker();
      const client = createFakeRedisClient();
      controller.registerWorker({ worker });
      controller.registerRedisClient({ getClient: async () => client });
      jest.advanceTimersByTime(IDLE_AFTER_MS);
      await flushPromises();

      let awake = false;
      void controller.ensureAwake().then(() => {
        awake = true;
      });
      await flushPromises();

      expect(client.connect).toHaveBeenCalledTimes(1);
      expect(awake).toBe(false);
      expect(worker.resume).not.toHaveBeenCalled();

      client.becomeReady();
      await flushPromises();

      expect(awake).toBe(true);
      expect(worker.resume).toHaveBeenCalledTimes(1);
      expect(controller.isPaused()).toBe(false);
    });

    it('lets the caller through after the reconnect timeout rather than hanging forever', async () => {
      const controller = createIdleSleepController({ enabled: true, idleAfterMs: IDLE_AFTER_MS });
      const client = createFakeRedisClient();
      controller.registerRedisClient({ getClient: async () => client });
      jest.advanceTimersByTime(IDLE_AFTER_MS);
      await flushPromises();

      let awake = false;
      void controller.ensureAwake().then(() => {
        awake = true;
      });
      await flushPromises();
      jest.advanceTimersByTime(30_000);
      await flushPromises();

      expect(awake).toBe(true);
    });

    it('does not reconnect when the app never went idle', async () => {
      const controller = createIdleSleepController({ enabled: true, idleAfterMs: IDLE_AFTER_MS });
      const client = createFakeRedisClient();
      controller.registerRedisClient({ getClient: async () => client });

      await controller.ensureAwake();

      expect(client.disconnect).not.toHaveBeenCalled();
      expect(client.connect).not.toHaveBeenCalled();
    });

    it('never touches connections when disabled', async () => {
      const controller = createIdleSleepController({ enabled: false, idleAfterMs: IDLE_AFTER_MS });
      const client = createFakeRedisClient();
      controller.registerRedisClient({ getClient: async () => client });

      jest.advanceTimersByTime(IDLE_AFTER_MS * 10);
      await controller.ensureAwake();

      expect(client.disconnect).not.toHaveBeenCalled();
      expect(client.connect).not.toHaveBeenCalled();
    });
  });
});
