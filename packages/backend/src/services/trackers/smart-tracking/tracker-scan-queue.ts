import {
  type RecordId,
  SSE_EVENT_TYPES,
  type TrackerScanStatus,
  type TrackerScanStatusPayload,
} from '@bt/shared/types';
import { REDIS_KEEP_ALIVE_MS, registerIdleSleepWorker } from '@common/lib/idle-sleep';
import { logger } from '@js/utils/logger';
import { SentryTraceData, withQueueProcessSpan, withQueuePublishSpan } from '@js/utils/sentry';
import Trackers from '@models/trackers.model';
import { sseManager } from '@services/common/sse';
import { Job, Queue, Worker } from 'bullmq';

import { runTrackerScan } from './run-tracker-scan';

interface TrackerScanJobData extends SentryTraceData {
  trackerId: string;
}

const connection = {
  host: process.env.APPLICATION_REDIS_HOST,
  maxRetriesPerRequest: null,
  connectTimeout: 20000,
  keepAlive: REDIS_KEEP_ALIVE_MS,
  retryStrategy: (times: number) => Math.min(times * 100, 3000),
};

const queueName =
  process.env.NODE_ENV === 'test' && process.env.JEST_WORKER_ID
    ? `tracker-smart-scan-worker-${process.env.JEST_WORKER_ID}`
    : 'tracker-smart-scan';

const buildJobId = ({ trackerId }: { trackerId: string }) => `tracker-scan-${trackerId}`;

export const trackerScanQueue = new Queue<TrackerScanJobData>(queueName, {
  connection,
  defaultJobOptions: {
    attempts: 2,
    backoff: { type: 'exponential', delay: 60000 },
    removeOnComplete: true,
    removeOnFail: { age: 3600 },
  },
});

trackerScanQueue.on('error', (err) => {
  if (!err.message.includes('Connection is closed')) {
    logger.error({ message: '[Tracker Scan Queue] Queue error', error: err });
  }
});

const notifyOwner = async ({
  payload,
}: {
  payload: Omit<TrackerScanStatusPayload, 'trackerId'> & { trackerId: string };
}) => {
  const tracker = await Trackers.findByPk(payload.trackerId, { attributes: ['userId'] });
  if (!tracker) return;
  sseManager.sendToUser({
    userId: tracker.userId,
    event: SSE_EVENT_TYPES.TRACKER_SCAN_STATUS,
    data: { ...payload, trackerId: payload.trackerId as RecordId },
  });
};

export const trackerScanWorker = new Worker<TrackerScanJobData>(
  queueName,
  async (job: Job<TrackerScanJobData>) =>
    withQueueProcessSpan({
      queueName,
      job,
      fn: async () => {
        const { trackerId } = job.data;
        await notifyOwner({ payload: { trackerId, status: 'running' } });
        return (await runTrackerScan({ trackerId })) ?? { linkedCount: 0, suggestedCount: 0 };
      },
    }),
  { connection, concurrency: 3 },
);
registerIdleSleepWorker({ worker: trackerScanWorker });

trackerScanWorker.on('completed', async (job, result) => {
  await notifyOwner({ payload: { trackerId: job.data.trackerId, status: 'done', ...result } });
});

trackerScanWorker.on('failed', async (job, err) => {
  if (!job) {
    logger.error({ message: '[Tracker Scan Worker] Job failed', error: err });
    return;
  }
  // BullMQ fires `failed` per attempt; only the last one ends the run.
  if (job.attemptsMade < (job.opts.attempts ?? 1)) {
    logger.info(`[Tracker Scan Worker] Job ${job.id} attempt ${job.attemptsMade} failed: ${err.message}`);
    return;
  }

  logger.error({ message: `[Tracker Scan Worker] Job ${job.id} failed`, error: err });
  await notifyOwner({ payload: { trackerId: job.data.trackerId, status: 'failed' } });
});

trackerScanWorker.on('error', (err) => {
  if (!err.message.includes('Connection is closed')) {
    logger.error({ message: '[Tracker Scan Worker] Worker error', error: err });
  }
});

/** One job per tracker: enqueueing while one is waiting or running is a no-op. Best-effort, never throws. */
export const enqueueTrackerScan = async ({ trackerId }: { trackerId: string }): Promise<void> => {
  try {
    const jobId = buildJobId({ trackerId });

    // A failed job is kept for an hour and would swallow every enqueue under its id until then.
    const existing = await trackerScanQueue.getJob(jobId);
    if (existing && (await existing.isFailed())) await existing.remove();

    await withQueuePublishSpan({
      queueName,
      messageId: jobId,
      payloadSize: trackerId.length,
      fn: async (traceData) => {
        await trackerScanQueue.add(jobId, { trackerId, ...traceData }, { jobId });
      },
    });

    await notifyOwner({ payload: { trackerId, status: 'queued' } });
  } catch (error) {
    logger.warn(`[Tracker Scan Queue] Failed to enqueue scan for ${trackerId}: ${String(error)}`);
  }
};

export const getTrackerScanState = async ({
  trackerId,
}: {
  trackerId: string;
}): Promise<{ status: TrackerScanStatus; startedAt: Date | null }> => {
  const job = await trackerScanQueue.getJob(buildJobId({ trackerId }));
  if (!job) return { status: 'idle', startedAt: null };

  const state = await job.getState();
  if (state === 'active') return { status: 'running', startedAt: job.processedOn ? new Date(job.processedOn) : null };
  if (state === 'completed' || state === 'failed' || state === 'unknown') return { status: 'idle', startedAt: null };
  return { status: 'queued', startedAt: null };
};
