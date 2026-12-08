import { createHash } from 'node:crypto';
import { backoffDelay } from './backoff';
import type { Metrics } from './metrics';

export interface QueueJob {
  /** Caller-chosen id; adding the same id twice is a no-op. */
  id: string;
  name: string;
  data: unknown;
  /** 1 on the first try. */
  attempt: number;
}

export type JobHandler = (job: QueueJob) => Promise<void>;

export interface DeadLetter {
  id: string;
  name: string;
  data: unknown;
  attempts: number;
  error: string;
  failedAt: number;
}

export interface QueueStats {
  waiting: number;
  active: number;
  /** Failed jobs waiting out their backoff. */
  retrying: number;
  /** Jobs added with a delay (for example SLA timers). */
  scheduled: number;
  completed: number;
  failedAttempts: number;
  deadLettered: number;
}

export interface QueueOptions {
  attempts: number;
  concurrency: number;
  backoffBaseMs: number;
  backoffMaxMs: number;
}

export interface JobQueue {
  add(name: string, data: unknown, opts: { jobId: string; delayMs?: number }): Promise<'added' | 'duplicate'>;
  start(handler: JobHandler): void;
  deadLetters(): Promise<DeadLetter[]>;
  /** Moves a dead-lettered job back to the queue with a fresh set of attempts. */
  replay(id: string): Promise<boolean>;
  stats(): Promise<QueueStats>;
  /** Resolves once nothing is waiting, running or retrying (and, if asked, nothing scheduled). */
  idle(opts?: { includeScheduled?: boolean }): Promise<void>;
  close(): Promise<void>;
}

/**
 * The same contract as the BullMQ adapter below, in memory: retries with exponential
 * backoff and jitter, a dead-letter queue, replay, delayed jobs and dedup by job id.
 */
export class InProcessQueue implements JobQueue {
  private handler?: JobHandler;
  private readonly waiting: QueueJob[] = [];
  private readonly seen = new Set<string>();
  private readonly dead = new Map<string, DeadLetter>();
  private readonly timers = new Set<NodeJS.Timeout>();
  private waiters: { includeScheduled: boolean; resolve: () => void }[] = [];
  private active = 0;
  private retrying = 0;
  private scheduled = 0;
  private completed = 0;
  private failedAttempts = 0;
  private closed = false;

  constructor(
    private readonly opts: QueueOptions,
    private readonly metrics?: Metrics,
    private readonly random: () => number = Math.random,
  ) {}

  async add(name: string, data: unknown, { jobId, delayMs = 0 }: { jobId: string; delayMs?: number }): Promise<'added' | 'duplicate'> {
    if (this.seen.has(jobId)) {
      this.metrics?.inc('queue_duplicate_adds');
      return 'duplicate';
    }
    this.seen.add(jobId);
    this.enqueue({ id: jobId, name, data, attempt: 1 }, delayMs, 'scheduled');
    return 'added';
  }

  start(handler: JobHandler): void {
    this.handler = handler;
    this.pump();
  }

  async deadLetters(): Promise<DeadLetter[]> {
    return [...this.dead.values()];
  }

  async replay(id: string): Promise<boolean> {
    const d = this.dead.get(id);
    if (!d) return false;
    this.dead.delete(id);
    this.metrics?.inc('jobs_replayed');
    this.enqueue({ id, name: d.name, data: d.data, attempt: 1 }, 0, 'scheduled');
    return true;
  }

  async stats(): Promise<QueueStats> {
    return {
      waiting: this.waiting.length,
      active: this.active,
      retrying: this.retrying,
      scheduled: this.scheduled,
      completed: this.completed,
      failedAttempts: this.failedAttempts,
      deadLettered: this.dead.size,
    };
  }

  idle({ includeScheduled = false }: { includeScheduled?: boolean } = {}): Promise<void> {
    return new Promise((resolve) => {
      this.waiters.push({ includeScheduled, resolve });
      this.checkIdle();
    });
  }

  async close(): Promise<void> {
    this.closed = true;
    for (const t of this.timers) clearTimeout(t);
    this.timers.clear();
  }

  private enqueue(job: QueueJob, delayMs: number, kind: 'scheduled' | 'retry'): void {
    if (delayMs <= 0) {
      this.waiting.push(job);
      this.pump();
      return;
    }
    if (kind === 'retry') this.retrying++;
    else this.scheduled++;
    const timer = setTimeout(() => {
      this.timers.delete(timer);
      if (kind === 'retry') this.retrying--;
      else this.scheduled--;
      this.waiting.push(job);
      this.pump();
    }, delayMs);
    this.timers.add(timer);
  }

  private pump(): void {
    while (this.handler && !this.closed && this.active < this.opts.concurrency && this.waiting.length) {
      const job = this.waiting.shift()!;
      this.active++;
      void this.run(job);
    }
    this.checkIdle();
  }

  private async run(job: QueueJob): Promise<void> {
    try {
      await this.handler!(job);
      this.completed++;
    } catch (err) {
      this.failedAttempts++;
      this.metrics?.inc('job_attempt_failures');
      if (job.attempt < this.opts.attempts) {
        this.metrics?.inc('job_retries');
        const delay = backoffDelay(job.attempt, this.opts.backoffBaseMs, this.opts.backoffMaxMs, this.random);
        this.enqueue({ ...job, attempt: job.attempt + 1 }, delay, 'retry');
      } else {
        const error = err instanceof Error ? err.message : String(err);
        this.dead.set(job.id, { id: job.id, name: job.name, data: job.data, attempts: job.attempt, error, failedAt: Date.now() });
        this.metrics?.inc('jobs_dead_lettered');
      }
    } finally {
      this.active--;
      this.pump();
    }
  }

  private checkIdle(): void {
    const busy = this.waiting.length > 0 || this.active > 0 || this.retrying > 0;
    if (busy) return;
    this.waiters = this.waiters.filter((w) => {
      if (w.includeScheduled && this.scheduled > 0) return true;
      w.resolve();
      return false;
    });
  }
}

/**
 * BullMQ on Redis. BullMQ has no built-in dead-letter queue, so a job that has used all
 * its attempts is copied to a second queue (`<name>-dead`) that no worker consumes.
 * BullMQ job ids may not contain ':', so our ids are hashed and the original kept in the data.
 */
export async function createBullQueue(name: string, redisUrl: string, opts: QueueOptions, metrics?: Metrics): Promise<JobQueue> {
  const { Queue, Worker } = await import('bullmq');
  const { default: Redis } = await import('ioredis');
  const connection = new Redis(redisUrl, { maxRetriesPerRequest: null });
  const queue = new Queue(name, { connection });
  const dlq = new Queue(`${name}-dead`, { connection });
  const bullId = (id: string) => createHash('sha256').update(id).digest('hex').slice(0, 40);
  const jobOpts = {
    attempts: opts.attempts,
    backoff: { type: 'custom' },
    removeOnComplete: { age: 24 * 3600 },
    removeOnFail: { age: 7 * 24 * 3600 },
  };
  let worker: InstanceType<typeof Worker> | undefined;

  const stats = async (): Promise<QueueStats> => {
    const c = await queue.getJobCounts('waiting', 'active', 'delayed', 'completed', 'failed');
    const d = await dlq.getJobCounts('waiting');
    // BullMQ reports retries and delayed jobs together as "delayed".
    return {
      waiting: c.waiting ?? 0,
      active: c.active ?? 0,
      retrying: c.delayed ?? 0,
      scheduled: 0,
      completed: c.completed ?? 0,
      failedAttempts: c.failed ?? 0,
      deadLettered: d.waiting ?? 0,
    };
  };

  return {
    async add(jobName, data, { jobId, delayMs = 0 }) {
      const id = bullId(jobId);
      if (await queue.getJob(id)) return 'duplicate';
      await queue.add(jobName, { jobId, data }, { ...jobOpts, jobId: id, delay: delayMs });
      return 'added';
    },
    start(handler) {
      worker = new Worker(
        name,
        async (job) => {
          const { jobId, data } = job.data as { jobId: string; data: unknown };
          await handler({ id: jobId, name: job.name, data, attempt: job.attemptsMade + 1 });
        },
        {
          connection: new Redis(redisUrl, { maxRetriesPerRequest: null }),
          concurrency: opts.concurrency,
          settings: { backoffStrategy: (attemptsMade: number) => backoffDelay(attemptsMade, opts.backoffBaseMs, opts.backoffMaxMs) },
        },
      );
      worker.on('failed', (job, err) => {
        if (!job || job.attemptsMade < opts.attempts) return;
        metrics?.inc('jobs_dead_lettered');
        void dlq.add(job.name, { ...(job.data as Record<string, unknown>), error: err.message }, { jobId: job.id });
      });
    },
    async deadLetters() {
      const jobs = await dlq.getJobs(['waiting']);
      return jobs.map((j) => ({ id: j.data.jobId, name: j.name, data: j.data.data, attempts: opts.attempts, error: j.data.error, failedAt: j.timestamp }));
    },
    async replay(id) {
      const bid = bullId(id);
      const dead = await dlq.getJob(bid);
      if (!dead) return false;
      await (await queue.getJob(bid))?.remove();
      await queue.add(dead.name, { jobId: dead.data.jobId, data: dead.data.data }, { ...jobOpts, jobId: bid });
      await dead.remove();
      metrics?.inc('jobs_replayed');
      return true;
    },
    stats,
    async idle() {
      for (;;) {
        const s = await stats();
        if (s.waiting + s.active + s.retrying === 0) return;
        await new Promise((r) => setTimeout(r, 50));
      }
    },
    async close() {
      await worker?.close();
      await queue.close();
      await dlq.close();
      connection.disconnect();
    },
  };
}
