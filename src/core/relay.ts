import type { EventStore } from './event-store';
import type { Metrics } from './metrics';
import type { JobQueue } from './queue';

/**
 * Moves accepted events from the store (the outbox) to the queue.
 * It adds each job before marking the row published, and the job id is the event key,
 * so a crash between the two steps only causes a duplicate add, which the queue ignores.
 */
export class OutboxRelay {
  private timer?: NodeJS.Timeout;
  private running = false;

  constructor(
    private readonly store: EventStore,
    private readonly queue: JobQueue,
    private readonly metrics: Metrics,
    private readonly intervalMs = 10,
    private readonly batchSize = 500,
  ) {}

  start(): void {
    this.timer ??= setInterval(() => void this.tick(), this.intervalMs);
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = undefined;
  }

  /** Publishes one batch. Returns how many events it moved (0 if another tick is running). */
  async tick(): Promise<number> {
    if (this.running) return 0;
    this.running = true;
    try {
      const events = await this.store.pending(this.batchSize);
      for (const e of events) await this.queue.add('event', e, { jobId: `event:${e.key}` });
      if (events.length) await this.store.markPublished(events.map((e) => e.key));
      this.metrics.inc('outbox_published', events.length);
      return events.length;
    } catch {
      // The rows stay unpublished and the next tick tries again.
      this.metrics.inc('outbox_relay_errors');
      return 0;
    } finally {
      this.running = false;
    }
  }
}
