import type { IdempotencyStore } from './idempotency';
import type { Metrics } from './metrics';

/**
 * Runs a side effect (send an SMS, post a payment) at most once per key across retries.
 *
 * The key is first taken as a short lease. On success it becomes a long-lived "done"
 * marker; on failure it is released so the job's retry can run it again. If the process
 * dies mid-effect, the lease expires and a retry runs it again: for alerts we prefer a
 * rare duplicate to a missed alert, so this is at-least-once with a narrow window, not
 * exactly-once. Pass the same key to providers that accept an idempotency key to close it.
 */
export class Effects {
  constructor(
    private readonly store: IdempotencyStore,
    private readonly metrics: Metrics,
    private readonly leaseMs = 30_000,
    private readonly doneTtlMs = 7 * 24 * 3600_000,
  ) {}

  /** Returns true when the effect ran now, false when it had already run. */
  async once(key: string, fn: () => Promise<void>): Promise<boolean> {
    const k = `effect:${key}`;
    if (!(await this.store.claim(k, this.leaseMs))) {
      this.metrics.inc('effects_skipped_already_done');
      return false;
    }
    try {
      await fn();
    } catch (err) {
      await this.store.release(k);
      throw err;
    }
    await this.store.commit(k, this.doneTtlMs);
    this.metrics.inc('effects_run');
    return true;
  }
}
