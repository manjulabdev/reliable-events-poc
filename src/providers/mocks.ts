import type { Clock } from '../core/types';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export type Channel = 'sms' | 'email' | 'emergency';

export interface Notification {
  channel: Channel;
  to: string;
  message: string;
  idempotencyKey: string;
}

export interface Notifier {
  send(n: Notification): Promise<void>;
}

/**
 * Stand-in for SMS / email / dispatch providers, with fault injection. It does NOT
 * deduplicate: it counts every delivery, so tests can prove the pipeline never sends twice.
 */
export class MockNotifier implements Notifier {
  readonly delivered: (Notification & { at: number })[] = [];
  private readonly perKey = new Map<string, number>();
  failRate = 0;
  failNext = 0;
  latencyMs: [number, number] = [0, 0];

  constructor(
    private readonly random: () => number = Math.random,
    private readonly now: Clock = Date.now,
  ) {}

  async send(n: Notification): Promise<void> {
    const [lo, hi] = this.latencyMs;
    if (hi > 0) await sleep(lo + this.random() * (hi - lo));
    if (this.failNext > 0) {
      this.failNext--;
      throw new Error(`${n.channel} provider returned 503`);
    }
    if (this.failRate > 0 && this.random() < this.failRate) throw new Error(`${n.channel} provider returned 503`);
    this.perKey.set(n.idempotencyKey, (this.perKey.get(n.idempotencyKey) ?? 0) + 1);
    this.delivered.push({ ...n, at: this.now() });
  }

  /** Deliveries beyond the first for the same key. Must stay 0. */
  get duplicateDeliveries(): number {
    let extra = 0;
    for (const n of this.perKey.values()) extra += n - 1;
    return extra;
  }
}

export interface ErpUpdate {
  /** Our external reference for this update; the ERP stores it with the change. */
  reference: string;
  workOrderId: string;
  changes: Record<string, unknown>;
}

/**
 * Stand-in for a back-office system of record (an SAP-like ERP). Like many real ones, it
 * does not deduplicate on its own; it only lets us look an update up by our reference.
 * Faults: fully down, random failures, and "committed but the response was lost".
 */
export class MockErp {
  down = false;
  failRate = 0;
  loseNextResponses = 0;
  calls = 0;
  readonly log: ErpUpdate[] = [];
  private readonly applied = new Map<string, number>();

  constructor(private readonly random: () => number = Math.random) {}

  async findByReference(reference: string): Promise<boolean> {
    if (this.down) throw new Error('ERP unavailable (503)');
    return this.applied.has(reference);
  }

  async apply(update: ErpUpdate): Promise<void> {
    this.calls++;
    if (this.down) throw new Error('ERP unavailable (503)');
    if (this.failRate > 0 && this.random() < this.failRate) throw new Error('ERP timeout');
    this.applied.set(update.reference, (this.applied.get(update.reference) ?? 0) + 1);
    this.log.push(update);
    if (this.loseNextResponses > 0) {
      this.loseNextResponses--;
      throw new Error('ERP committed the update but the response was lost');
    }
  }

  get appliedCount(): number {
    return this.applied.size;
  }

  /** Updates applied more than once. Must stay 0. */
  get duplicateApplies(): number {
    let extra = 0;
    for (const n of this.applied.values()) extra += n - 1;
    return extra;
  }
}
