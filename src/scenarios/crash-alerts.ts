import { createHash } from 'node:crypto';
import type { Effects } from '../core/effects';
import type { Metrics } from '../core/metrics';
import type { KeyedMutex } from '../core/mutex';
import type { EventHandler } from '../core/pipeline';
import type { JobQueue, QueueJob } from '../core/queue';
import type { Clock, StoredEvent } from '../core/types';
import type { Notifier } from '../providers/mocks';

export interface CrashOptions {
  /** Impacts below this peak acceleration are bumps, not crashes. */
  severityThresholdG: number;
  /** Impacts from one device this close together are one crash. */
  mergeWindowMs: number;
  /** If no contact acknowledges within this time, escalate. */
  ackSlaMs: number;
  /** A first delivery this long after the impact is flagged as late (the phone was offline). */
  lateAfterMs: number;
}

export interface Contact {
  id: string;
  phone: string;
  email: string;
}

export type ContactDirectory = (tenantId: string, deviceId: string) => Contact[];

/** Synthetic contacts: two per device, on reserved test addresses. */
export const demoContacts: ContactDirectory = (_tenantId, deviceId) => [
  { id: `${deviceId}-c1`, phone: '+00 0000 000001', email: `c1.${deviceId}@example.invalid` },
  { id: `${deviceId}-c2`, phone: '+00 0000 000002', email: `c2.${deviceId}@example.invalid` },
];

export interface Incident {
  id: string;
  tenantId: string;
  deviceId: string;
  occurredAt: number;
  firstReceivedAt: number;
  peakG: number;
  eventIds: string[];
  status: 'open' | 'acknowledged' | 'escalated';
  late: boolean;
  alertedAt?: number;
  ackedAt?: number;
  escalatedAt?: number;
}

interface ImpactPayload {
  deviceId: string;
  peakG: number;
}

export interface CrashDeps {
  effects: Effects;
  notifier: Notifier;
  queue: JobQueue;
  metrics: Metrics;
  mutex: KeyedMutex;
  now: Clock;
  contacts: ContactDirectory;
  options: CrashOptions;
}

/**
 * Scenario for a crash-detection product: helmets/phones send impact events, sometimes
 * several per crash and often replayed when the phone reconnects. Each crash must alert
 * every contact exactly once, quickly, and escalate if nobody acknowledges in time.
 */
export class CrashAlerts implements EventHandler {
  readonly type = 'impact';
  private readonly incidents = new Map<string, Incident>();
  private readonly byDevice = new Map<string, Incident[]>();

  constructor(private readonly d: CrashDeps) {}

  validate(p: Record<string, unknown>): string | undefined {
    if (typeof p.deviceId !== 'string' || !p.deviceId) return 'payload.deviceId must be a non-empty string';
    if (typeof p.peakG !== 'number' || !Number.isFinite(p.peakG) || p.peakG < 0) return 'payload.peakG must be a non-negative number';
    return undefined;
  }

  async handle(e: StoredEvent): Promise<void> {
    const p = e.payload as unknown as ImpactPayload;
    if (p.peakG < this.d.options.severityThresholdG) {
      this.d.metrics.inc('impacts_below_threshold');
      return;
    }
    // One device at a time, so two samples of one crash can't open two incidents.
    await this.d.mutex.run(`device:${e.tenantId}:${p.deviceId}`, async () => {
      const incident = this.findOrCreate(e, p);
      await this.alert(incident);
    });
  }

  async escalate(job: QueueJob): Promise<void> {
    const { incidentId } = job.data as { incidentId: string };
    const i = this.incidents.get(incidentId);
    if (!i) return;
    await this.d.mutex.run(`device:${i.tenantId}:${i.deviceId}`, async () => {
      if (i.status === 'acknowledged') {
        this.d.metrics.inc('escalations_not_needed');
        return;
      }
      await this.d.effects.once(`escalate:${i.id}`, () =>
        this.d.notifier.send({
          channel: 'emergency',
          to: 'dispatch-desk',
          message: `No acknowledgement for crash ${i.id} on device ${i.deviceId} within ${this.d.options.ackSlaMs} ms`,
          idempotencyKey: `escalate:${i.id}`,
        }),
      );
      if (i.status === 'open') {
        i.status = 'escalated';
        i.escalatedAt = this.d.now();
        this.d.metrics.inc('incidents_escalated');
      }
    });
  }

  acknowledge(id: string): Incident | undefined {
    const i = this.incidents.get(id);
    if (!i) return undefined;
    if (i.ackedAt === undefined) {
      i.ackedAt = this.d.now();
      if (i.status === 'open') i.status = 'acknowledged';
    }
    return i;
  }

  get slaMs(): number {
    return this.d.options.ackSlaMs;
  }

  get(id: string): Incident | undefined {
    return this.incidents.get(id);
  }

  list(): Incident[] {
    return [...this.incidents.values()];
  }

  private findOrCreate(e: StoredEvent, p: ImpactPayload): Incident {
    const at = Date.parse(e.occurredAt);
    const deviceKey = `${e.tenantId}:${p.deviceId}`;
    const existing = this.byDevice.get(deviceKey) ?? [];
    for (const i of existing) {
      if (Math.abs(i.occurredAt - at) <= this.d.options.mergeWindowMs) {
        if (!i.eventIds.includes(e.eventId)) {
          i.eventIds.push(e.eventId);
          this.d.metrics.inc('impacts_merged_into_incident');
        }
        i.peakG = Math.max(i.peakG, p.peakG);
        return i;
      }
    }
    const late = e.receivedAt - at > this.d.options.lateAfterMs;
    const incident: Incident = {
      id: `inc_${createHash('sha256').update(e.key).digest('hex').slice(0, 16)}`,
      tenantId: e.tenantId,
      deviceId: p.deviceId,
      occurredAt: at,
      firstReceivedAt: e.receivedAt,
      peakG: p.peakG,
      eventIds: [e.eventId],
      status: 'open',
      late,
    };
    this.incidents.set(incident.id, incident);
    this.byDevice.set(deviceKey, [...existing, incident]);
    this.d.metrics.inc('incidents_created');
    if (late) this.d.metrics.inc('incidents_late');
    return incident;
  }

  private async alert(i: Incident): Promise<void> {
    const message = `Possible crash detected for device ${i.deviceId} (peak ${i.peakG} g). Reply to acknowledge.`;
    const sends: Promise<boolean>[] = [];
    for (const c of this.d.contacts(i.tenantId, i.deviceId)) {
      for (const channel of ['sms', 'email'] as const) {
        const key = `alert:${i.id}:${channel}:${c.id}`;
        const to = channel === 'sms' ? c.phone : c.email;
        sends.push(this.d.effects.once(key, () => this.d.notifier.send({ channel, to, message, idempotencyKey: key })));
      }
    }
    // Every send is attempted; the ones that succeeded are not repeated on retry.
    const failed = (await Promise.allSettled(sends)).find((r): r is PromiseRejectedResult => r.status === 'rejected');
    if (failed) throw failed.reason;

    if (i.alertedAt === undefined) {
      i.alertedAt = this.d.now();
      this.d.metrics.observe('alert_latency_ms', i.alertedAt - i.firstReceivedAt);
    }
    await this.d.queue.add('crash.escalate', { incidentId: i.id }, { jobId: `escalate:${i.id}`, delayMs: this.d.options.ackSlaMs });
  }
}
