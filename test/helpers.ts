import { createServices, type ServiceOptions, type Services } from '../src/services';
import type { EventEnvelope } from '../src/core/types';

/** Fast retries and a long SLA unless a test says otherwise. */
export function testServices(o: ServiceOptions = {}): Promise<Services> {
  return createServices({
    relayIntervalMs: 5,
    ...o,
    queueOptions: { attempts: 4, concurrency: 8, backoffBaseMs: 2, backoffMaxMs: 20, ...o.queueOptions },
    crash: { severityThresholdG: 8, mergeWindowMs: 60_000, ackSlaMs: 60_000, lateAfterMs: 5 * 60_000, ...o.crash },
  });
}

export function impact(eventId: string, deviceId: string, peakG: number, occurredAt = new Date().toISOString(), tenantId = 'quin-demo'): EventEnvelope {
  return { tenantId, eventId, type: 'impact', source: `device:${deviceId}`, occurredAt, payload: { deviceId, peakG } };
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
