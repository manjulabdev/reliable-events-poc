import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { config } from './config';
import { Effects } from './core/effects';
import { createMongoEventStore, MemoryEventStore, type EventStore } from './core/event-store';
import { createRedisIdempotencyStore, MemoryIdempotencyStore, type IdempotencyStore } from './core/idempotency';
import { Metrics } from './core/metrics';
import { KeyedMutex } from './core/mutex';
import { Pipeline } from './core/pipeline';
import { createBullQueue, InProcessQueue, type JobQueue, type QueueOptions } from './core/queue';
import { OutboxRelay } from './core/relay';
import type { Clock } from './core/types';
import { MockErp, MockNotifier } from './providers/mocks';
import { CrashAlerts, demoContacts, type ContactDirectory, type CrashOptions } from './scenarios/crash-alerts';
import { RemittanceProcessor, type Claim } from './scenarios/remittance';
import { WorkOrderSync } from './scenarios/work-orders';

export interface Services {
  metrics: Metrics;
  idem: IdempotencyStore;
  store: EventStore;
  queue: JobQueue;
  relay: OutboxRelay;
  pipeline: Pipeline;
  crash: CrashAlerts;
  workOrders: WorkOrderSync;
  remittance: RemittanceProcessor;
  notifier: MockNotifier;
  erp: MockErp;
  /** Waits until every stored event has been processed and no job is waiting or retrying. */
  settle(opts?: { includeScheduled?: boolean; timeoutMs?: number }): Promise<void>;
  close(): Promise<void>;
}

export interface ServiceOptions {
  now?: Clock;
  idem?: IdempotencyStore;
  store?: EventStore;
  queue?: JobQueue;
  queueOptions?: Partial<QueueOptions>;
  crash?: Partial<CrashOptions>;
  contacts?: ContactDirectory;
  claims?: Omit<Claim, 'status' | 'paidBy'>[];
  relayIntervalMs?: number;
  random?: () => number;
}

export const SERVICES = Symbol('SERVICES');

export function loadDemoClaims(): Omit<Claim, 'status' | 'paidBy'>[] {
  return JSON.parse(readFileSync(join(__dirname, '..', 'data', 'claims.json'), 'utf8'));
}

/** Wires everything. Redis and MongoDB are used only when their URLs are set (and not overridden). */
export async function createServices(o: ServiceOptions = {}): Promise<Services> {
  const now = o.now ?? Date.now;
  const metrics = new Metrics();
  const queueOptions: QueueOptions = { ...config.queue, ...o.queueOptions };
  const idem: IdempotencyStore = o.idem ?? (config.redisUrl ? await createRedisIdempotencyStore(config.redisUrl) : new MemoryIdempotencyStore(now));
  const store: EventStore = o.store ?? (config.mongoUrl ? await createMongoEventStore(config.mongoUrl) : new MemoryEventStore());
  const queue = o.queue ?? (config.redisUrl ? await createBullQueue('events', config.redisUrl, queueOptions, metrics) : new InProcessQueue(queueOptions, metrics, o.random));

  const mutex = new KeyedMutex();
  const effects = new Effects(idem, metrics);
  const notifier = new MockNotifier(o.random, now);
  const erp = new MockErp(o.random);
  const pipeline = new Pipeline({ idem, store, metrics, now, idempotencyTtlMs: config.idempotencyTtlMs });

  const crash = new CrashAlerts({ effects, notifier, queue, metrics, mutex, now, contacts: o.contacts ?? demoContacts, options: { ...config.crash, ...o.crash } });
  const workOrders = new WorkOrderSync({ erp, queue, metrics, mutex, now });
  const remittance = new RemittanceProcessor({ effects, mutex, metrics, now, claims: o.claims ?? loadDemoClaims() });

  pipeline.register(crash);
  pipeline.register(workOrders);
  pipeline.register(remittance);
  pipeline.onJob('crash.escalate', (job) => crash.escalate(job));
  pipeline.onJob('erp.push', (job) => workOrders.pushToErp(job));

  queue.start((job) => pipeline.dispatch(job));
  const relay = new OutboxRelay(store, queue, metrics, o.relayIntervalMs ?? config.relayIntervalMs);
  relay.start();

  const settle = async ({ includeScheduled = false, timeoutMs = 30_000 } = {}) => {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      await relay.tick();
      await queue.idle({ includeScheduled });
      const [counts, s] = await Promise.all([store.counts(), queue.stats()]);
      const busy = s.waiting + s.active + s.retrying + (includeScheduled ? s.scheduled : 0);
      if (counts.pending === 0 && busy === 0) return;
      await new Promise((r) => setTimeout(r, 2));
    }
    throw new Error('settle timed out');
  };

  const close = async () => {
    relay.stop();
    await queue.close();
    await store.close?.();
    await idem.close?.();
  };

  return { metrics, idem, store, queue, relay, pipeline, crash, workOrders, remittance, notifier, erp, settle, close };
}
