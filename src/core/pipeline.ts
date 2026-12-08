import type { EventStore } from './event-store';
import type { IdempotencyStore } from './idempotency';
import type { Metrics } from './metrics';
import type { QueueJob } from './queue';
import type { Clock, EventEnvelope, IngestResult, StoredEvent } from './types';

export interface EventHandler {
  readonly type: string;
  /** Returns an error message for a bad payload. */
  validate(payload: Record<string, unknown>): string | undefined;
  handle(event: StoredEvent): Promise<void>;
}

export interface PipelineDeps {
  idem: IdempotencyStore;
  store: EventStore;
  metrics: Metrics;
  now: Clock;
  idempotencyTtlMs: number;
}

const TENANT = /^[a-z0-9][a-z0-9-]{0,63}$/i;
const isObject = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v);

/**
 * Ingest: validate, deduplicate in two layers (Redis first, then the event store's
 * primary key), store. Processing: the relay hands stored events to the queue, and
 * `dispatch` routes each job to its handler.
 */
export class Pipeline {
  private readonly handlers = new Map<string, EventHandler>();
  private readonly jobHandlers = new Map<string, (job: QueueJob) => Promise<void>>();

  constructor(private readonly d: PipelineDeps) {}

  register(handler: EventHandler): void {
    this.handlers.set(handler.type, handler);
  }

  onJob(name: string, fn: (job: QueueJob) => Promise<void>): void {
    this.jobHandlers.set(name, fn);
  }

  async ingest(raw: unknown): Promise<IngestResult> {
    const event = this.validate(raw);
    if (typeof event === 'string') {
      this.d.metrics.inc('events_rejected');
      const eventId = isObject(raw) && typeof raw.eventId === 'string' ? raw.eventId : null;
      return { eventId, status: 'rejected', detail: event };
    }
    const key = `${event.tenantId}:${event.eventId}`;
    const idemKey = `event:${key}`;

    // Layer 1: fast check in Redis. Catches resends while the key lives (24 h by default).
    if (!(await this.d.idem.claim(idemKey, this.d.idempotencyTtlMs))) {
      this.d.metrics.inc('events_duplicate_cache');
      return { eventId: event.eventId, status: 'duplicate', detail: 'idempotency-cache' };
    }

    let outcome: 'inserted' | 'duplicate';
    try {
      outcome = await this.d.store.insert({ ...event, key, receivedAt: this.d.now(), published: false });
    } catch (err) {
      // Nothing was stored: give the key back so the client's retry is accepted.
      await this.d.idem.release(idemKey);
      this.d.metrics.inc('events_store_errors');
      throw err;
    }

    // Layer 2: the store's primary key. Catches replays that arrive after the cache key expired.
    if (outcome === 'duplicate') {
      this.d.metrics.inc('events_duplicate_store');
      return { eventId: event.eventId, status: 'duplicate', detail: 'event-store' };
    }
    this.d.metrics.inc('events_accepted');
    return { eventId: event.eventId, status: 'accepted' };
  }

  /** In order, so a client's batch is stored in the order it was sent. */
  async ingestMany(raws: unknown[]): Promise<IngestResult[]> {
    const results: IngestResult[] = [];
    for (const raw of raws) results.push(await this.ingest(raw));
    return results;
  }

  async dispatch(job: QueueJob): Promise<void> {
    if (job.name === 'event') {
      const event = job.data as StoredEvent;
      const handler = this.handlers.get(event.type);
      if (!handler) throw new Error(`no handler for event type ${event.type}`);
      await handler.handle(event);
      this.d.metrics.inc(`processed:${event.type}`);
      this.d.metrics.observe('event_end_to_end_ms', this.d.now() - event.receivedAt);
      return;
    }
    const fn = this.jobHandlers.get(job.name);
    if (!fn) throw new Error(`no handler for job ${job.name}`);
    await fn(job);
  }

  types(): string[] {
    return [...this.handlers.keys()];
  }

  private validate(raw: unknown): EventEnvelope | string {
    if (!isObject(raw)) return 'event must be a JSON object';
    const { tenantId, eventId, type, source, occurredAt, payload } = raw;
    if (typeof tenantId !== 'string' || !TENANT.test(tenantId)) return 'tenantId must be 1-64 letters, digits or dashes';
    if (typeof eventId !== 'string' || eventId.length < 1 || eventId.length > 200) return 'eventId must be a string of 1-200 characters';
    if (typeof type !== 'string' || !this.handlers.has(type)) return `type must be one of: ${this.types().join(', ')}`;
    if (typeof source !== 'string' || source.length < 1 || source.length > 200) return 'source must be a string of 1-200 characters';
    if (typeof occurredAt !== 'string' || Number.isNaN(Date.parse(occurredAt))) return 'occurredAt must be an ISO 8601 timestamp';
    if (!isObject(payload)) return 'payload must be an object';
    const problem = this.handlers.get(type)!.validate(payload);
    if (problem) return problem;
    return { tenantId, eventId, type, source, occurredAt, payload };
  }
}
