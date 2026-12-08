/** What a client sends. `eventId` is the client's idempotency key: a resend must reuse it. */
export interface EventEnvelope {
  tenantId: string;
  eventId: string;
  type: string;
  source: string;
  occurredAt: string;
  payload: Record<string, unknown>;
}

/** An accepted event as stored. The store row doubles as the outbox record (`published`). */
export interface StoredEvent extends EventEnvelope {
  /** `${tenantId}:${eventId}`: the deduplication key. */
  key: string;
  receivedAt: number;
  published: boolean;
}

export type IngestStatus = 'accepted' | 'duplicate' | 'rejected';

export interface IngestResult {
  eventId: string | null;
  status: IngestStatus;
  /** For a duplicate, the layer that caught it; for a rejection, the reason. */
  detail?: string;
}

export type Clock = () => number;
