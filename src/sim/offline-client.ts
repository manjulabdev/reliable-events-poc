import type { EventEnvelope, IngestResult } from '../core/types';
import type { FieldValue, WorkOrderView } from '../scenarios/work-orders';
import { merge, type VersionVector } from '../scenarios/version-vector';

export interface SyncTransport {
  send(events: EventEnvelope[]): Promise<IngestResult[]>;
  pull(workOrderId: string): Promise<WorkOrderView | undefined>;
}

/**
 * A simulated field-worker app. Edits are applied locally and queued; when online the
 * queue is flushed in order. Event ids are `<clientId>-<counter>`, so resending after a
 * lost acknowledgement reuses the same id and the server drops the copy.
 */
export class OfflineWorkOrderClient {
  online = true;
  /** Simulates a dropped response: the server stores the batch, the client never hears back. */
  loseNextAck = false;
  readonly outbox: EventEnvelope[] = [];
  vv: VersionVector = {};
  values: Record<string, FieldValue> = {};

  constructor(
    private readonly tenantId: string,
    readonly clientId: string,
    private readonly workOrderId: string,
    private readonly transport: SyncTransport,
    private readonly clock: () => number = Date.now,
  ) {}

  async edit(changes: Record<string, FieldValue>): Promise<void> {
    const counter = (this.vv[this.clientId] ?? 0) + 1;
    this.vv = { ...this.vv, [this.clientId]: counter };
    Object.assign(this.values, changes);
    this.outbox.push({
      tenantId: this.tenantId,
      eventId: `${this.clientId}-${counter}`,
      type: 'workorder.update',
      source: `app:${this.clientId}`,
      occurredAt: new Date(this.clock()).toISOString(),
      payload: { workOrderId: this.workOrderId, clientId: this.clientId, vv: { ...this.vv }, changes, editedAt: new Date(this.clock()).toISOString() },
    });
    if (this.online) await this.flush();
  }

  /** Sends queued edits. Accepted and duplicate events leave the outbox; on a network error all stay. */
  async flush(): Promise<void> {
    if (!this.online || !this.outbox.length) return;
    const batch = [...this.outbox];
    const results = await this.transport.send(batch);
    if (this.loseNextAck) {
      this.loseNextAck = false;
      return; // the server has the batch, but the client doesn't know, so it will resend
    }
    const done = new Set(results.filter((r) => r.status !== 'rejected').map((r) => r.eventId));
    const keep = this.outbox.filter((e) => !done.has(e.eventId));
    this.outbox.splice(0, this.outbox.length, ...keep);
  }

  /** Flush, then take the server's merged state as the new local base. */
  async sync(): Promise<void> {
    await this.flush();
    const server = await this.transport.pull(this.workOrderId);
    if (server) {
      this.vv = merge(this.vv, server.vv);
      this.values = { ...server.values };
    }
  }
}
