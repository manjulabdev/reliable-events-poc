import type { Metrics } from '../core/metrics';
import type { KeyedMutex } from '../core/mutex';
import type { EventHandler } from '../core/pipeline';
import type { JobQueue, QueueJob } from '../core/queue';
import type { Clock, StoredEvent } from '../core/types';
import type { ErpUpdate, MockErp } from '../providers/mocks';
import { compare, isVersionVector, merge, type VersionVector } from './version-vector';

export type FieldValue = string | number | boolean | null;

interface UpdatePayload {
  workOrderId: string;
  clientId: string;
  /** The client's version vector after this edit. */
  vv: VersionVector;
  changes: Record<string, FieldValue>;
  editedAt: string;
}

interface FieldState {
  value: FieldValue;
  vv: VersionVector;
  editedAt: number;
  by: string;
}

export interface Conflict {
  field: string;
  winner: { value: FieldValue; by: string; editedAt: string };
  loser: { value: FieldValue; by: string; editedAt: string };
  eventId: string;
}

interface WorkOrder {
  tenantId: string;
  id: string;
  vv: VersionVector;
  fields: Record<string, FieldState>;
  conflicts: Conflict[];
  /** eventId -> changes it applied; lets a retried event re-send its ERP push. */
  processed: Map<string, Record<string, FieldValue>>;
}

export interface WorkOrderView {
  id: string;
  vv: VersionVector;
  values: Record<string, FieldValue>;
  conflicts: Conflict[];
}

export interface WorkOrderDeps {
  erp: MockErp;
  queue: JobQueue;
  metrics: Metrics;
  mutex: KeyedMutex;
  now: Clock;
}

const isScalar = (v: unknown) => v === null || ['string', 'number', 'boolean'].includes(typeof v);

/**
 * Scenario for a connected-worker app: technicians edit work orders offline and sync
 * later, in any order, possibly twice. Merging is per field with version vectors:
 * - the incoming edit has seen the current value: apply it;
 * - the current value has seen the incoming edit: it is stale, ignore it;
 * - neither has seen the other: a real conflict. Keep the later edit (ties: higher
 *   client id) and record both values so a supervisor can review.
 * Edits to different fields never conflict. Applied changes go to the ERP through the
 * queue, so an ERP outage delays them instead of losing them.
 */
export class WorkOrderSync implements EventHandler {
  readonly type = 'workorder.update';
  private readonly orders = new Map<string, WorkOrder>();

  constructor(private readonly d: WorkOrderDeps) {}

  validate(p: Record<string, unknown>): string | undefined {
    if (typeof p.workOrderId !== 'string' || !p.workOrderId) return 'payload.workOrderId must be a non-empty string';
    if (typeof p.clientId !== 'string' || !p.clientId) return 'payload.clientId must be a non-empty string';
    if (!isVersionVector(p.vv)) return 'payload.vv must map client ids to non-negative integers';
    if (typeof p.changes !== 'object' || p.changes === null || Array.isArray(p.changes)) return 'payload.changes must be an object';
    const values = Object.values(p.changes);
    if (!values.length || !values.every(isScalar)) return 'payload.changes must hold at least one string, number, boolean or null';
    if (typeof p.editedAt !== 'string' || Number.isNaN(Date.parse(p.editedAt))) return 'payload.editedAt must be an ISO 8601 timestamp';
    return undefined;
  }

  async handle(e: StoredEvent): Promise<void> {
    const p = e.payload as unknown as UpdatePayload;
    await this.d.mutex.run(`wo:${e.tenantId}:${p.workOrderId}`, async () => {
      const order = this.getOrCreate(e.tenantId, p.workOrderId);
      let applied = order.processed.get(e.eventId);
      if (!applied) {
        applied = this.merge(order, p, e.eventId);
        order.processed.set(e.eventId, applied);
      }
      if (Object.keys(applied).length) {
        const update: ErpUpdate = { reference: `${e.tenantId}:${e.eventId}`, workOrderId: p.workOrderId, changes: applied };
        await this.d.queue.add('erp.push', update, { jobId: `erp:${e.key}` });
      }
    });
  }

  /** Check-before-write: a lost response must not turn a retry into a second update. */
  async pushToErp(job: QueueJob): Promise<void> {
    const update = job.data as ErpUpdate;
    if (await this.d.erp.findByReference(update.reference)) {
      this.d.metrics.inc('erp_already_applied');
      return;
    }
    await this.d.erp.apply(update);
    this.d.metrics.inc('erp_applied');
  }

  view(tenantId: string, id: string): WorkOrderView | undefined {
    const o = this.orders.get(`${tenantId}:${id}`);
    if (!o) return undefined;
    const values = Object.fromEntries(Object.entries(o.fields).map(([k, f]) => [k, f.value]));
    return { id: o.id, vv: { ...o.vv }, values, conflicts: [...o.conflicts] };
  }

  private getOrCreate(tenantId: string, id: string): WorkOrder {
    const key = `${tenantId}:${id}`;
    let o = this.orders.get(key);
    if (!o) {
      o = { tenantId, id, vv: {}, fields: {}, conflicts: [], processed: new Map() };
      this.orders.set(key, o);
    }
    return o;
  }

  private merge(order: WorkOrder, p: UpdatePayload, eventId: string): Record<string, FieldValue> {
    const applied: Record<string, FieldValue> = {};
    const editedAt = Date.parse(p.editedAt);
    for (const [field, value] of Object.entries(p.changes)) {
      const current = order.fields[field];
      const incoming: FieldState = { value, vv: p.vv, editedAt, by: p.clientId };
      if (!current) {
        order.fields[field] = incoming;
        applied[field] = value;
        continue;
      }
      const ordering = compare(p.vv, current.vv);
      if (ordering === 'after') {
        order.fields[field] = { ...incoming, vv: merge(current.vv, p.vv) };
        applied[field] = value;
      } else if (ordering === 'concurrent') {
        const incomingWins = editedAt > current.editedAt || (editedAt === current.editedAt && p.clientId > current.by);
        const [winner, loser] = incomingWins ? [incoming, current] : [current, incoming];
        const show = (f: FieldState) => ({ value: f.value, by: f.by, editedAt: new Date(f.editedAt).toISOString() });
        order.conflicts.push({ field, winner: show(winner), loser: show(loser), eventId });
        order.fields[field] = { ...winner, vv: merge(current.vv, p.vv) };
        if (incomingWins) applied[field] = value;
        this.d.metrics.inc('workorder_conflicts');
      } else {
        this.d.metrics.inc('workorder_stale_fields');
      }
    }
    order.vv = merge(order.vv, p.vv);
    return applied;
  }
}
