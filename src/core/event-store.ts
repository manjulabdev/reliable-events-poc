import type { StoredEvent } from './types';

/**
 * Durable record of accepted events. Each row is also its own outbox entry
 * (`published: false` until the relay has handed it to the queue), so accepting an
 * event and scheduling its processing is one single-document write: no distributed
 * transaction, and nothing accepted can be lost between the database and the queue.
 *
 * The primary key is the deduplication key, so the store is the final word on
 * duplicates even after the fast Redis check has expired.
 */
export interface EventStore {
  insert(event: StoredEvent): Promise<'inserted' | 'duplicate'>;
  pending(limit: number): Promise<StoredEvent[]>;
  markPublished(keys: string[]): Promise<void>;
  counts(): Promise<{ total: number; pending: number }>;
  close?(): Promise<void>;
}

export class MemoryEventStore implements EventStore {
  private readonly events = new Map<string, StoredEvent>();
  private readonly unpublished = new Set<string>();
  /** Fault injection: the next n inserts throw, as if the database were down. */
  failNextInserts = 0;

  async insert(event: StoredEvent): Promise<'inserted' | 'duplicate'> {
    if (this.failNextInserts > 0) {
      this.failNextInserts--;
      throw new Error('event store unavailable');
    }
    if (this.events.has(event.key)) return 'duplicate';
    this.events.set(event.key, { ...event });
    if (!event.published) this.unpublished.add(event.key);
    return 'inserted';
  }

  async pending(limit: number): Promise<StoredEvent[]> {
    const out: StoredEvent[] = [];
    for (const key of this.unpublished) {
      out.push({ ...this.events.get(key)! });
      if (out.length >= limit) break;
    }
    return out;
  }

  async markPublished(keys: string[]): Promise<void> {
    for (const key of keys) {
      this.unpublished.delete(key);
      const e = this.events.get(key);
      if (e) e.published = true;
    }
  }

  async counts(): Promise<{ total: number; pending: number }> {
    return { total: this.events.size, pending: this.unpublished.size };
  }
}

export async function createMongoEventStore(url: string): Promise<EventStore> {
  const { MongoClient } = await import('mongodb');
  const client = await new MongoClient(url).connect();
  type Doc = Omit<StoredEvent, 'key'> & { _id: string };
  const col = client.db().collection<Doc>('events');
  await col.createIndex({ published: 1, receivedAt: 1 });
  const toEvent = ({ _id, ...rest }: Doc): StoredEvent => ({ ...rest, key: _id });
  return {
    async insert(event) {
      const { key, ...rest } = event;
      try {
        await col.insertOne({ _id: key, ...rest });
        return 'inserted';
      } catch (err) {
        if ((err as { code?: number }).code === 11000) return 'duplicate';
        throw err;
      }
    },
    async pending(limit) {
      const docs = await col.find({ published: false }).sort({ receivedAt: 1 }).limit(limit).toArray();
      return docs.map((d) => toEvent(d as Doc));
    },
    async markPublished(keys) {
      await col.updateMany({ _id: { $in: keys } }, { $set: { published: true } });
    },
    async counts() {
      const [total, pending] = await Promise.all([col.countDocuments(), col.countDocuments({ published: false })]);
      return { total, pending };
    },
    async close() {
      await client.close();
    },
  };
}
