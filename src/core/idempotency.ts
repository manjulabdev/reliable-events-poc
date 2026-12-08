import type { Clock } from './types';

/**
 * Short-lived keys that say "this already happened" (or "is happening").
 * Redis in production (`SET key NX PX ttl`), a Map in tests and local runs.
 */
export interface IdempotencyStore {
  /** Atomically claims `key` for `ttlMs`. True only for the first caller while the key lives. */
  claim(key: string, ttlMs: number): Promise<boolean>;
  /** Keeps a claimed key for `ttlMs` more (used to turn a short lease into a "done" marker). */
  commit(key: string, ttlMs: number): Promise<void>;
  /** Gives a claim back, so a retry can take it. */
  release(key: string): Promise<void>;
  close?(): Promise<void>;
}

export class MemoryIdempotencyStore implements IdempotencyStore {
  private readonly keys = new Map<string, number>();

  constructor(private readonly now: Clock = Date.now) {}

  async claim(key: string, ttlMs: number): Promise<boolean> {
    const expires = this.keys.get(key);
    if (expires !== undefined && expires > this.now()) return false;
    this.keys.set(key, this.now() + ttlMs);
    return true;
  }

  async commit(key: string, ttlMs: number): Promise<void> {
    this.keys.set(key, this.now() + ttlMs);
  }

  async release(key: string): Promise<void> {
    this.keys.delete(key);
  }
}

export async function createRedisIdempotencyStore(url: string): Promise<IdempotencyStore> {
  const { default: Redis } = await import('ioredis');
  const redis = new Redis(url, { maxRetriesPerRequest: 2 });
  const k = (key: string) => `idem:${key}`;
  return {
    async claim(key, ttlMs) {
      return (await redis.set(k(key), 'claimed', 'PX', ttlMs, 'NX')) === 'OK';
    },
    async commit(key, ttlMs) {
      await redis.set(k(key), 'done', 'PX', ttlMs);
    },
    async release(key) {
      await redis.del(k(key));
    },
    async close() {
      await redis.quit();
    },
  };
}
