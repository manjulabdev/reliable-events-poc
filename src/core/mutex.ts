/**
 * Runs work for the same key one at a time, in arrival order; different keys run in parallel.
 * Used so two events for the same device, work order or claim never interleave.
 * This is per process: with several worker processes you partition the queue by key
 * (or take a Redis lock) instead. The architecture doc covers this.
 */
export class KeyedMutex {
  private readonly tails = new Map<string, Promise<void>>();

  async run<T>(key: string, fn: () => Promise<T>): Promise<T> {
    const previous = this.tails.get(key) ?? Promise.resolve();
    let release!: () => void;
    const mine = new Promise<void>((resolve) => (release = resolve));
    const tail = previous.then(() => mine);
    this.tails.set(key, tail);
    await previous;
    try {
      return await fn();
    } finally {
      release();
      if (this.tails.get(key) === tail) this.tails.delete(key);
    }
  }
}
