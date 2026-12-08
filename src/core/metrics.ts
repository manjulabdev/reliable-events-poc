export interface LatencySummary {
  count: number;
  p50: number;
  p95: number;
  p99: number;
  max: number;
}

/** Counters and latency samples, exposed at GET /metrics. Samples are kept in memory (fine for a PoC). */
export class Metrics {
  private readonly counters = new Map<string, number>();
  private readonly samples = new Map<string, number[]>();

  inc(name: string, by = 1): void {
    this.counters.set(name, (this.counters.get(name) ?? 0) + by);
  }

  get(name: string): number {
    return this.counters.get(name) ?? 0;
  }

  observe(name: string, value: number): void {
    let s = this.samples.get(name);
    if (!s) this.samples.set(name, (s = []));
    s.push(value);
  }

  summary(name: string): LatencySummary | undefined {
    const s = this.samples.get(name);
    if (!s?.length) return undefined;
    const sorted = [...s].sort((a, b) => a - b);
    const pct = (p: number) => sorted[Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1))];
    return { count: sorted.length, p50: pct(50), p95: pct(95), p99: pct(99), max: sorted[sorted.length - 1] };
  }

  snapshot(): { counters: Record<string, number>; latencies: Record<string, LatencySummary | undefined> } {
    const counters = Object.fromEntries([...this.counters].sort(([a], [b]) => a.localeCompare(b)));
    const latencies = Object.fromEntries([...this.samples.keys()].sort().map((k) => [k, this.summary(k)]));
    return { counters, latencies };
  }
}
