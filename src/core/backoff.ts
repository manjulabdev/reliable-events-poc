/**
 * Exponential backoff with "equal jitter": the delay for attempt n is drawn from
 * [cap/2, cap], where cap = min(max, base * 2^(n-1)). Half is guaranteed, so a retry
 * never fires immediately; the random half spreads out retries that failed together
 * (for example, every job that hit the same outage).
 */
export function backoffDelay(attempt: number, baseMs: number, maxMs: number, random: () => number = Math.random): number {
  const cap = Math.min(maxMs, baseMs * 2 ** Math.max(0, attempt - 1));
  return Math.round(cap / 2 + random() * (cap / 2));
}
