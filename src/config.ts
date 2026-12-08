const num = (name: string, fallback: number) => {
  const v = process.env[name];
  return v === undefined || v === '' ? fallback : Number(v);
};

export const config = {
  port: num('PORT', 3000),
  redisUrl: process.env.REDIS_URL || undefined,
  mongoUrl: process.env.MONGO_URL || undefined,
  idempotencyTtlMs: num('IDEMPOTENCY_TTL_MS', 24 * 3600_000),
  queue: {
    attempts: num('QUEUE_ATTEMPTS', 5),
    concurrency: num('QUEUE_CONCURRENCY', 16),
    backoffBaseMs: num('BACKOFF_BASE_MS', 200),
    backoffMaxMs: num('BACKOFF_MAX_MS', 10_000),
  },
  relayIntervalMs: num('RELAY_INTERVAL_MS', 10),
  crash: {
    severityThresholdG: num('CRASH_THRESHOLD_G', 8),
    mergeWindowMs: num('CRASH_MERGE_WINDOW_MS', 60_000),
    ackSlaMs: num('CRASH_ACK_SLA_MS', 30_000),
    lateAfterMs: num('CRASH_LATE_AFTER_MS', 5 * 60_000),
  },
  faultInjection: process.env.FAULT_INJECTION !== 'off' && process.env.NODE_ENV !== 'production',
};
