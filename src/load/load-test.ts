import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { cpus } from 'node:os';
import type { AddressInfo } from 'node:net';
import { createAppModule } from '../app.module';
import type { EventEnvelope } from '../core/types';
import { Metrics } from '../core/metrics';
import { SERVICES, type Services } from '../services';

/**
 * Simulated helmets send impact events over HTTP to a real instance of the API
 * (in-memory backends, same process). Most impacts are bumps; some devices crash once,
 * sending 1-3 samples. The network resends 5% of requests, and 30% of crash samples
 * are replayed later, as a phone does when it reconnects. The notification provider
 * is slow (5-25 ms) and fails 2% of calls.
 *
 * Checks: one incident per crash, every contact alerted exactly once, nothing dead-lettered.
 * Usage: npm run load -- --devices 300 --events-per-device 60 --concurrency 64 [--check]
 */

const args = process.argv.slice(2);
const arg = (name: string, fallback: number) => {
  const i = args.indexOf(`--${name}`);
  return i >= 0 ? Number(args[i + 1]) : fallback;
};
const DEVICES = arg('devices', 300);
const EVENTS_PER_DEVICE = arg('events-per-device', 60);
const CONCURRENCY = arg('concurrency', 64);
const CRASH_RATE = arg('crash-rate', 0.3);
const RESEND_RATE = arg('resend-rate', 0.05);
const REPLAY_RATE = arg('replay-rate', 0.3);
const NOTIFIER_FAIL_RATE = arg('notifier-fail-rate', 0.02);
const CHECK = args.includes('--check');
/** Call the pipeline in-process instead of over HTTP, to measure the pipeline without the HTTP stack. */
const DIRECT = args.includes('--direct');

// Seeded PRNG so runs are comparable.
let seed = 42;
const rand = () => ((seed = (seed * 1664525 + 1013904223) >>> 0) / 2 ** 32);

function buildTraffic() {
  const now = Date.now();
  const streams: EventEnvelope[][] = [];
  const replays: EventEnvelope[] = [];
  let crashes = 0;
  for (let d = 0; d < DEVICES; d++) {
    const deviceId = `helmet-${String(d).padStart(4, '0')}`;
    const t0 = now - 120_000;
    const stream: EventEnvelope[] = [];
    const ev = (n: string, peakG: number, at: number): EventEnvelope => ({
      tenantId: 'quin-demo',
      eventId: `${deviceId}-${n}`,
      type: 'impact',
      source: `device:${deviceId}`,
      occurredAt: new Date(at).toISOString(),
      payload: { deviceId, peakG: Math.round(peakG * 10) / 10 },
    });
    const crashAt = rand() < CRASH_RATE ? Math.floor(rand() * EVENTS_PER_DEVICE) : -1;
    for (let i = 0; i < EVENTS_PER_DEVICE; i++) {
      const at = t0 + i * 1500;
      if (i === crashAt) {
        crashes++;
        const samples = 1 + Math.floor(rand() * 3);
        for (let s = 0; s < samples; s++) {
          const e = ev(`crash-${s}`, 9 + rand() * 16, at + s * 300);
          stream.push(e);
          if (rand() < REPLAY_RATE) replays.push(e);
        }
      } else {
        stream.push(ev(`bump-${i}`, 0.5 + rand() * 5.5, at));
      }
    }
    streams.push(stream);
  }
  // Interleave devices, as real traffic would, and add network resends.
  const traffic: EventEnvelope[] = [];
  for (let i = 0; i < EVENTS_PER_DEVICE + 3; i++) {
    for (const s of streams) {
      if (i < s.length) {
        traffic.push(s[i]);
        if (rand() < RESEND_RATE) traffic.push(s[i]);
      }
    }
  }
  return { traffic: [...traffic, ...replays], crashes, unique: streams.reduce((n, s) => n + s.length, 0), replays: replays.length };
}

async function main() {
  const app = await NestFactory.create(createAppModule({ random: rand }), { logger: false });
  await app.listen(0);
  const port = (app.getHttpServer().address() as AddressInfo).port;
  const services = app.get<Services>(SERVICES);
  services.notifier.failRate = NOTIFIER_FAIL_RATE;
  services.notifier.latencyMs = [5, 25];

  // Baseline: what plain HTTP on this machine can do, with an endpoint that does no work.
  let baselineRps: number | undefined;
  if (!DIRECT) {
    const n = 1000;
    let k = 0;
    const t = performance.now();
    await Promise.all(
      Array.from({ length: CONCURRENCY }, async () => {
        while (k++ < n) await (await fetch(`http://127.0.0.1:${port}/health`)).arrayBuffer();
      }),
    );
    baselineRps = Math.round(n / ((performance.now() - t) / 1000));
  }

  const { traffic, crashes, unique, replays } = buildTraffic();
  const http = new Metrics();
  let next = 0;
  let errors = 0;
  const started = Date.now();
  await Promise.all(
    Array.from({ length: CONCURRENCY }, async () => {
      while (next < traffic.length) {
        const e = traffic[next++];
        const t = performance.now();
        if (DIRECT) {
          const r = await services.pipeline.ingest(e);
          if (r.status === 'rejected') errors++;
        } else {
          const res = await fetch(`http://127.0.0.1:${port}/events`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(e) });
          await res.arrayBuffer();
          if (res.status !== 202) errors++;
        }
        http.observe('ingest_ms', performance.now() - t);
      }
    }),
  );
  const sendMs = Date.now() - started;
  await services.settle({ timeoutMs: 120_000 });
  const totalMs = Date.now() - started;

  const m = services.metrics;
  const incidents = services.crash.list();
  const contactsPerIncident = 2 * 2; // 2 contacts x (sms + email)
  const ingest = http.summary('ingest_ms')!;
  const alert = m.summary('alert_latency_ms');
  const e2e = m.summary('event_end_to_end_ms');
  const dlq = (await services.queue.deadLetters()).length;
  const alerts = services.notifier.delivered.filter((n) => n.channel !== 'emergency').length;
  const escalations = services.notifier.delivered.length - alerts;
  const f = (n: number | undefined) => (n === undefined ? '-' : n.toFixed(1));

  const checks = [
    ['one incident per crash', incidents.length === crashes, `${incidents.length} incidents for ${crashes} crashes`],
    ['every contact alerted once', alerts === incidents.length * contactsPerIncident, `${alerts} SMS/email alerts for ${incidents.length} incidents x ${contactsPerIncident}`],
    ['no duplicate deliveries', services.notifier.duplicateDeliveries === 0, `${services.notifier.duplicateDeliveries}`],
    ['nothing dead-lettered', dlq === 0, `${dlq}`],
    ['no failed or rejected sends', errors === 0, `${errors}`],
    ['every unique event stored once', m.get('events_accepted') === unique, `${m.get('events_accepted')} of ${unique}`],
  ] as const;

  const cpu = cpus();
  console.log(`## Load test: ${new Date().toISOString().slice(0, 10)}

Machine: ${cpu[0]?.model.trim()} (${cpu.length} logical cores), Node ${process.version}, in-memory backends, client and server in one process.
Mode: ${DIRECT ? 'direct (pipeline called in-process, no HTTP)' : `HTTP (POST /events, one event per request). Baseline for an empty GET /health on this machine: ${baselineRps} requests/s`}.

| Setting | Value |
|---|---|
| Devices | ${DEVICES} |
| Events per device | ${EVENTS_PER_DEVICE} |
| Events sent | ${traffic.length} (${unique} unique events, ${traffic.length - unique - replays} network resends, ${replays} reconnect replays) |
| Client concurrency | ${CONCURRENCY} |
| Crashes simulated | ${crashes} |
| Notification provider | 5-25 ms per call, ${(NOTIFIER_FAIL_RATE * 100).toFixed(0)}% failures |

| Result | Value |
|---|---|
| Ingest throughput | ${Math.round((traffic.length / sendMs) * 1000)} events/s (${(sendMs / 1000).toFixed(1)} s to send, ${(totalMs / 1000).toFixed(1)} s until fully processed) |
| Ingest latency | p50 ${f(ingest.p50)} ms · p95 ${f(ingest.p95)} ms · p99 ${f(ingest.p99)} ms |
| Event stored → processed | p50 ${f(e2e?.p50)} ms · p95 ${f(e2e?.p95)} ms · p99 ${f(e2e?.p99)} ms |
| Crash stored → all contacts alerted | p50 ${f(alert?.p50)} ms · p95 ${f(alert?.p95)} ms · p99 ${f(alert?.p99)} ms · max ${f(alert?.max)} ms |
| Duplicates dropped | ${m.get('events_duplicate_cache')} by the Redis-style cache, ${m.get('events_duplicate_store')} by the store |
| Impact samples merged into an existing incident | ${m.get('impacts_merged_into_incident')} |
| Provider failures retried | ${m.get('job_retries')} |
| Escalations (no acknowledgement within ${services.crash.slaMs} ms) | ${escalations} |

| Check | Result | Detail |
|---|---|---|
${checks.map(([name, ok, detail]) => `| ${name} | ${ok ? 'pass' : 'FAIL'} | ${detail} |`).join('\n')}
`);

  await app.close();
  if (CHECK && checks.some(([, ok]) => !ok)) process.exit(1);
}

void main().catch((err) => {
  console.error(err);
  process.exit(1);
});
