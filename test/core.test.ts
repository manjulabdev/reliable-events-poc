import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { test } from 'node:test';
import { backoffDelay } from '../src/core/backoff';
import { MemoryEventStore } from '../src/core/event-store';
import { MemoryIdempotencyStore } from '../src/core/idempotency';
import { Metrics } from '../src/core/metrics';
import { KeyedMutex } from '../src/core/mutex';
import { InProcessQueue } from '../src/core/queue';
import { parseRemittance, RemittanceParseError } from '../src/scenarios/remittance-parser';
import { compare, merge } from '../src/scenarios/version-vector';
import { impact, sleep, testServices } from './helpers';

test('backoff doubles per attempt, stays within [cap/2, cap] and respects the max', () => {
  for (const r of [0, 0.5, 0.999]) {
    const rnd = () => r;
    assert.ok(backoffDelay(1, 100, 10_000, rnd) >= 50 && backoffDelay(1, 100, 10_000, rnd) <= 100);
    assert.ok(backoffDelay(4, 100, 10_000, rnd) >= 400 && backoffDelay(4, 100, 10_000, rnd) <= 800);
    assert.ok(backoffDelay(20, 100, 10_000, rnd) <= 10_000);
  }
  assert.equal(backoffDelay(3, 100, 10_000, () => 0), 200);
});

test('version vectors: ordering and merge', () => {
  assert.equal(compare({ a: 1 }, { a: 1 }), 'equal');
  assert.equal(compare({ a: 2 }, { a: 1 }), 'after');
  assert.equal(compare({ a: 1 }, { a: 1, b: 1 }), 'before');
  assert.equal(compare({ a: 2 }, { a: 1, b: 1 }), 'concurrent');
  assert.deepEqual(merge({ a: 2, b: 1 }, { b: 3, c: 1 }), { a: 2, b: 3, c: 1 });
});

test('queue: retries with backoff, dead-letters after the last attempt, replays, ignores duplicate ids', async () => {
  const metrics = new Metrics();
  const q = new InProcessQueue({ attempts: 3, concurrency: 4, backoffBaseMs: 1, backoffMaxMs: 5 }, metrics);
  const calls = new Map<string, number>();
  let healthy = false;
  q.start(async (job) => {
    calls.set(job.id, (calls.get(job.id) ?? 0) + 1);
    if (job.id === 'flaky' && job.attempt < 3) throw new Error('transient');
    if (job.id === 'broken' && !healthy) throw new Error('downstream down');
  });
  assert.equal(await q.add('x', {}, { jobId: 'flaky' }), 'added');
  assert.equal(await q.add('x', {}, { jobId: 'broken' }), 'added');
  assert.equal(await q.add('x', {}, { jobId: 'flaky' }), 'duplicate');
  await q.idle();

  assert.equal(calls.get('flaky'), 3, 'flaky succeeds on its third attempt');
  assert.equal(calls.get('broken'), 3, 'broken uses all three attempts');
  const dead = await q.deadLetters();
  assert.deepEqual(dead.map((d) => [d.id, d.attempts, d.error]), [['broken', 3, 'downstream down']]);

  healthy = true;
  assert.equal(await q.replay('broken'), true);
  await q.idle();
  assert.equal(calls.get('broken'), 4);
  assert.equal((await q.deadLetters()).length, 0);
  assert.equal(metrics.get('job_retries'), 4);
  await q.close();
});

test('keyed mutex: same key runs in order, different keys overlap', async () => {
  const m = new KeyedMutex();
  const log: string[] = [];
  const task = (key: string, name: string, ms: number) => m.run(key, async () => { log.push(`start ${name}`); await sleep(ms); log.push(`end ${name}`); });
  await Promise.all([task('a', 'a1', 15), task('a', 'a2', 1), task('b', 'b1', 1)]);
  assert.ok(log.indexOf('end a1') < log.indexOf('start a2'), 'a2 waits for a1');
  assert.ok(log.indexOf('start b1') < log.indexOf('end a1'), 'b1 does not wait for a1');
});

test('ingest: duplicates caught by the cache, then by the store after the cache key expires; tenants are separate', async () => {
  let clock = Date.now();
  const idem = new MemoryIdempotencyStore(() => clock);
  const s = await testServices({ idem });
  try {
    const e = impact('evt-1', 'helmet-1', 2);
    assert.equal((await s.pipeline.ingest(e)).status, 'accepted');
    assert.deepEqual(await s.pipeline.ingest(e), { eventId: 'evt-1', status: 'duplicate', detail: 'idempotency-cache' });

    clock += 25 * 3600_000; // the 24 h cache key has expired: a late replay
    assert.deepEqual(await s.pipeline.ingest(e), { eventId: 'evt-1', status: 'duplicate', detail: 'event-store' });

    assert.equal((await s.pipeline.ingest({ ...e, tenantId: 'other-tenant' })).status, 'accepted');
    assert.equal((await s.store.counts()).total, 2);
  } finally {
    await s.close();
  }
});

test('ingest: invalid events are rejected with a reason', async () => {
  const s = await testServices();
  try {
    const bad = [
      [{ ...impact('e1', 'd1', 9), type: 'nope' }, /type must be one of/],
      [{ ...impact('e2', 'd1', 9), occurredAt: 'yesterday' }, /occurredAt/],
      [{ ...impact('e3', 'd1', 9), payload: { deviceId: 'd1', peakG: -1 } }, /peakG/],
      [{ ...impact('', 'd1', 9) }, /eventId/],
      ['not an object', /JSON object/],
    ] as const;
    for (const [event, reason] of bad) {
      const r = await s.pipeline.ingest(event);
      assert.equal(r.status, 'rejected');
      assert.match(r.detail ?? '', reason);
    }
    assert.equal((await s.store.counts()).total, 0);
  } finally {
    await s.close();
  }
});

test('ingest: a store failure releases the idempotency key so the client retry is accepted', async () => {
  const store = new MemoryEventStore();
  const s = await testServices({ store });
  try {
    store.failNextInserts = 1;
    await assert.rejects(s.pipeline.ingest(impact('evt-9', 'helmet-9', 2)), /event store unavailable/);
    assert.equal((await s.pipeline.ingest(impact('evt-9', 'helmet-9', 2))).status, 'accepted');
  } finally {
    await s.close();
  }
});

test('remittance parser: reads trace, payer, total and claim lines in cents; rejects bad files', () => {
  const f = parseRemittance(readFileSync(join(__dirname, '..', 'data', 'remittance', 'era-0001.835'), 'utf8'));
  assert.equal(f.traceNumber, 'EFT0001001');
  assert.equal(f.payer, 'DEMO HEALTH PLAN');
  assert.equal(f.totalPaidCents, 57500);
  assert.equal(f.claims.length, 6);
  assert.deepEqual(f.claims[0], { line: 1, claimId: 'CLM-1001', statusCode: '1', billedCents: 20000, paidCents: 15000 });
  assert.throws(() => parseRemittance('BPR*I*10.00~CLP*X*1*1.00*1.00~'), RemittanceParseError);
  assert.throws(() => parseRemittance('BPR*I*abc~TRN*1*T1~CLP*X*1*1.00*1.00~'), /not an amount/);
});
