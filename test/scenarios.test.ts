import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { test } from 'node:test';
import type { Services } from '../src/services';
import { OfflineWorkOrderClient } from '../src/sim/offline-client';
import { impact, sleep, testServices } from './helpers';

const iso = (ms: number) => new Date(ms).toISOString();

// ---------- Crash alerts (Quin) ----------

test('crash: samples and replays of one crash make one incident; every contact gets each alert once despite provider failures', async () => {
  const s = await testServices();
  try {
    const t = Date.now();
    s.notifier.failNext = 3; // the first three sends fail with a 503
    await s.pipeline.ingestMany([
      impact('h1-a', 'helmet-1', 14, iso(t)),
      impact('h1-b', 'helmet-1', 17, iso(t + 400)), // second sample of the same crash
      impact('h1-a', 'helmet-1', 14, iso(t)), // replay after reconnect
      impact('h1-b', 'helmet-1', 17, iso(t + 400)),
      impact('bump', 'helmet-1', 3, iso(t + 900)), // below threshold
    ]);
    await s.settle();

    const incidents = s.crash.list();
    assert.equal(incidents.length, 1);
    assert.deepEqual(incidents[0].eventIds.sort(), ['h1-a', 'h1-b']);
    assert.equal(incidents[0].peakG, 17);
    assert.ok(incidents[0].alertedAt);
    // 2 contacts x (sms + email)
    assert.equal(s.notifier.delivered.length, 4);
    assert.equal(s.notifier.duplicateDeliveries, 0);
    assert.ok(s.metrics.get('job_retries') >= 1, 'failed sends were retried');
    assert.equal(s.metrics.get('events_duplicate_cache'), 2);
    assert.equal(s.metrics.get('impacts_below_threshold'), 1);
  } finally {
    await s.close();
  }
});

test('crash: a second crash outside the merge window is a new incident; a late first delivery still alerts, flagged late', async () => {
  const s = await testServices();
  try {
    const t = Date.now();
    await s.pipeline.ingestMany([
      impact('c1', 'helmet-2', 12, iso(t - 20 * 60_000)), // phone was offline for 20 min
      impact('c2', 'helmet-2', 12, iso(t)),
    ]);
    await s.settle();
    const [first, second] = s.crash.list().sort((a, b) => a.occurredAt - b.occurredAt);
    assert.equal(s.crash.list().length, 2);
    assert.equal(first.late, true);
    assert.equal(second.late, false);
    assert.equal(s.notifier.delivered.length, 8);
  } finally {
    await s.close();
  }
});

test('crash: escalates once when nobody acknowledges within the SLA; an acknowledged incident is not escalated', async () => {
  const s = await testServices({ crash: { ackSlaMs: 150 } });
  try {
    await s.pipeline.ingestMany([impact('x1', 'helmet-3', 15), impact('y1', 'helmet-4', 15)]);
    await s.settle();
    const acked = s.crash.list().find((i) => i.deviceId === 'helmet-4')!;
    s.crash.acknowledge(acked.id);
    await s.settle({ includeScheduled: true });

    const unacked = s.crash.list().find((i) => i.deviceId === 'helmet-3')!;
    assert.equal(unacked.status, 'escalated');
    assert.equal(s.crash.get(acked.id)!.status, 'acknowledged');
    assert.equal(s.notifier.delivered.filter((n) => n.channel === 'emergency').length, 1);
    assert.equal(s.metrics.get('escalations_not_needed'), 1);
  } finally {
    await s.close();
  }
});

// ---------- Offline work-order sync (Innovapptive) ----------

function client(s: Services, clientId: string, workOrderId = 'WO-1') {
  return new OfflineWorkOrderClient('plant-a', clientId, workOrderId, {
    send: (events) => s.pipeline.ingestMany(events),
    pull: async (id) => s.workOrders.view('plant-a', id),
  });
}

test('work orders: offline edits to different fields merge cleanly; the same field edited concurrently is one recorded conflict', async () => {
  const s = await testServices();
  try {
    const a = client(s, 'tech-a');
    const b = client(s, 'tech-b');
    await a.edit({ status: 'assigned', priority: 2 });
    await s.settle();
    await a.sync();
    await b.sync();

    a.online = false;
    b.online = false;
    await a.edit({ status: 'in_progress' });
    await a.edit({ notes: 'valve seized' });
    await sleep(5);
    await b.edit({ status: 'on_hold' }); // later edit, same field
    await b.edit({ priority: 1 });

    a.online = true;
    b.online = true;
    await b.flush();
    await a.flush(); // arrives last but was edited first
    await s.settle();

    const wo = s.workOrders.view('plant-a', 'WO-1')!;
    assert.deepEqual(wo.values, { status: 'on_hold', priority: 1, notes: 'valve seized' });
    assert.equal(wo.conflicts.length, 1);
    assert.equal(wo.conflicts[0].field, 'status');
    assert.equal(wo.conflicts[0].winner.by, 'tech-b');
    assert.equal(wo.conflicts[0].loser.value, 'in_progress');
  } finally {
    await s.close();
  }
});

test('work orders: a resend after a lost ack is dropped, and stale edits never overwrite newer ones', async () => {
  const s = await testServices();
  try {
    const a = client(s, 'tech-a');
    a.loseNextAck = true;
    await a.edit({ status: 'assigned' });
    assert.equal(a.outbox.length, 1, 'client did not hear back, so it keeps the edit');
    await a.flush();
    assert.equal(a.outbox.length, 0);
    assert.equal(s.metrics.get('events_duplicate_cache'), 1);

    // An old edit delivered out of order (vv {tech-a:1}) after a newer one ({tech-a:2}).
    await a.edit({ status: 'done' });
    await s.settle();
    await s.pipeline.ingest({ tenantId: 'plant-a', eventId: 'tech-a-old', type: 'workorder.update', source: 'app:tech-a', occurredAt: iso(Date.now()), payload: { workOrderId: 'WO-1', clientId: 'tech-a', vv: { 'tech-a': 1 }, changes: { status: 'assigned' }, editedAt: iso(Date.now() - 60_000) } });
    await s.settle();
    assert.equal(s.workOrders.view('plant-a', 'WO-1')!.values.status, 'done');
    assert.equal(s.metrics.get('workorder_stale_fields'), 1);
  } finally {
    await s.close();
  }
});

test('work orders: an ERP outage dead-letters pushes; replay after recovery applies each update exactly once, even with lost responses', async () => {
  const s = await testServices();
  try {
    const a = client(s, 'tech-a');
    s.erp.down = true;
    await a.edit({ status: 'in_progress' });
    await a.edit({ notes: 'replaced gasket' });
    await s.settle();

    const dead = await s.queue.deadLetters();
    assert.equal(dead.length, 2);
    assert.ok(dead.every((d) => d.name === 'erp.push' && d.attempts === 4));
    assert.equal(s.erp.appliedCount, 0);

    s.erp.down = false;
    s.erp.loseNextResponses = 1; // the ERP commits the first update but the response is lost
    for (const d of dead) await s.queue.replay(d.id);
    await s.settle();

    assert.equal(s.erp.appliedCount, 2);
    assert.equal(s.erp.duplicateApplies, 0);
    assert.equal(s.metrics.get('erp_already_applied'), 1, 'the retry found the committed update and skipped it');
    assert.equal((await s.queue.deadLetters()).length, 0);
  } finally {
    await s.close();
  }
});

// ---------- Remittance (HUMS) ----------

const era = (name: string) => readFileSync(join(__dirname, '..', 'data', 'remittance', name), 'utf8');

test('remittance: matching lines post, the rest become exceptions with reasons; re-submitting changes nothing', async () => {
  const s = await testServices();
  try {
    const first = await s.remittance.submit('demo-clinic', era('era-0001.835'), s.pipeline);
    assert.deepEqual([first.lines, first.accepted, first.duplicates], [6, 6, 0]);
    await s.settle();

    const summary = s.remittance.summary('EFT0001001')!;
    assert.deepEqual(summary.posted, { count: 3, cents: 30000 });
    assert.deepEqual(summary.exceptions.byReason, { amount_mismatch: 1, denied: 1, unknown_claim: 1 });
    assert.equal(summary.pending, 0);

    const again = await s.remittance.submit('demo-clinic', era('era-0001.835'), s.pipeline);
    assert.deepEqual([again.accepted, again.duplicates], [0, 6]);
    await s.settle();
    assert.deepEqual(s.remittance.summary('EFT0001001'), summary);
    assert.equal(s.remittance.listPostings().length, 3);
  } finally {
    await s.close();
  }
});

test('remittance: a second file paying an already-paid claim is an exception, not a double posting', async () => {
  const s = await testServices();
  try {
    await s.remittance.submit('demo-clinic', era('era-0001.835'), s.pipeline);
    await s.settle();
    await s.remittance.submit('demo-clinic', era('era-0002.835'), s.pipeline);
    await s.settle();

    const second = s.remittance.summary('EFT0001002')!;
    assert.deepEqual(second.posted, { count: 1, cents: 4500 });
    assert.deepEqual(second.exceptions.byReason, { already_paid: 1 });
    assert.equal(s.remittance.claim('demo-clinic', 'CLM-1001')!.paidBy, 'EFT0001001:1');
    assert.equal(s.remittance.listPostings().filter((p) => p.claimId === 'CLM-1001').length, 1);
  } finally {
    await s.close();
  }
});
