import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { createInterface } from 'node:readline/promises';
import { createServices } from './services';
import { OfflineWorkOrderClient } from './sim/offline-client';

/**
 * A narrated run of the three scenarios, in memory, for a screen recording: `npm run demo`.
 * Add `-- --step` to wait for Enter between scenes, so you can talk over each one.
 */
const rl = process.argv.includes('--step') ? createInterface({ input: process.stdin, output: process.stdout }) : undefined;
let inputOpen = true;
rl?.on('close', () => (inputOpen = false));
const pause = async () => {
  if (rl && inputOpen) await rl.question('\x1b[2m   (Enter for the next scene)\x1b[0m').catch(() => undefined);
};
const say = (s: string) => console.log(s.replace(/^(\n?)(\d\).*)$/s, '$1\x1b[1m$2\x1b[0m'));
const iso = (ms: number) => new Date(ms).toISOString();

async function main() {
  const s = await createServices({ queueOptions: { attempts: 4, backoffBaseMs: 50, backoffMaxMs: 400 }, crash: { ackSlaMs: 1500 } });

  say('\n1) Crash alerts: duplicates, replays, a flaky SMS provider, and an SLA');
  const t = Date.now();
  const imp = (id: string, device: string, g: number, at: number) => ({ tenantId: 'quin-demo', eventId: id, type: 'impact', source: `device:${device}`, occurredAt: iso(at), payload: { deviceId: device, peakG: g } });
  s.notifier.failNext = 2;
  const results = await s.pipeline.ingestMany([imp('a-1', 'helmet-7', 16, t), imp('a-2', 'helmet-7', 19, t + 300), imp('a-1', 'helmet-7', 16, t), imp('b-1', 'helmet-8', 12, t)]);
  say(`   sent 4 events: ${results.map((r) => `${r.eventId} ${r.status === 'duplicate' ? 'duplicate (dropped)' : r.status}`).join(', ')}`);
  await s.settle();
  for (const i of s.crash.list()) say(`   one incident for ${i.deviceId}: ${i.eventIds.length} reading(s) merged, contacts alerted in ${i.alertedAt! - i.firstReceivedAt} ms`);
  say(`   SMS/email delivered: ${s.notifier.delivered.length}, duplicates: ${s.notifier.duplicateDeliveries}, provider failures retried: ${s.metrics.get('job_retries')}`);
  const helmet8 = s.crash.list().find((i) => i.deviceId === 'helmet-8')!;
  s.crash.acknowledge(helmet8.id);
  say(`   helmet-8's contact acknowledged; helmet-7's did not. Waiting out the ${1500} ms SLA...`);
  await s.settle({ includeScheduled: true });
  for (const i of s.crash.list()) say(`   ${i.deviceId}: ${i.status}`);

  await pause();
  say('\n2) Offline work-order sync: two technicians, no signal, then an ERP outage');
  const mk = (id: string) => new OfflineWorkOrderClient('plant-a', id, 'WO-42', { send: (e) => s.pipeline.ingestMany(e), pull: async (w) => s.workOrders.view('plant-a', w) });
  const a = mk('tech-a');
  const b = mk('tech-b');
  await a.edit({ status: 'assigned' });
  await s.settle();
  await a.sync();
  await b.sync();
  a.online = b.online = false;
  await a.edit({ status: 'in_progress', notes: 'valve seized' });
  await new Promise((r) => setTimeout(r, 5));
  await b.edit({ status: 'on_hold' });
  say(`   offline: tech-a queued ${a.outbox.length} edit, tech-b queued ${b.outbox.length}`);
  s.erp.down = true;
  a.online = b.online = true;
  await b.flush();
  await a.flush();
  await s.settle();
  const wo = s.workOrders.view('plant-a', 'WO-42')!;
  say(`   merged: ${JSON.stringify(wo.values)}`);
  say(`   conflict on "${wo.conflicts[0].field}": kept ${wo.conflicts[0].winner.by}'s "${wo.conflicts[0].winner.value}", recorded ${wo.conflicts[0].loser.by}'s "${wo.conflicts[0].loser.value}"`);
  const dead = await s.queue.deadLetters();
  say(`   ERP was down: ${dead.length} pushes in the dead-letter queue after ${dead[0]?.attempts} attempts each`);
  s.erp.down = false;
  s.erp.loseNextResponses = 1;
  for (const d of dead) await s.queue.replay(d.id);
  await s.settle();
  say(`   ERP back, one response lost on the way: ${s.erp.appliedCount} updates in the ERP in total (1 from before the outage), duplicates ${s.erp.duplicateApplies}`);

  await pause();
  say('\n3) Remittance: post what matches, explain what does not, re-run safely');
  const file = readFileSync(join(__dirname, '..', 'data', 'remittance', 'era-0001.835'), 'utf8');
  await s.remittance.submit('demo-clinic', file, s.pipeline);
  await s.settle();
  const again = await s.remittance.submit('demo-clinic', file, s.pipeline);
  await s.settle();
  const sum = s.remittance.summary('EFT0001001')!;
  say(`   ${sum.lines} claim lines: ${sum.posted.count} posted ($${(sum.posted.cents / 100).toFixed(2)}), exceptions ${JSON.stringify(sum.exceptions.byReason)}`);
  say(`   same file again: ${again.duplicates} duplicates, postings still ${s.remittance.listPostings().length}`);
  for (const x of s.remittance.listExceptions()) say(`   - ${x.claimId}: ${x.reason} (${x.detail})`);

  rl?.close();
  await s.close();
}

void main();
