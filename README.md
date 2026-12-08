# Reliable events PoC

![Animated terminal recording of npm run demo: deduplicated crash alerts with escalation, offline work-order merge through an ERP outage, and remittance reconciliation](docs/demo.svg)

<sub>Real output of `npm run demo` (in-memory backends), replayed as an animation.</sub>

A NestJS + TypeScript service that takes events from devices, mobile apps and files and processes each one exactly once in effect. Duplicates, replays, outages and lost responses don't cause double alerts, double ERP updates or double postings. Each guarantee has a test that checks it.

The same core runs three scenarios:

| Scenario | The hard part it shows |
|---|---|
| **Crash alerts** (helmet sensors) | A crash sends several samples, and the phone replays them on reconnect. Every contact must be alerted once, fast, with escalation if no one acknowledges. |
| **Offline work-order sync** (field-worker app) | Technicians edit offline and sync later, in any order. Edits must merge per field, real conflicts must be recorded, and updates must reach a flaky ERP without duplicates. |
| **Remittance reconciliation** (medical billing) | Payment lines from a payer file must post against claims, mismatches must become exceptions with reasons, and re-running a file must be safe. |

The design and its trade-offs are in [docs/architecture.md](docs/architecture.md); the measured numbers are in [docs/load-test.md](docs/load-test.md).

## What it does

- **Two-layer deduplication.** A Redis `SET NX` check catches resends, and the event store's primary key catches late replays.
- **Outbox.** The stored event row is its own outbox entry, and a relay moves it to the queue. Nothing accepted can be lost between the database and the queue.
- **Retries.** Exponential backoff with jitter, and a dead-letter queue you can inspect and replay over HTTP.
- **Idempotent side effects.** Every SMS, ERP push and posting has a key, so retries never repeat an effect.
- **Per-key ordering.** Events for one device, work order or claim never interleave.
- **Metrics.** `GET /metrics` reports counters, latency percentiles, queue state, and duplicate counts from the mock providers.

## Stack

| Part | Stack |
|---|---|
| API | NestJS 11 on Node.js 22 |
| Idempotency keys | Redis, or in memory |
| Queue | BullMQ on Redis (with a dead-letter queue), or an in-process queue with the same contract |
| Event store / outbox | MongoDB, or in memory |
| Providers | Mocks for SMS/email, an ERP and a dispatch desk, with fault injection |

Each external service is used only when its URL is set. With none set, everything runs in memory, and the tests and load test need nothing else. The Redis, BullMQ and MongoDB adapters type-check but have not yet been run against live services.

## Run it

```bash
npm install
npm test                  # 16 tests: core contracts + all three scenarios
npm run demo              # narrated run of the three scenarios (add -- --step to pause between scenes)
npm run load -- --check   # load test over HTTP; fails if any guarantee breaks
npm run load -- --direct  # same traffic straight into the pipeline (no HTTP)
npm run dev               # API on http://localhost:3000
```

With real backing services:

```bash
docker compose up -d
REDIS_URL=redis://localhost:6379 MONGO_URL=mongodb://localhost:27017/reliable_events npm run dev
```

## API

| Method | Path | Purpose |
|---|---|---|
| POST | `/events` | One event or `{ "events": [...] }`. Each one gets `accepted`, `duplicate` (and which layer caught it) or `rejected` (with the reason). |
| GET | `/incidents` · POST `/incidents/:id/ack` | Crash incidents; acknowledging one stops its escalation. |
| GET | `/work-orders/:tenantId/:id` | Merged values, version vector and recorded conflicts. |
| POST | `/remittances` | `{ "tenantId", "content" }` with the 835 text. |
| GET | `/remittances/:trace` · `/exceptions` | Reconciliation summary; exceptions with reasons. |
| GET | `/dlq` · POST `/dlq/:id/replay` | Dead-lettered jobs; replay one after a fix or recovery. |
| GET | `/metrics` · `/health` | Counters, latency percentiles, queue and store state. |
| POST | `/faults` | Demo only: `{ "erpDown": true }`, `erpFailRate`, `notifierFailRate`. |

An event looks like this:

```json
{
  "tenantId": "quin-demo",
  "eventId": "helmet-0042-crash-0",
  "type": "impact",
  "source": "device:helmet-0042",
  "occurredAt": "2026-12-07T10:15:00.000Z",
  "payload": { "deviceId": "helmet-0042", "peakG": 17.5 }
}
```

`eventId` is the client's idempotency key. A resend must reuse it.

## Tests

`test/core.test.ts` covers:

- backoff bounds;
- version-vector ordering;
- queue retry, dead-letter and replay;
- lock ordering;
- both deduplication layers, including after the cache key expires;
- validation;
- releasing the key after a failed insert;
- the 835 parser.

`test/scenarios.test.ts` covers:

- **Crash alerts:** samples and replays of one crash make one incident, with a flaky provider and no duplicate deliveries; a second crash is a new incident; a late delivery is flagged; escalation happens only without an acknowledgement.
- **Work orders:** offline edits to different fields merge; a concurrent edit to the same field is recorded as one conflict; a resend after a lost ack is dropped; stale edits are ignored; during an ERP outage pushes go to the dead-letter queue, and replay applies each update exactly once, even when a response is lost.
- **Remittance:** lines post or become exceptions with reasons; re-submitting a file changes nothing; a second file paying an already-paid claim becomes an exception.

## Load test (summary)

Load test on a 4-core laptop with in-memory backends: 300 devices, 19,012 events, including 923 duplicates and replays. All checks passed in both modes:

- 87 crashes gave 87 incidents;
- 348 alerts were delivered, 0 duplicates;
- nothing was dead-lettered.

Measured results:

- **Crash stored → all contacts alerted:** p95 388 ms over HTTP. The provider mock adds 5–25 ms per call, and 2% of calls fail and are retried.
- **Direct ingest:** about 150,000 events/s.
- **HTTP throughput:** limited by the laptop's local HTTP stack.

The full numbers and caveats are in [docs/load-test.md](docs/load-test.md).

All data is synthetic.
