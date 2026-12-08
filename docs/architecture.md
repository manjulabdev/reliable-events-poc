# Architecture

```mermaid
flowchart LR
  subgraph Clients
    D[Devices / phones]
    A[Field-worker app<br/>offline queue]
    F[Remittance file<br/>835 subset]
  end
  D -->|POST /events| I
  A -->|POST /events batch| I
  F -->|POST /remittances<br/>one event per claim line| I

  subgraph Ingest
    I[Validate] --> R{Redis<br/>SET NX}
    R -->|seen| DUP[duplicate]
    R -->|new| S[(Event store = outbox<br/>MongoDB, _id = tenant:eventId)]
    S -->|_id exists| DUP
  end

  S -->|relay: unpublished rows| Q[[Queue<br/>BullMQ, jobId = event key]]
  Q --> W[Workers<br/>per-key lock]
  W -->|fail| B[retry with exponential<br/>backoff + jitter]
  B --> Q
  W -->|attempts used up| DLQ[[Dead-letter queue<br/>GET /dlq, replay]]

  W --> C[Crash alerts]
  W --> WO[Work-order merge<br/>version vectors]
  W --> RM[Remittance matching]

  C -->|effect key per contact and channel| N[SMS / email mock]
  C -->|delayed job| ESC[SLA escalation]
  WO -->|erp.push job| ERP[ERP mock<br/>check-before-write]
  RM --> P[Postings]
  RM --> X[Exceptions with reasons]
```

## The guarantees, and how each one is met

| Guarantee | How | Where |
|---|---|---|
| A resend never creates a second event | Two layers. A Redis `SET NX` with a 24 h TTL catches most resends cheaply. The event store's primary key (`tenantId:eventId`) catches replays that arrive after the key expired. | `core/pipeline.ts` |
| An accepted event is never lost between the database and the queue | The stored row is its own outbox entry (`published: false`), so accepting an event is a single-document write. A relay publishes unpublished rows. It adds the job before marking the row published, and the job id is the event key, so a crash between the two steps only causes a duplicate add, which the queue ignores. | `core/event-store.ts`, `core/relay.ts` |
| A failed step is retried, but not forever | Exponential backoff with "equal jitter" (half fixed, half random), so jobs that failed together don't retry together. After N attempts the job goes to a dead-letter queue that can be inspected and replayed. | `core/backoff.ts`, `core/queue.ts` |
| A retry never repeats a side effect | Every SMS, ERP update and posting has an effect key. The key is taken as a short lease, becomes a long-lived "done" marker on success, and is released on failure. | `core/effects.ts` |
| Two events for the same device, work order or claim don't interleave | A per-key lock in the worker. | `core/mutex.ts` |
| A failed database insert doesn't block the client's retry | The Redis key is released when the insert fails. | `core/pipeline.ts` |

## Scenarios

**Crash alerts.** Impacts below a threshold are bumps. Impacts from one device within 60 s are one incident, so several samples or a replay never page anyone twice. Each contact gets one SMS and one email.

- Escalation is a delayed job with a deterministic id. Acknowledging the incident makes that job do nothing when it fires.
- Alert latency is measured from when the first event of the incident is stored until every contact has been notified.
- A first delivery that arrives long after the impact (the phone was offline) still alerts, but the incident is flagged `late`.

**Offline work-order sync.** Each field keeps a version vector. An incoming edit is handled in one of three ways:

- it has seen the current value: it is applied;
- it is older than the current value: it is ignored as stale;
- the two are concurrent: this is a real conflict. The later edit is kept (on a tie, the higher client id wins) and both values are recorded for review.

Edits to different fields never conflict. Applied changes go to the ERP as their own queued job, so an ERP outage delays them instead of losing them. Most ERPs don't deduplicate on their own, so the push looks the update up by our reference before writing. That way a "committed, but the response was lost" failure doesn't apply the update twice.

**Remittance.** The 835 subset is split into one event per claim line, with a stable id (`trace:line`). Each line is handled in one of two ways:

- it matches an open claim for the expected amount: it posts;
- otherwise it becomes an exception with a reason: `unknown_claim`, `denied`, `amount_mismatch`, `already_paid`, or a file-level `file_total_mismatch`.

Re-submitting a file posts nothing new and creates no new exceptions.

## Choices and trade-offs

- **At-least-once for alerts.** If a worker dies after sending an SMS but before recording it, the lease expires and the SMS is sent again. For a crash alert, a rare duplicate is better than a missed alert. Passing the effect key to providers that support idempotency keys closes this window.
- **In-memory fallbacks with the same contracts.** Redis, BullMQ and MongoDB are used when their URLs are set. Otherwise in-memory versions with the same behaviour run, so the tests and the load test need no infrastructure. **The Redis, BullMQ and MongoDB adapters type-check but have not been run against live services yet.**
- **BullMQ has no built-in dead-letter queue.** A job that uses up its attempts is copied to a second queue that no worker consumes. Replaying a job removes the old failed copy, then adds it again with the same id.
- **HTTP only.** The pitch notes mention MQTT for devices. An MQTT bridge would call the same `Pipeline.ingest`; it isn't built.

## Ordering and locking

The per-key lock works within one process. To run several worker processes:

- **Option 1:** partition by key. Use BullMQ Pro groups, a Kafka topic keyed by device or work order, or one queue per shard. Events for one key then always reach the same worker in order.
- **Option 2:** take a short Redis lock per key around the handler.

Option 1 also preserves order. Option 2 only prevents interleaving.

## Limits

- Domain state (incidents, work orders, claims, postings) is kept in memory. The event store is durable when MongoDB is set, but those domain collections are not.
- Metrics are kept in process. In production they would be Prometheus counters and histograms, plus a trace id carried from the HTTP request through each job.
- Fault injection (`POST /faults`) is a demo feature. It is disabled when `NODE_ENV=production` or `FAULT_INJECTION=off`.
- All data is synthetic: the helmets, contacts (`example.invalid`), work orders, claims and the remittance files.
