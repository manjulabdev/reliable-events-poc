# Load test results

`npm run load` starts the real API, then simulated helmets send impact events to it:

- **Traffic:** 300 devices send 60 events each.
- **Crashes:** about 30% of devices crash once, and each crash sends 1–3 samples.
- **Network resends:** the client resends 5% of requests.
- **Reconnect replays:** 30% of crash samples are sent again at the end, as a phone does when it reconnects.
- **Notification provider:** each call takes 5–25 ms, and 2% of calls fail.

The run fails (`--check`) unless all of these hold:

- one incident per crash;
- every contact alerted exactly once;
- no duplicate deliveries;
- nothing dead-lettered;
- every unique event stored once.

CI runs a smaller version on every push.

**Read the numbers with care.** They come from one run on a 4-core laptop (Intel i3-1005G1, Windows 11, Node 22), with the client and server in one process and in-memory backends. Local HTTP is slow on this machine: an endpoint that does no work (`GET /health`) reached only about 80–200 requests/s. The HTTP throughput below therefore measures the machine, not the pipeline. The direct run (`--direct`) calls the pipeline in-process and shows its own capacity.

## Correctness (both runs)

| Check | Result |
|---|---|
| One incident per crash | 87 incidents for 87 crashes |
| Every contact alerted once | 348 SMS/email alerts = 87 × 2 contacts × 2 channels |
| Duplicate deliveries | 0 |
| Dead-lettered jobs | 0 (provider failures were retried and succeeded) |
| Unique events stored | 18,089 of 18,089 |
| Duplicates dropped | 923 (871 network resends + 52 reconnect replays) |
| Extra crash samples merged into an open incident | 89 |

## HTTP run: `npm run load`

19,012 requests, one event per request, 64 concurrent clients.

| Measure | p50 | p95 | p99 |
|---|---|---|---|
| Ingest request (HTTP round trip) | 131 ms | 249 ms | 348 ms |
| Event stored → processed | 36 ms | 77 ms | 110 ms |
| Crash stored → all contacts alerted | 99 ms | 388 ms | 425 ms |

- **Throughput:** 434 events/s. This is the local HTTP ceiling described above.
- **Escalations:** 24 incidents escalated because no one acknowledged them within 30 s. In this run that is correct: no one was acknowledging anything.
- **What drives alert latency:** each alert makes four provider calls of 5–25 ms each. The p95 and p99 also include retry backoff after a failed call.

## Direct run: `npm run load -- --direct`

The same traffic, sent straight into `Pipeline.ingest`. All 19,012 events arrive within about 0.1 s, a much harsher burst than real traffic.

| Measure | p50 | p95 | p99 |
|---|---|---|---|
| Ingest (validate + dedupe + store) | 0.3 ms | 0.7 ms | 5.6 ms |
| Event stored → processed | 319 ms | 506 ms | 520 ms |
| Crash stored → all contacts alerted | 323 ms | 537 ms | 554 ms |

- **Throughput:** about 150,000 events/s for ingest. The whole backlog was processed in 0.8 s.
- **Latency:** latency here is mostly time spent waiting in the backlog. The workers drain 19,000 events with a concurrency of 16.

## What would change with Redis, MongoDB and real providers

- **Ingest** adds two network round trips: Redis `SET NX` and a MongoDB insert. Expect a few milliseconds per event rather than sub-millisecond. Batching the insert is the first optimisation to make.
- **Alert latency** is set by the SMS and email providers, not by the pipeline.
- **Throughput** scales out with more worker processes. That needs work partitioned by device (see "Ordering and locking" in the [architecture doc](architecture.md)).

These runs have not been repeated against Redis and MongoDB yet.
