# D0.2 local performance baseline

This historical El Capitan baseline measures the stated Go workload on a
single host. Cross-language worker interoperability is verified separately
in the [TypeScript worker evidence](d03-phase3-evidence.md).

Run `make benchmark-workflow` with disposable PostgreSQL and RabbitMQ.
The target compiles the engine from the current checkout, runs real engine
and SDK worker processes, and reports measurements without latency thresholds.

The December 10, 2026 run used engine commit
`a9aaa673fb37f03f27e81e64f96116ce597c611f` with the Phase 6 test harness.
The host ran macOS 26.6.2 on an Apple M5 with 10 logical CPUs and 24 GiB
memory. The Go version was 1.27.4 on arm64. OrbStack Docker 29.4.0 reported
10 CPUs and approximately 11.7 GiB VM memory. Services used PostgreSQL
18.7 and RabbitMQ 4.4.1 in separate containers with loopback ports.

## Method

Each case used a fresh schema and queue, and warmed up with five submissions
of the same shape before measuring. One client sent serial requests,
alternating endpoints where two engines ran. Workers each used concurrency
one and returned a fixed result. The worker processes recorded handler entry
with one timing write per invocation. The two-replica case kept one worker
and one worker API endpoint so the replica comparison kept worker throughput
settings fixed. Orchestration polled every 250 ms in batches of 100.
The PostgreSQL connection pool limit was 16 per engine, with up to four idle
connections. The reconciliation scan interval was five seconds and the stale
age was five minutes.

Elapsed time includes submission and drain, ending at the first 100 ms
observation after all expected tasks and events finished. Admission rate
uses just the request loop. Dispatch latency is outbox creation to recorded
publication. Claim-to-handler uses the engine log timestamp immediately after durable
claim and the worker handler timestamp. Both processes use the same host
clock. A repeat run exposed a VM/host clock step, so the harness avoids
subtracting PostgreSQL timestamps from host timestamps. Warm-up records are
excluded by submission identity. Dependency activation is measured
from the last predecessor's terminal timestamp to the dependent outbox row.
Workflow latency is creation to persisted finalization. Event latency is
terminal event creation to acknowledgement. The harness reports nearest-rank
p50/p95/p99 with at least 20 samples, and a median alone for smaller sets.

## Throughput

| Workload | Engines / workers | Admission / total time (s) | Admissions/s | Tasks/s | Event ACKs/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1,000 standalone tasks | 1 / 1 | 2.793 / 4.513 | 358.1 | 221.6 | — |
| 100 × 7-node fan-out/fan-in | 1 / 1 | 0.546 / 4.212 | 183.3 | 166.2 | 166.2 |
| 100 × 7-node fan-out/fan-in | 2 / 1 | 0.880 / 3.909 | 113.7 | 179.1 | 179.1 |
| 20 × 30-node fan-out/fan-in | 1 / 2 | 0.312 / 4.315 | 64.2 | 139.0 | 139.0 |
| One 100-node fan-out/fan-in | 1 / 2 | 0.040 / 1.118 | — | 89.4 | 89.4 |

All five cases drained. The measured work produced zero dispatch reconciliations
and zero orchestration retries.

## Latency in milliseconds

Values are p50 / p95 / p99. Single values in the last row are one observation.

| Workload | Admission | Dispatch | Claim → handler | Dependency activation | Workflow completion | Event acknowledgement |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Standalone | 2.442 / 4.709 / 7.244 | 471.925 / 524.536 / 527.519 | 0.046 / 0.128 / 0.204 | — | — | — |
| Small, 1 engine | 5.191 / 8.367 / 9.224 | 194.235 / 369.579 / 394.863 | 0.051 / 0.127 / 0.183 | 478.938 / 772.447 / 932.356 | 3477.494 / 3626.056 / 3656.253 | 731.032 / 952.855 / 964.641 |
| Small, 2 engines | 8.054 / 14.423 / 20.271 | 110.788 / 232.344 / 254.227 | 0.049 / 0.164 / 0.205 | 248.409 / 399.528 / 417.258 | 2919.756 / 3227.702 / 3260.446 | 286.810 / 489.987 / 712.048 |
| Medium | 14.644 / 24.792 / 28.212 | 687.049 / 1086.109 / 1128.095 | 0.083 / 0.178 / 0.239 | 337.648 / 637.970 / 1332.008 | 3568.884 / 3882.055 / 3951.849 | 1225.810 / 1672.870 / 1703.668 |
| 100 nodes | 40.430 | 239.650 / 385.799 / 398.070 | 0.090 / 0.233 / 0.266 | 227.462 / 240.264 / 241.489 | 1003.716 | 187.550 / 436.323 / 441.361 |

## Sampled resource peaks

PostgreSQL counts include engine connections only. RabbitMQ measures ready
messages, excluding in-flight deliveries. Process RSS and `ps` CPU percentages
are sampled aggregates across each process group. Peaks can occur in
different samples. A sampled zero indicates the sampler did not see backlog.

| Workload | PG connected / active | Rabbit ready | Unpublished outbox | Pending events / oldest (ms) | Engine MiB / CPU % | Worker MiB / CPU % |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Standalone | 4 / 3 | 355 | 204 | 0 / 0.00 | 30.9 / 54.6 | 25.7 / 5.8 |
| Small, 1 engine | 4 / 2 | 190 | 139 | 239 / 964.33 | 29.4 / 51.4 | 25.9 / 6.2 |
| Small, 2 engines | 8 / 3 | 252 | 135 | 118 / 808.51 | 56.9 / 59.8 | 24.6 / 6.0 |
| Medium | 5 / 4 | 1 | 284 | 352 / 1680.25 | 30.6 / 59.3 | 50.9 / 9.9 |
| 100 nodes | 4 / 2 | 0 | 94 | 54 / 428.10 | 30.5 / 46.6 | 50.4 / 6.8 |

In this run, dispatch and orchestration waits dominated claim-to-handler
time. Adding an engine reduced the small workload's completion p95 from
3.63 seconds to 3.23 seconds while increasing observed engine memory and
connection use. Replicate the runs before attributing all of that difference
to the second engine. The suite did not profile schema compilation, compare
batch sizes or measure long-running, suspension-heavy or skewed multi-tenant
traffic. These are local measurements for regression comparison.
