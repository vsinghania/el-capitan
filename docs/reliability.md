# El Capitan reliability verification

The D0.2 evidence below is historical. The later
[TypeScript client evidence](d03-phase2-evidence.md) and
[TypeScript worker evidence](d03-phase3-evidence.md) cover cross-SDK replay,
restricted broker access and fault recovery in the same local test envelope.

The verification started at PR #8's merge commit, `a9aaa673fb37f03f27e81e64f96116ce597c611f`.
All existing ADRs, migrations and engine contracts remain in place. Phase 6
adds test coverage, a local performance baseline and operator guidance.

## Guarantees exercised

- Admission persists a task or complete workflow topology and its initial
  dispatch obligations atomically. An exact submission replay keeps the
  original logical identity. PostgreSQL retains unpublished dispatches and
  unprocessed terminal events across supported interruptions.
- Each task has at most one valid owner. Replacement attempts increase the
  fencing token and new writes from stale owners fail. Physical execution
  may overlap after lease loss. Consumers own idempotency for external effects.
- A suspension ends the attempt without consuming failure budget. Resume
  input and the new dispatch obligation commit together. A checkpoint or
  subsequent suspension can atomically acknowledge input while preserving
  the original input in history.
- Fan-in requires all predecessors to succeed. Failure skips affected
  descendants while independent branches continue. The run waits for every
  runtime node to become terminal and finalizes from its immutable snapshot.
- Tenant identity follows retained work through shared processors. PostgreSQL
  enforces tenant and resource relationships. API and broker credentials
  govern separate access boundaries.

The guarantees and transaction ownership are described in
[architecture](architecture.md) and the accepted [ADRs](decisions/).

## Process fault injection

| Scenario | Evidence |
| --- | --- |
| Suspension committed before the worker could receive its reply | An external HTTP proxy withheld a successful reply from the real engine. The test sent SIGKILL and restarted the engine against the same schema. One suspended attempt, one suspension record, one checkpoint revision and the initial dispatch survived. Failure count, active attempts and terminal events stayed at zero. The exact worker request replayed the same suspension ID. |
| Resume committed before the reply and publication | The proxy withheld the successful resume reply while an AMQP partition blocked publication. The second engine was killed. The replacement read the same queued task, one resumed history row, pending input and one additional unpublished dispatch. The SDK replay returned the same transition. After reconnect, an injected duplicate delivery and two replacement workers still produced one new attempt, one checkpoint acknowledgement, one terminal task event and a successful workflow. |
| RabbitMQ stopped inside resume | An advisory lock stopped the resume transaction at the outbox insert. A separate connection observed the waiter and the old committed suspension. The test stopped the application in a disposable RabbitMQ container, released PostgreSQL and observed a committed resume and unpublished dispatch. Starting RabbitMQ again delivered the retained obligation. A duplicate delivery left the final attempt count at two. |
| Worker died after an independent checkpoint | In both registered and inline seven-node runs, the checkpointing worker process was killed after revision 1. The replacement was fenced at attempt 2, recovered that checkpoint and suspended twice. Both inputs were acknowledged and the final fan-in produced the same result. |
| Replica died during execution | Two engine binaries used one PostgreSQL schema and RabbitMQ. Twelve concurrent submissions resulted in six distinct runs. The surviving replica and competing workers completed every run. The sole lost owner's task recovered at fence 2. |
| PostgreSQL COMMIT reply lost | A local proxy dropped PostgreSQL's COMMIT acknowledgement for each admission route. The engine returned a transient server error. Direct inspection found the admitted identity and one root dispatch. Both exact replays returned the retained identity, and the standalone task and workflow finished. |
| RabbitMQ publication confirmation lost | A local proxy dropped an actual positive AMQP confirmation after routing. RabbitMQ retained the first message while PostgreSQL retained an unpublished reservation. Retry after the original reservation expired produced two deliveries for one dispatch, with one successful attempt. |
| Resume and expiry across replicas | One engine's resume waited on a PostgreSQL task lock before expiry. After the database clock passed the deadline, releasing the lock let resume and shared expiration scans proceed. Resume failed with a conflict and one expiration and terminal event survived, with the original dispatch count. |
| Live database partition | An accepted workflow remained durable while the engine reported PostgreSQL unavailable. The worker received a temporary registration failure. The same engine and worker recovered after reconnect and completed the run. |

Fault injection uses test-owned schemas, queues, subprocesses and controlled
local proxies. The RabbitMQ restart test stops only the broker container it
creates.

## Transaction boundary matrix

A rejected write establishes rollback. Withholding a successful engine
response establishes a definitive commit with a lost client acknowledgement.
Dropping PostgreSQL's `CommandComplete` during `COMMIT` is uncertain to the
engine. The proxy and a separate database connection establish the actual
outcome. Dropping a routed AMQP confirmation tests the corresponding publisher
uncertainty and duplicate external delivery.

| Operation | Before commit | After commit |
| --- | --- | --- |
| Standalone admission | Injected outbox failure rolls back task insertion. | Exact replay after lost PostgreSQL COMMIT acknowledgement keeps task ID, dispatch and policy. |
| Workflow admission | Injected insert failures roll back the entire DAG and root dispatches. | Concurrent matching requests and replay after lost PostgreSQL COMMIT acknowledgement keep one DAG and run ID. |
| Dispatch reservation | Rejected reservation write leaves dispatch available. | Expired reservation is replaced for the same dispatch and obsolete token cannot mark publication. |
| Broker publication | Connection failures keep outbox pending. | A routed delivery with a dropped positive confirmation leaves the outbox pending. Republish produces safe duplicate delivery. |
| Worker claim | Rejected task transition rolls back attempt and outbox claim marker. | Matching replay after a withheld response keeps attempt and fence. |
| Checkpoint | Rejected checkpoint update preserves the previous revision and pending input. | Exact replay keeps its revision. A committed checkpoint survives worker death. |
| Completion | Rejecting terminal event insertion rolls back both attempt and task outcome. | Response loss and exact replay preserve the terminal outcome. |
| Suspension | Rejected task update rolls back suspension history, attempt outcome and checkpoint. | Separate engine kill with withheld reply preserves the original identity. |
| Resume | Rejected task update rolls back input, transition and outbox insert. | Engine kill before response/publication preserves the resume input and dispatch. |
| Resume acknowledgement | Failing the checkpoint write leaves input pending and history unacknowledged. | Acknowledgement and checkpoint survive process death. |
| Dependency activation | Rejected event acknowledgement or outbox insertion rolls back activation. | The retained queued task and dispatch run after the publisher reconnects. |
| Failure propagation | Injected descendant write failure rolls back propagation and event acknowledgement. | Descendant states and unique events persist through replay, early output failures and restart recovery. |
| Workflow finalization | Injected finalize failure leaves the run recoverable. | Delayed or repeated events preserve terminal result and timestamp. |
| Event acknowledgement | Cancellation or process exit rolls back open event transactions. | Acknowledgement and effects commit together. A stale retry writer cannot reverse them. |
| Retry metadata | An injected retry-write failure leaves the event pending for subsequent discovery. | Backoff eligibility survives an isolated PostgreSQL restart. |

The Phase 6 end-to-end suite lives in [test/integration](../test/integration).
It launches the engine binary and drives the HTTP, AMQP and Go SDK contracts.
PostgreSQL provides test setup, fault synchronization and durable-state
assertions.

| Scenario | Test files |
| --- | --- |
| Workflow execution and replica recovery | [Composite workflows](../test/integration/workflow_composite_reliability_test.go), [engine lifecycle](../test/integration/engine_lifecycle_reliability_test.go) |
| Transaction and delivery boundaries | [Worker transactions](../cmd/workflow-engine/worker_transaction_reliability_test.go), [suspension and resume](../test/integration/task_suspension_reliability_test.go), [PostgreSQL and AMQP acknowledgements](../test/integration/protocol_acknowledgement_reliability_test.go) |
| Access, payloads and load | [Tenant access](../test/integration/tenant_access_reliability_test.go), [SDK payloads](../test/integration/sdk_payload_reliability_test.go), [performance workloads](../test/integration/workflow_performance_reliability_test.go) |

The worker transaction suite stays in `cmd/workflow-engine` with the
command package's in-process fixtures. Both packages use the shared
[integration fixtures](../internal/integrationtest). Phase 6 uses the
`integration,reliability` build tags. The earlier
[orchestration recovery](../cmd/workflow-engine/orchestration_recovery_integration_test.go),
[worker delivery](../cmd/workflow-engine/worker_integration_test.go) and
[task suspension](../cmd/workflow-engine/task_suspension_integration_test.go)
suites use the `integration` tag.

## Infrastructure and operational evidence

| Failure or boundary | Verification |
| --- | --- |
| Engine or worker termination | Process faults above and the existing paused-worker, expired-attempt and checkpoint-death tests. |
| PostgreSQL restart and temporary outage | Disposable PostgreSQL restart retained retry eligibility, a pending workflow event, a suspended task and previous task history. A separate live partition tested reconnection without restarting the engine. |
| RabbitMQ restart and connection loss | Broker stop/start during resume and the restricted-credentials broker restart suite. Existing worker tests recovered an active lease and retry across AMQP loss. |
| API acknowledgement loss | Existing claim, checkpoint, completion and suspension response-loss checks plus process-level suspension and resume boundaries. |
| PostgreSQL lock contention | Existing tests held run, discovery and event-acknowledgement locks. Operation deadlines rolled back the blocked work while another run progressed. |
| Graceful shutdown | Existing HTTP and worker drain tests plus three engine/worker cycles with a retained suspension. The SDK rejoined and released its AMQP consumer. Each engine's PostgreSQL sessions returned to zero after exit. |
| Isolation and revocation | Existing HTTP and persistence tests cover private/global definitions, execution owner, workflow runs and nodes, task history and interaction authorization. Restricted AMQP credentials cannot act on another tenant's queues. A separate live HTTP test covered cross-tenant registration, claim, heartbeat, checkpoint, suspension, completion, attempt and interaction access. Live revocation tests observed exactly one rejected checkpoint or suspension and a healthy worker completed new work. The lost owner's existing lease expired normally. |
| SDK contract | The existing workflow-runs example builds and executes in a separate Go module. The Phase 6 SDK test round-trips 64 KiB input, result, suspension request and resume input, plus a 256 KiB checkpoint. It verifies nested JSON, null, escaped characters, an exact large integer, summary pagination and full detail retrieval. |
| Database invariants | Post-fault queries check bidirectional node/task ownership, edge ownership, dispatch relationships, attempt and waiting-suspension uniqueness, checkpoint ownership, pending resume references, event cardinality and terminal run consistency. Successful results are checked against the stored output schema. |
| Migrations | Existing suites apply schema 11 fresh and upgrade supported versions through 11, retain tenant keys and execution history and verify the Phase 3B immutable-contract guard. The schema 10 fixture retains pending events and hashes and then advances the original workflow. Dirty and unsupported schemas are rejected. |
| Signals | Live tests verified committed checkpoint/suspension counters, an unavailable registration request and healthy recovery. Run lock, retry-write, committed transition and backlog coverage comes from orchestration integration tests and source inspection. Task IDs, test payloads and API keys were checked for absence from the relevant metrics or engine logs. |

The suite exercises supported retained-state recovery. The measured scenarios
use working persistent volumes and temporary interruptions. See
[operations](operations.md), [performance](performance-baseline.md) and
[known limitations](known-limitations.md).

## Acceptance evidence

| ID | Result | Evidence |
| --- | --- | --- |
| P6.1 | Passed | Existing Phase 2–5 evidence and remaining boundaries are consolidated here. |
| P6.2 | Passed | Seven-node composite completed after retry, checkpoint recovery, two suspensions, two acknowledgements and fan-in. |
| P6.3 | Passed | Exact registered and equivalent inline submissions produced the same validated result and per-node attempt counts. |
| P6.4 | Passed | Exhausted branch skipped shared descendants. An independent suspension held the run open while a separate branch succeeded. A schema/mapping failure retained successful task outcomes. |
| P6.5 | Passed | Real engine killed at the withheld suspension response, then exact replay returned original ID. |
| P6.6 | Passed | Real engine killed with a withheld resume response and unpublished dispatch, then exact replay and replacement execution succeeded. |
| P6.7 | Passed | RabbitMQ stop/start while an isolated PostgreSQL resume transaction remained open. |
| P6.8 | Passed | Matrix above covers rollback, definitive commit, uncertain COMMIT outcomes, lost client acknowledgements, lost broker confirmation and duplicate delivery. |
| P6.9 | Passed | Concurrent admissions through two actual engine processes and recovery by the survivor. |
| P6.10 | Passed | Overlapping worker processes and duplicate delivery verification. |
| P6.11 | Passed | Worker loss, checkpoint recovery, increasing fences and stale write rejection. |
| P6.12 | Passed | PostgreSQL-time race and live heartbeat deadline tests. |
| P6.13 | Passed | Rollback, exact replay, process death and retained checkpoint revision. |
| P6.14 | Passed | Atomic acknowledgement during both checkpoint and suspension, with history retained. |
| P6.15 | Passed | Existing replay, budget and termination races plus the controlled resume/expiry case across live replicas. |
| P6.16 | Passed | Competing predecessor completion and overlapping event discovery preserve one activation dispatch. |
| P6.17 | Passed | Injected propagation rollback, executed failure branch and immutable retained outcomes. |
| P6.18 | Passed | Finalization rollback, retry and terminal replay tests. |
| P6.19 | Passed | Repeated durable retries, backoff across restart, and retry-generation guard. Source has no finite attempt limit for orchestration. |
| P6.20 | Passed | Delayed PostgreSQL operations roll back, remain recoverable, and allow unrelated work to progress. |
| P6.21 | Passed | Isolated PostgreSQL restart plus temporary interruption of a live engine. |
| P6.22 | Passed | Isolated RabbitMQ stop/start during resume and the retained broker regression suite. |
| P6.23 | Passed | HTTP/worker drain, background join, and repeated engine/worker shutdown checks. |
| P6.24 | Passed | Registry, workflow and execution inspection tests, live cross-tenant HTTP tests for all worker ownership operations, persisted tenant context and isolated RabbitMQ permissions. |
| P6.25 | Passed | Claim rejection plus authenticated checkpoint and suspension rejection against a real revocation. Healthy worker receives unaffected work. |
| P6.26 | Passed | Database invariants ran after multi-replica, process-fault and composite workloads. |
| P6.27 | Passed | Existing fresh initialization, schema 7–11 upgrade coverage, incompatible/dirty schema rejection, and immutable contract checks. |
| P6.28 | Passed | Composite execution through public SDK and separate-module example compiled and executed in the integration suite. |
| P6.29 | Passed | Maximum accepted payloads round-trip through assignment and supported inspection routes. |
| P6.30 | Passed | Race-enabled suites and three repeated shutdown cycles with database and AMQP connection checks. Extended heap profiling is unverified. |
| P6.31 | Passed | Five measured local workloads with admission, execution and sampled resource data. |
| P6.32 | Passed | Signals audited and representative live counters/log hygiene checked. See the per-signal inventory in operations. |
| P6.33 | Passed | Known limitations and debt assessed and classified. |
| P6.34 | Passed within verified scope | No critical correctness defect was found in these runs. Long-duration limitations are recorded separately. |
| P6.35 | Passed | [Completion report](implementation.md#d02-phase-6--integration-and-reliability-verification). |

## Reproduce

Use `make test-workflow-reliability` for the race-enabled Extended verification suite,
`make test-workflow-fault-injection` for the dedicated commit-boundary faults,
and `make benchmark-workflow` for the local measurements. The integration
targets accept `TEST_DATABASE_URL` and `TEST_BROKER_URL`. The protocol
confirmation proxies use plaintext connections to disposable local services.
