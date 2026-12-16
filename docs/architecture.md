# Architecture boundaries

The engine is an independently deployed Go service. Its public surfaces are
authenticated HTTP, the versioned worker protocol, and the Go client and worker
SDK. Consumers own task handlers and the idempotency of their external effects.

```mermaid
flowchart LR
    Client[Go client or HTTP client] --> API[Authenticated HTTP]
    API --> Task[Task admission and inspection]
    API --> Registry[Task definition registry]
    API --> Workflow[Workflow definition registry]
    API --> Runs[Workflow run admission and inspection]
    Runs --> Workflow
    Runs --> Registry
    Runs --> DB
    Workflow --> Registry
    Workflow --> DB
    API --> Execution[Execution service]
    Task --> Registry
    Task --> DB[(PostgreSQL)]
    Registry --> DB
    Execution --> DB
    Maintenance[Shared lifecycle processors] --> DB
    Orchestration[Workflow orchestration processor] --> DB
    DB --> Publisher[Dispatch publisher]
    Publisher --> Broker[RabbitMQ]
    Broker --> Worker[Consumer worker SDK]
    Worker --> API
```

## SDK modules and protocol ownership

The root Go module builds the server. The Go client and worker live in the
independent `worker-sdk/go` module. The SDK uses private AMQP connectivity,
identity and JSON handling. The server keeps its own HTTP transport mappings,
broker adapter and durable execution state.

The language-independent contracts live under `api/`. OpenAPI describes
authenticated HTTP operations, JSON Schema describes AMQP notifications and
topology, and the worker protocol documents ownership, acknowledgements and
replay. Generation produces the Go worker wire models and TypeScript protocol
models. Public Go types, HTTP orchestration and worker lifecycle logic are
handwritten. Server integration tests resolve the public SDK through `go.work`.
[ADR 0026](decisions/0026-sdk-modules-and-protocol.md)

The TypeScript composition root creates five capability clients over public API
execution. Capability interfaces and public domain models are handwritten.
Generated wire declarations and validation metadata remain internal. The
protocol adapter converts exact JSON tokens using the canonical schemas. The
TypeScript public and worker clients use the same single-attempt Fetch
transport for authenticated requests and bounded responses, and each client
owns its retry policy. Both public clients classify replay eligibility at the
operation boundary. Go worker registration, ownership and reconciliation
retain their dedicated HTTP paths and policies. [ADR 0027](decisions/0027-public-clients-and-http-retries.md)

The TypeScript worker composes a private AMQP adapter, a shared execution pool
for each instance and assignment-owned HTTP services. Broker disconnects end
subscription sessions. Valid assignments continue over HTTP with independent
ownership signals. Checkpoints serialize at the attempt boundary. Completion
and suspension retain their exact request when a concurrent heartbeat
reports that their original commit ended the attempt.
[TypeScript worker architecture](decisions/0028-typescript-worker-execution.md)

## Capability ownership

| Capability | Responsibility |
| --- | --- |
| `internal/task` | Canonical submission identity, input validation, admission policy, and task inspection. |
| `internal/taskdefinition` | Tenant-private and system-owned immutable contracts, registry replay and exact version resolution. |
| `internal/workflowdefinition` | Tenant-private immutable DAGs, pinned task contracts, structural validation and pure mapping resolution. |
| `internal/workflowrun` | Exact-version and inline admission, immutable runtime snapshots, eager graph persistence and tenant-scoped inspection. |
| `internal/orchestration` | Durable terminal event processing, dependency eligibility and activation, branch failure and workflow finalization. |
| `internal/tenant` and `internal/authentication` | Tenant identity and current tenant/operator credentials. |
| `internal/execution` | Worker capabilities, named claims, fenced attempt ownership, outcome validation, retry and recovery, checkpointing, suspensions and attempt history. |
| `internal/dispatch` | Outbox reservation, confirmed notification publication and reconnect orchestration. |
| `internal/httpserver` | Shared HTTP routing and operational endpoints. Feature handlers authenticate, validate, map DTOs and call domain services. |

Domain services use interfaces owned by their callers or the capability that
defines the contract. Capability-private PostgreSQL adapters own GORM models,
queries, and transaction demarcation. The dispatch service uses a provider-neutral
publishing interface. Its RabbitMQ adapter and the SDK reuse the AMQP
connection and tenant topology code. The executable composes services through
their factories and joins processors before closing PostgreSQL.

## Admission and tenant ownership

A tenant submits an explicit scope, name and version. The registry resolves the
version within that tenant or the system tenant. The input schema and base
policy come from that immutable version. Admission fingerprints canonical input
and explicit overrides before looking up a replay. New tasks get a complete
policy snapshot and an initial outbox record in one database transaction.
Admission and HTTP readiness depend on PostgreSQL. Broker readiness and
outbox backlog have separate metrics.

PostgreSQL enforces definition ownership through the task's
`(definition_owner_id, definition_version_id)` foreign key and a constraint
allowing the execution tenant or `system`. The system tenant cannot own
execution resources. Outbox and attempt foreign keys carry the execution tenant
and task identity. The deferred current-dispatch constraint requires that the
associated outbox entry belongs to the same tenant and task at commit.

## Execution and recovery

The publisher reserves one committed outbox row, declares that tenant's version
queue lazily, and publishes a persistent notification with mandatory routing
and publisher confirms. It marks publication using the reservation token and
tenant. The notification carries identities. A successful named claim is the
source of handler input and ownership.

The execution adapter locks the tenant's task row before reading PostgreSQL
time and resolving a claim, heartbeat, completion or recovery. It commits the
attempt and task transition together. An attempt gets a monotonic fencing token,
a renewable lease and an absolute deadline. Retryable outcomes set durable
eligibility. Activating a retry atomically creates a new dispatch. A terminal
task retains its final outcome. A previously committed completion can be
replayed with the same outcome, including after heartbeat rejection.

Shared sweepers discover bounded sets of candidate rows across tenants and run
each transition using persisted tenant identity. Reconciliation reissues the
same current dispatch after its cooldown if PostgreSQL still shows it as
unclaimed. At-least-once delivery can produce duplicate notifications and
repeated physical execution after a crash. External effects require consumer
idempotency or fencing. [Execution lifecycle ADR](decisions/0015-durable-execution-lifecycle.md)

## Worker trust and messaging

A worker instance authenticates as one tenant. Registration resolves exact
capabilities and returns the authoritative queue and contract hash for each.
The SDK can pin expected hashes and does so for the SHA-256 standard-library
handler. Heartbeat and completion use tenant identity, worker ID, attempt ID,
and fencing token. API key rotation or revocation applies at the next request.

RabbitMQ workers use credentials scoped to the same tenant on a shared virtual
host. Global definitions share a contract across tenants and each tenant gets its
own ready queue, dead-letter exchange and quarantine. Publisher and worker can
declare compatible topology in either startup order. [Phase 2 ADR](decisions/0021-tenant-standalone-execution.md)

## Workflow definition registration

Workflow registration resolves exact task versions through the task definition
service. It validates DAG structure, schema declarations, ancestry and
mappings before writing. An atomic transaction allocates the version and
stores the graph. The logical definition row serializes registrations for the
same name. Tenant and version foreign keys constrain nodes and edges. The
workflow definition registry has no dependency on execution or RabbitMQ.
[Workflow definition ADR](decisions/0022-workflow-definition-management.md)

## Durable task interactions

Checkpointing uses the same task lock and ownership tuple as the execution
lifecycle. The task's revision serializes writes from the same owner.
Suspending persists a snapshot and ends the attempt in one transaction.
Resume commits the external input and a fresh outbox obligation. The worker
can spend its concurrency on other tasks while the task waits.

Attempt count determines fencing. Execution failures and suspensions have
separate counters. The shared lifecycle maintenance scans due suspensions
by expiry and takes the task lock before ending one. Resume and termination
share that lock and PostgreSQL time. Interaction history remains accessible
to the execution tenant through bounded inspection APIs.
[Task interaction ADR](decisions/0023-durable-task-suspension.md)

## Workflow run admission and orchestration

Workflow admission reuses the definition validator, mapping resolver and task
policy model. Its PostgreSQL adapter owns the transaction for the run, nodes,
edges, tasks and root dispatch obligations. Run, node and task IDs are distinct.
Node inspection joins the authoritative task state, and task inspection can
navigate back to the enclosing run.

PostgreSQL inserts one terminal event for each terminal workflow task in the
transaction that writes its outcome. It uses a key-share lock on the node
reference. Task lifecycle transactions can finish while the workflow run is
locked. RabbitMQ continues to publish ready task notifications through the
outbox. PostgreSQL retains pending orchestration events.

The orchestration processor polls PostgreSQL across tenants, then processes
each discovered event in its own transaction. It takes the run row's
`FOR NO KEY UPDATE SKIP LOCKED` lock, revalidates the exact event and checks
the task states. Successful predecessors can unlock blocked successors. A
failed or skipped predecessor leads to transitive skipping of blocked
descendants. The processor locks affected tasks in ID order, writes new
outbox records, finalizes eligible runs and acknowledges the source event
within the same transaction.

A run remains running while any node is blocked, queued, running, waiting to
retry or suspended. After all nodes become terminal it either fails or maps
and validates its final result. Task completion and the corresponding run
transition are eventually consistent. Failed event transactions retain their
obligation and retry with durable backoff.
[Workflow admission ADR](decisions/0024-workflow-run-admission.md), [Orchestration ADR](decisions/0025-durable-workflow-orchestration.md)
