# Architecture boundaries

El Capitan is an independently deployed Go service. Its public surfaces are
authenticated HTTP, the versioned worker protocol, and the Go and TypeScript
client and worker SDKs. Consumers own task handlers and the idempotency of
their external effects.

```mermaid
flowchart LR
    Client[Go or TypeScript SDK client] --> API[Authenticated HTTP]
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
    Lifecycle[Execution lifecycle] --> DB
    Orchestration[Workflow orchestration processor] --> DB
    API --> Schedules[Schedule management]
    Schedules --> DB
    Scheduler[Workflow scheduler] --> Runs
    Scheduler --> DB
    DB --> Publisher[Dispatch publisher]
    Publisher --> Broker[RabbitMQ]
    Broker --> Worker[Consumer worker SDK]
    Worker --> API
```

## SDK modules and protocol ownership

The root Go module builds the server. The Go client and worker live in the
independent `sdk/go` module. The SDK uses private AMQP connectivity,
identity and JSON handling. The server keeps its own HTTP transport mappings,
broker adapter and durable execution state.

The language-independent contracts live under `api/`. OpenAPI describes
authenticated HTTP operations, JSON Schema describes AMQP notifications and
topology, and the worker protocol documents ownership, acknowledgements and
replay. Generation produces private Go wire models, constants and public response
checks. TypeScript uses handwritten protocol code verified against the same
canonical specifications. Server integration tests resolve the public SDK through `go.work`.
[ADR 0026](decisions/0026-sdk-modules-and-protocol.md)

In Go, the public client and worker client use the same HTTP infrastructure
for connection setup, authentication and bounded response reads. The public
client encodes its own request values and validates successful response
shapes before decoding. The worker registers exact task versions at startup
and opens a RabbitMQ subscription session. Reconnect replaces the session
while each subscription's execution slots continue to handle live assignments.
Intake, execution and attempt contexts govern different lifetimes, so normal
shutdown stops claims before draining assignments. The [Go SDK guide](../sdk/go/README.md#worker-lifecycle)
describes how lease loss and authentication rejection affect the drain.

The TypeScript composition root creates six capability clients. Each method
defines its route and prepares the request within the public operation budget.
`PublicApiClient` sends and retries through the shared single-attempt Fetch
transport, then uses capability-specific response decoding. The SDK owns safe
encoding, byte and depth limits and exact numeric conversion. The engine owns
the business rules. [ADR 0027](decisions/0027-public-clients-and-http-retries.md)

The TypeScript worker composes a private AMQP adapter, an execution pool for
each subscription and assignment-owned HTTP services. In both SDKs a valid
delivery flows through its subscription's pool to a durable claim, handler
execution, outcome persistence and an acknowledgement on the original channel.
Prefetch matches the pool size, so RabbitMQ holds work that no slot can run.
[Worker delivery capacity](decisions/0035-late-acknowledgement-and-subscription-capacity.md) `WorkerApiClient` exposes explicit typed
methods and owns ownership-aware retries over the same Fetch transport.
Broker disconnects end subscription sessions. Valid assignments continue over HTTP with independent
ownership signals. Checkpoints serialize at the attempt boundary. Completion
and suspension retain their exact request when a concurrent heartbeat
reports that their original commit ended the attempt.
[TypeScript worker architecture](decisions/0028-typescript-worker-execution.md)

## Capability ownership

| Capability | Responsibility |
| --- | --- |
| `internal/task` | Canonical submission identity, input validation, admission policy, and task inspection. |
| `internal/taskdefinition` | Tenant-private and system-owned immutable contracts, registry replay and exact version resolution. Also the mutable display name of a definition. |
| `internal/workflowdefinition` | Tenant-private immutable DAGs, pinned task contracts, structural validation and pure mapping resolution. Also the mutable display name of a definition. |
| `internal/displayname` | The text rule for display names and their part in a registration fingerprint. |
| `internal/workflowrun` | Exact-version and inline admission, immutable runtime snapshots, eager graph persistence and tenant-scoped inspection. |
| `internal/orchestration` | Durable terminal event processing, dependency eligibility and activation, branch failure and workflow finalization. |
| `internal/schedule` | Tenant-scoped cron, fixed-delay and one-time schedules, durable due times, atomic scheduled admission and completion reconciliation. |
| `internal/tenant` and `internal/authentication` | Tenant identity and status, and current tenant/operator credentials. `internal/tenant/admission` checks the status inside an admitting transaction. |
| `internal/provisioning` | Resumable tenant creation and broker credential rotation across PostgreSQL and the RabbitMQ Management API. Stores the issued broker password encrypted and returns it to API keys with that right. |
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

Admission also locks the tenant row and requires the `active` status. A
suspension waits for admissions that already hold the lock, and later ones see
it. Execution, recovery and orchestration do not check the status, so accepted
work finishes. [ADR 0036](decisions/0036-tenant-provisioning.md)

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

An optional task deadline starts on first eligibility and caps every attempt.
Recovery scans overall deadlines for queued and retrying tasks. Durable
suspension pauses the budget until resume. [ADR 0032](decisions/0032-task-timeout.md)

The server starts and joins four services under a shared context. The dispatch
publisher, workflow orchestration and workflow scheduler run alongside the
execution lifecycle service. The lifecycle service starts and joins four independent loops for
recovery, retry activation, dispatch reconciliation and suspension expiry.
Each loop scans immediately at startup and waits its configured interval after
each scan. It discovers a bounded set of candidates across tenants and rechecks
each task under lock using its persisted tenant identity.
[ADR 0033](decisions/0033-execution-lifecycle-loops.md)

Reconciliation reissues the same current dispatch after its cooldown if PostgreSQL still shows it as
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
host, which the engine provisions through the RabbitMQ Management API with a
separate identity. A tenant API key with `can_read_broker_credentials` can read them,
as [ADR 0039](decisions/0039-tenant-broker-credential-retrieval.md) describes. Global definitions share a contract across tenants and each tenant gets its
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

The logical rows of both registries also hold an optional display name. It is outside the
content hash and can change without a version.
[Display name ADR](decisions/0041-definition-display-names.md)

## Durable task interactions

Checkpointing uses the same task lock and ownership tuple as the execution
lifecycle. The task's revision serializes writes from the same owner.
Suspending persists a snapshot and ends the attempt in one transaction.
Resume commits the external input and a fresh outbox obligation. The worker
can spend its concurrency on other tasks while the task waits.

Attempt count determines fencing. Execution failures and suspensions have
separate counters. The suspension expiry loop scans due suspensions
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

## Workflow scheduling

A schedule is durable state that decides when a workflow run is created. The
scheduler prepares the run through workflow admission, then locks the schedule
and commits the run with the next due time in one transaction. The resulting
run follows the ordinary dispatch and orchestration path. A one-time schedule has
no next due time and becomes `completed` in that transaction.

One loop triggers due schedules and expires ended ones. The other finds
interval schedules whose last run finished and sets the next due time from the
run's `finished_at`. Both poll PostgreSQL in every replica and coordinate
through row locks. Orchestration has no dependency on schedules.
[Workflow scheduling ADR](decisions/0034-workflow-scheduling.md),
[One-time schedules ADR](decisions/0042-one-time-schedules.md)
