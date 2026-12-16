# Workflow Engine — Project Plan

Historical D0.1 and D0.2 planning record. See the [current roadmap](plan.md).


## Goal

Build an independently deployed durable execution service in Go with a Go worker SDK, starting with durable background execution. A client should be able to submit background work, inspect its outcome and trust that accepted work can recover after a worker crash. The current execution resource is a tenant-owned standalone task. Multi-task workflow orchestration follows it.

This is an independent project. Other projects may use it through released public contracts, but its development, operation and publication must stand on their own. Consumer-specific workflows and handlers belong to their consumers.

This document describes milestone scope, not a claim of implemented guarantees. Phase status and verification evidence live in [implementation phases](implementation.md). Engineering conventions live in [AGENTS.md](../AGENTS.md).

## D0.1 decisions and proposals

This section and the D0.1 contract below record the original milestone. For current admission, execution and upgrade behavior, see [D0.2 Phase 2](#d02-phases) and [ADR 0021](decisions/0021-tenant-standalone-execution.md).

| Area | Status | Position |
| --- | --- | --- |
| Language | Decided | Go for the engine. |
| Module and toolchain | Decided | `github.com/vsinghania/workflow-engine`; minimum Go 1.27.0, initially supported on the Go 1.27 release line. See [ADR 0001](decisions/0001-module-and-toolchain.md). |
| Engine ownership | Decided | Build a bounded custom engine. |
| Project independence | Decided | Own repository, contracts, schema, tests, documentation and releases. |
| Product form | Decided | Independently deployed service with a Go worker SDK. An embedded engine library is outside the initial scope. See [ADR 0002](decisions/0002-service-and-consumer-boundary.md). |
| Consumer boundary | Decided | Applications submit and inspect work through the service API; consumer-owned workers use the SDK and worker protocol, never engine tables. |
| Initial deployment audience | Decided | Local, trusted setup with one consuming application and multiple worker processes. Authentication, caller isolation and shared deployment are outside D0.1. |
| Execution policy control | Decided | Per-task-type retries and attempt timeouts, with service defaults and operator-enforced limits; no per-job overrides initially. |
| Starting milestone | Planned | D0.1: distributed job processing with one task per job. |
| Persistence | Decided | PostgreSQL 18 as the authoritative execution store; GORM confined to its adapter and explicit versioned migrations. See [ADR 0003](decisions/0003-persistence-and-dispatch.md). |
| Initial dispatch | Decided | RabbitMQ task-ready delivery backed by a transactional outbox. SDKs claim named dispatches through the service; workers do not poll for available tasks. |
| Execution architecture | Proposed | Persisted state transitions; no deterministic code replay initially. |
| Public contracts | Decided | Submission/inspection API, versioned worker communication contract and Go handler/worker SDK in D0.1. |
| Initial client transport | Decided | HTTP/JSON for submission, inspection and worker ownership operations; AMQP delivery through the SDK. A startup JSON catalog supplies task schemas and execution policies. |
| Later interoperability | Planned | Additional language SDKs use the worker contract introduced in D0.1; a minimal Python example is the proposed first addition. |
| Brokers | Decided | One RabbitMQ 4.4 connection/namespace per deployment, engine-owned topology and SDK-managed consumption. Known broker outages reject new submissions and fail readiness. |
| Libraries and versions | Decided for phases 1–2 | GORM, its PostgreSQL driver, golang-migrate, JSON Schema validation, amqp091-go and Prometheus client_golang are pinned in go.mod. |

Persistence, transport and catalog choices are adopted in [ADR 0003](decisions/0003-persistence-and-dispatch.md). Phase 2 admission is defined by [ADR 0004](decisions/0004-durable-admission.md) and the [OpenAPI contract](../api/openapi.json). The [worker protocol](../api/worker-v1.md) and [ADR 0013](decisions/0013-worker-dispatch-and-ownership.md) define Phase 3 dispatch and ownership.

## Product and consumer responsibilities

The product promise is: consumers supply the work; the service manages its durable execution. The service is the product, and the SDK connects consumer-owned workers to it. Supporting embedded and standalone engine runtimes as equal products is outside the initial scope.

| Owner | Responsibilities |
| --- | --- |
| Service | Persist accepted jobs, outcomes and history; dispatch to compatible workers; track ownership; schedule retries; enforce attempt limits and deadlines; recover abandoned work; expose authoritative status and telemetry. |
| Worker SDK | Handle worker communication, heartbeats, handler invocation, cancellation signalling and result reporting. Retry scheduling and authoritative state remain in the service. |
| Consumer | Define task implementations and versioned inputs/outputs; decide what work to submit; deploy and size workers; manage external credentials; make external effects safe to repeat; configure per-task-type execution policies within service limits. |

The public surfaces are the submission/inspection API, versioned worker protocol and Go handler/worker SDK. Persistence is private to the service. Consumers do not implement heartbeats or ownership checks, commit results directly, or access engine tables. Service-side dispatch selects work compatible with the worker's registered task types from the first release; full cross-language capability discovery can evolve later.

Submission deduplication, authoritative result commitment and external-effect idempotency are separate guarantees. The engine does not make arbitrary external effects exactly once. Attempt timeouts end execution authority and signal cancellation; they cannot forcibly terminate arbitrary Go handler code.

## Independence and publication

- Own all execution data and migrations. Consumers use the service APIs and worker SDK; they do not read engine tables or import internal packages.
- Keep jobs, task types, versioned payloads and caller references generic. Do not import a consumer's identity model or business entities.
- Consumers supply task handlers through documented extension points. The engine does not import consumer implementations or call product APIs as part of its core execution logic.
- Keep API specifications, schemas, SDKs and examples in this repository initially. Consumers pin published versions; routine development does not depend on sibling checkouts or local path replacements.
- Publish releases independently, with the project's own CI, versioning, release notes and configuration. Document compatibility and migrations; avoid changes requiring consumers to release simultaneously.
- Provide a standalone quickstart and generic consumer example. Any combined environment belongs to the consuming project and uses published packages or images.
- Keep atomic state changes inside the engine's boundary. External effects require explicit idempotency and reconciliation contracts.

The module import path and Go baseline are recorded in [ADR 0001](decisions/0001-module-and-toolchain.md). Distribution artifacts and release automation remain to be chosen. No other project needs to exist for this plan to be implemented or demonstrated.

## Incremental roadmap

Only D0.1 is the initial implementation scope. Durable multi-task workflows are the intended destination after jobs; the sequencing of additional language SDKs and workflows can be reassessed after that demo. Scheduling, events, controls, artifacts and an operator UI remain future candidates rather than commitments. None is a prerequisite for publishing a useful job processor.

| Milestone | Capability | Demonstrable outcome |
| --- | --- | --- |
| D0.1 — Distributed Job Processor | Durable single-task jobs, submission/inspection API, versioned worker protocol, Go SDK, RabbitMQ dispatch/outbox, per-task-type execution policies, attempts, leases, fencing, retries, timeouts, recovery and telemetry. | Submit and inspect a job; run two consumer-owned Go workers through the service and broker; kill an owner; recover it; reject a stale result. |
| D0.2 — Dynamic Definitions and Durable DAGs | Dynamic task registry, standalone task admission, versioned workflow definitions and durable DAG execution. | Register contracts at runtime, pin exact versions, and verify sequential, fan-out and fan-in work across restart. |
| D0.3 — Cross-language SDKs | Independent Go SDK and canonical protocol, followed by a TypeScript client and worker. | Go and TypeScript consumers use the same wire contracts and execution guarantees. |
| Later — Scheduling and Events | Persisted delayed/recurring starts, deduplicated triggers and external publication when needed. | Restart across a due time with a documented missed-run policy; duplicate triggers do not duplicate a logical job. |
| D0.5 — Controls and Artifacts | Cooperative cancellation, approval waits/signals, explicit reruns and artifact references. | Defined cancellation/completion races, durable waits, rejected stale signals and output provenance. |
| D0.6 — Operational Interface | Job/run inspection, attempts, failures, artifacts and supported operator actions. | A generic end-to-end demo exposes progress, recovery and supported controls. |

These are capability slices within a cohesive engine, not a service or repository per feature. Add a broker, object store or UI only when the selected milestone needs it. Reuse the engine from unrelated projects without adopting their roadmaps here.

## D0.1: first usable increment

### Outcome and boundaries

A standalone local client submits a deterministic task to the service, retrieves status/result and inspects attempt history. Two independent, consumer-owned Go worker processes share the workload through the SDK and worker protocol. Killing one worker demonstrates durable recovery without editing database records.

Included:

- One job owns one task. Store small inputs/results as bounded JSON; keep job, task and attempt responsibilities distinct without creating placeholder workflow definitions.
- Durable HTTP/JSON submission and inspection, including submission idempotency.
- Transactional outbox publication, confirmed RabbitMQ delivery, bounded SDK consumption and duplicate/obsolete notification handling. One broker is configured per engine deployment.
- A versioned worker communication contract covering compatible claims, heartbeat renewal, result/error reporting and ownership rejection, plus a public Go handler/worker SDK. Workers communicate with the service and do not connect to the execution store.
- A generic external consumer example supplies a handler without modifying engine internals. The SDK handles the protocol and handler lifecycle.
- A deterministic example task such as `demo.sum.v1`, accepting a bounded integer array and returning its sum. Validate size, types and overflow.
- Bounded worker concurrency, atomic claims, durable attempts, monotonic fencing, leases, absolute attempt deadlines and recovery.
- Persisted retry eligibility, bounded attempts and classified failures. Consumers configure retries and attempt timeouts per registered task type; the service supplies defaults and enforces operator limits.
- Structured logs, basic metrics and correlation across asynchronous execution.
- Migrations, local setup, configuration documentation, CI checks and a repeatable demo.

Deferred: DAGs, cross-language execution, additional broker implementations, recurring schedules, external event publication, approvals, cancellation and manual retry APIs, object storage, dashboards, production multi-tenancy and Kubernetes. The example accepts registered task inputs, not arbitrary code or shell commands. Task handlers can still receive cancellation through their Go context for timeout, ownership loss and shutdown.

This first slice targets a local, trusted setup with one consuming application and multiple worker processes. Authentication, authorization and caller isolation are outside D0.1 and must be designed before shared deployment. An embedded engine mode, arbitrary uploaded code, forced termination of Go handlers and per-job policy overrides are outside the initial scope.

### Proposed runtime layout

```text
Standalone client ----------> Execution service ------> PostgreSQL
                              ^       |                (state + outbox)
                              |       v
                              |    RabbitMQ
                              |       |
                              |       v
                        HTTP claims / SDK delivery
                                      |
                              Consumer-owned Go workers
                                      |
                              Registered handlers
```

The service owns submission/inspection, worker communication and all persistence access. Consumer-owned worker commands assemble the SDK with their handlers; they receive no database connection settings. No separate scheduler service is proposed initially. Recovery belongs to the service and must remain safe with concurrent service instances or sweepers.

Consumers submit through the service API and implement handlers through the public Go SDK. Domain rules and use cases depend on small boundaries rather than transports, GORM or drivers. The persistence boundary guarantees atomic changes without exposing database transaction objects. Task definitions come from startup configuration; schemas are immutable per type and policy changes apply only to newly accepted work. Phase 3 defines named dispatch, claim, and completion messages. Phase 4 extends the ownership lifecycle.

### Worker contract and SDK scope

The first version must support worker identification and supported task types, capacity-bounded claims, ownership-bearing assignments, heartbeat renewal, result/error reporting and explicit stale-ownership rejection. The SDK invokes handlers with task/attempt identity and a cancellation-aware context, manages communication and exposes a bounded shutdown lifecycle. Consumer business logic does not implement those mechanics.

The SDK subscribes to task-type queues instead of periodically claiming available work. It acquires capacity, claims a named dispatch and acknowledges delivery after a durable claim or definitive obsolete response. Stable dispatch/request identities reconcile duplicate delivery and uncertain HTTP responses. The [worker protocol](../api/worker-v1.md) specifies the Phase 3 wire format, bounds and errors. Python support is deferred; the versioned worker contract is not.

### Client contract

Phase 2 introduced submission, job inspection, liveness, readiness and metrics.
Phase 3 adds attempt history and result or error fields.

| Operation | Behavior |
| --- | --- |
| `POST /v1/jobs` | Validate registered type and input; require `Idempotency-Key`; persist job and task atomically; return acceptance only after commit. New submissions return `202`. |
| `GET /v1/jobs/{id}` | Return durable status, attempt summary, result or sanitized terminal error, and timestamps; unknown IDs return `404`. |
| `GET /v1/jobs/{id}/attempts` | Return ordered attempts with worker, timings, outcome and sanitized errors. |
| `GET /healthz` | Report process health. |
| `GET /readyz` | Require database and broker readiness. Known broker outages reject new submissions with `503`; inspection, heartbeats and completion remain available against a healthy database. |

Example input: `{"type":"demo.sum.v1","input":{"numbers":[1,2,3]}}` with an idempotency key. Expected terminal result: `{"sum":6}`.

Repeated keys with the same canonical request return the same job ID, including during broker outages. A key reused with different content returns `409`. Protect concurrent submissions with a durable uniqueness constraint. Resolve lost acceptance responses by resubmitting the same key. An outage racing a committed acceptance leaves an accepted job and pending outbox obligation.

Before implementing submission, specify canonicalization, key scope and retention, duplicate-response status, body/result limits and validation errors in the API contract. A local application scope is enough initially; shared use requires authenticated caller scope without importing a product's organization model. No progress percentage is needed initially.

### Proposed persistence model

| Record | Responsibility and minimum information |
| --- | --- |
| Job | Submission identity/key, canonical request fingerprint, task type, derived status and lifecycle timestamps. |
| Task | Job reference, versioned type, input/result, state, attempt count/limit, next eligible time, current attempt/worker, fencing token, lease expiry and latest error. |
| Attempt | Task reference, attempt number, worker identity, fencing token, start/end times, absolute deadline and outcome/error. |

Use uniqueness constraints for submission keys, dispatch identities and attempt numbers per task. Add state constraints and indexes for eligible and expired work. Commit job/task/outbox creation together and related attempt/task/job transitions together. Definitions live in the immutable registry implemented in phase 1. Outbox delivery and repair are part of D0.1; a public event stream remains deferred.

### Lifecycle and ownership

```text
queued -> running -> succeeded
             |
             +-> retry_wait -> queued
             |
             +-> failed
```

An expired lease or attempt deadline ends the attempt and moves its task to `retry_wait`, or to `failed` when its attempt limit is exhausted. A failed attempt does not fail the job while a retry remains eligible.

1. Accept: validate and atomically persist job, task and dispatch outbox record before acknowledging acceptance. A publisher sends the notification outside the transaction with mandatory routing and publisher confirms.
2. Claim: on SDK delivery, the service locks the named task, samples database time, checks the current dispatch identity and type, increases attempt and fencing token, and persists ownership with a renewable lease and fixed deadline. Duplicate messages must not create new attempts. `FOR UPDATE SKIP LOCKED` remains applicable to bounded background batches rather than worker polling.
3. Execute: the worker SDK invokes the consumer's handler outside the service transaction with a cancellation-aware context and stable logical task identity. Do not claim beyond available worker capacity.
4. Renew: require matching task/attempt/token, running state, an unexpired lease and an unexpired absolute deadline. Use authoritative database time; lease renewal cannot extend beyond the deadline.
5. Finalize: conditionally commit the result or classified failure only while ownership and deadline remain valid. Update attempt, task and derived job state atomically. Explicitly reject stale results.
6. Retry: persist a failed attempt and its next eligible time using bounded exponential backoff with jitter. When due, create a new dispatch record atomically. Permanent failures and exhausted attempts become terminal.
7. Recover: service-owned recovery atomically closes expired running attempts and schedules retries or terminal failure. Concurrent sweepers and completion must resolve to one authoritative transition.

Count every claimed attempt, including those lost to a crash. Never reuse an earlier fencing token or revive a terminal task. A surviving worker process can physically keep running after losing ownership; fencing protects engine state, while external effects need their own idempotency contract.

Processing is at least once with bounded attempts. This guarantees neither eventual success nor exactly-once external effects. Accepted work survives process restarts only while committed database data is retained; database loss and disaster recovery require separate operational guarantees.

### Retry policy, configuration and shutdown

Keep lease duration, heartbeat interval, absolute attempt timeout, total attempt limit, retry backoff/cap, service scan/recovery intervals, concurrency and payload limits configurable. Validate configuration at startup, including positive durations, bounded counts and heartbeat timing relative to the lease. There is no SDK available-work polling interval.

Consumers configure retry policy and absolute attempt timeout per registered task type. The service applies defaults for omitted settings and validates policies against operator-enforced limits. Per-job overrides are outside D0.1. Lease/recovery configuration belongs to the service; consumers deploy and size their workers through SDK configuration.

The defaults are a 30-second lease, 10-second heartbeat, 2-minute attempt timeout, 3 total attempts and a 1-second retry base capped at 30 seconds with full jitter. The service reconciles confirmed, unclaimed dispatches after a configurable stale window. See [ADR 0015](decisions/0015-durable-execution-lifecycle.md).

Document how handlers report transient and permanent failures and how unclassified failures are treated. Ownership loss is not an ordinary handler failure: cancel work cooperatively and leave authoritative recovery to the service. Handle unexpected handler panics at the worker ownership boundary with a documented outcome.

The SDK signals cancellation on timeout, ownership loss and shutdown. Cancellation does not forcibly stop a Go handler, and losing ownership does not prove the handler has exited. Document capacity accounting for handlers that continue running; engine fencing protects authoritative state, while consumers must protect external effects against repetition.

On shutdown, stop taking new work, allow a bounded drain while maintaining valid leases, then cancel remaining handler contexts. Do not report unfinished work as successful. Work without a valid committed completion remains recoverable after expiry. Define the drain limit and API shutdown behavior in configuration/run documentation.

### Observability

Persist enough submission trace/correlation context to connect requests with later attempts. Logs include `job_id`, `task_id`, `attempt_id`, `worker_id`, fencing token and trace/correlation ID where available. Record acceptance, claim, retry, expiry, completion and stale-update rejection without routine payload logging.

Measure accepted/completed/failed jobs, retries, recovered leases, stale updates, queue wait and execution duration. Keep unique identifiers out of metric labels. A dashboard and full tracing backend are unnecessary for the initial demo.

### Implementation sequence

Follow the reviewable [implementation phases](implementation.md): foundation, admission, dispatch/SDK, durable lifecycle, and release verification. Each phase has its own exit evidence. Architecture and readability are reviewed alongside behavior, and capability dependency direction is tested. Organize code by domain and cohesive capability, with adapter separation where needed; see [ADR 0005](decisions/0005-capability-first-organization.md). Do not introduce future layers or generic repositories ahead of their consuming use cases.

Each step should leave a demonstrable increment; it need not create a separate service or publication.

### Acceptance checklist

Phase-level verification is recorded in [implementation.md](implementation.md). For D0.1 completion, record each criterion as passed, failed or unverified, with commands and evidence. Use real PostgreSQL for database locking, uniqueness and recovery checks.

| ID | Scenario | Required observation |
| --- | --- | --- |
| A1 | Follow setup on a fresh local database. | Migrations, service and two SDK-based workers start from documented commands in a local trusted setup; health/readiness behave as specified. Only the service requires database access. No destructive reset of existing data is required. |
| A2 | Submit the example and invalid inputs. | `[1,2,3]` reaches success with `sum=6` and one completed attempt; invalid input creates no runnable work. |
| A3 | Submit duplicate keys concurrently and then change content. | Same canonical request yields one job/task and ID; conflicting content returns `409`. |
| A4 | Process a batch across two workers. | Capacity limits hold; no attempt has two currently valid owners. Fair distribution is not assumed. |
| A5 | Fail transiently and later succeed. | Attempts/errors persist; retries respect eligibility and survive restart. |
| A6 | Fail permanently and exhaust retries separately. | Permanent failure stops immediately; exhaustion counts all claimed attempts, including crashes, and exposes a terminal error. |
| A7 | Kill an owner after claim commit. | The service records expiry and schedules recovery; another/restarted worker receives the retry through the SDK without manual database edits. |
| A8 | Resume an old owner after expiry and a new attempt. | Its heartbeat and result are rejected; the new attempt stays authoritative. |
| A9 | Race completion/recovery and run two sweepers. | One authoritative transition wins; no duplicate attempt numbers, contradictory terminal states or revived tasks appear. |
| A10 | Restart API, workers and database using retained storage after acceptance and during retry wait. | Jobs, attempt history and eligibility survive; successful tasks are not automatically rerun. |
| A11 | Heartbeat past an absolute attempt deadline. | Renewal cannot extend authority indefinitely; late completion is rejected and recovery applies the retry/terminal policy. |
| A12 | Inspect success, retry and recovered failure. | API history and correlated telemetry explain transitions without exposing secrets or full payloads. |
| A13 | Build, test and run this repository alone. | Only documented engine dependencies are needed; no sibling project, product configuration or shared schema is required. |
| A14 | Use an unrelated external Go consumer and separate submission client. | The consumer registers a generic handler through the public SDK; its workers claim, renew and report outcomes through the service protocol. The client submits/inspects through the public API. Both use a pinned release or candidate under test without internal imports, database connections, table access or sibling path replacements. |
| A15 | Shut down with active work. | New claims stop; drain is bounded; unfinished work remains recoverable and expired owners cannot commit results. |
| A16 | Run workers with different registered task types. | Workers receive only supported work; unsupported types do not consume attempts on incompatible workers. |
| A17 | Configure different retry/timeout policies for two task types. | Service defaults apply when omitted; valid per-type policies govern execution; policies outside operator limits are rejected clearly. |
| A18 | Cancel a handler through SDK timeout or ownership loss. | The handler receives cancellation; a handler that continues running cannot commit after authority expires, and worker capacity accounts for it until it exits. |
| A19 | Crash around publication and publisher confirmation. | Committed outbox records survive; replay may duplicate notifications but cannot strand accepted work. |
| A20 | Duplicate, obsolete or malformed broker delivery. | Only one attempt is created per dispatch; obsolete messages are acknowledged and malformed/exhausted messages are quarantined and observable. |
| A21 | Lose RabbitMQ during admission. | Known outages reject new submissions with `503`; existing keys resolve; committed jobs remain recoverable after the broker returns. |
| A22 | Restart RabbitMQ and workers with retained storage. | Delivery, reconnect and reconciliation resume without deleting or resetting authoritative state. |
| A23 | Leave many workers idle. | SDKs issue no periodic available-work claims; indexed background scans remain service-owned and bounded. |

Unit tests cover domain decisions, input/configuration validation and error classification. Integration tests cover durable transitions and uniqueness; concurrency checks run with the race detector. Use controlled handlers and synchronization for failures and ownership races. The demo supplements tests and does not establish production readiness, throughput or database failover guarantees.

### D0.1 completion and publication

Deliver working service code, migrations, submission/inspection API, versioned worker contract, Go handler/worker SDK, a generic external consumer example, configuration reference, local quickstart, failure-demo commands and an acceptance report. CI must run documented unit/static checks and the selected backend's integration suite.

Before publishing, verify installation/consumption of the candidate artifact outside the engine source tree. Document supported versions, API/module versioning, database upgrade behavior and known limitations. Keep credentials and local connection settings out of release artifacts. Release notes distinguish supported behavior from future roadmap items.

Publishing a useful development release does not imply production readiness. Identify incomplete criteria explicitly; do not mark the milestone complete while required criteria remain failed or unverified.

## D0.2 phases

| Phase | Status | Scope |
| --- | --- | --- |
| 1A — Foundation | Implemented | PostgreSQL-backed logical task names and immutable versions, idempotent registration, bounded discovery, exact retrieval, and the Go management client. The original job execution path continues during this phase. |
| 1B — Multi-tenancy foundation | Implemented | Flat tenants, tenant-scoped registry, separate tenant/operator API keys, administration and an explicitly installed global capability. Legacy execution becomes development-only. |
| 2 — Standalone task execution | Implemented | Authenticate standalone task and worker operations, pin exact versions, snapshot policy, isolate tenant execution and queues, and consolidate the development schema. See [verification](implementation.md#d02-phase-2--tenant-aware-standalone-task-execution). |
| 3A — Workflow definition management | Implemented | Tenant-private versioned DAGs, pinned task definitions, explicit policy overrides and declarative JSON mappings. [ADR 0022](decisions/0022-workflow-definition-management.md) |
| 3B — Durable task suspension | Implemented | Fenced checkpoints, worker suspension outcomes, exact external resumption, acknowledgement, history, expiration and termination. [ADR 0023](decisions/0023-durable-task-suspension.md) |
| 4 — Workflow run admission | Implemented | Submit exact registered or inline workflows, snapshot the entire DAG, dispatch valid roots and persist terminal task events. [ADR 0024](decisions/0024-workflow-run-admission.md) [Verification](implementation.md#d02-phase-4--workflow-run-admission) |
| 5 — Workflow orchestration | Implemented | Process durable terminal events, resolve dependent inputs, propagate branch failures, and finalize workflow runs. [ADR 0025](decisions/0025-durable-workflow-orchestration.md) [Verification](implementation.md#d02-phase-5--durable-workflow-orchestration) |
| 6 — Integration and reliability verification | Verification complete locally | Cross-capability workflows, process and infrastructure faults, transaction rollback, independent Go consumer and local baseline. [Evidence](reliability.md) |
| Workflow composition | Deferred | A future node kind will reference an exact child workflow version and own its runtime lifecycle. Phase 4 supports task-kind nodes. |

[ADR 0016](decisions/0016-dynamic-task-definitions.md) records the registry and
workflow composition decisions. [Implementation evidence](implementation.md#d02-phase-1--dynamic-task-definitions)
tracks Phase 1 verification.

### Tenancy requirements for subsequent phases

Phase 2 assigns execution ownership to standalone tasks, attempts and dispatch
records. Admission pins a private definition from the execution tenant, or a
global definition from the system tenant. Model the execution owner and
definition owner explicitly and enforce the permitted references in PostgreSQL.
Workers belong to one tenant and authenticate with its API key. Claims,
heartbeats and completion check that ownership. A shared RabbitMQ virtual host
uses tenant-specific queues, broker permissions and separately managed broker
credentials. Provisioning remains independently retryable. Global capabilities
execute through the consuming tenant’s workers and queues. Shared background
processors discover work across tenants and process each resource in its
`TenantContext`. Phase 2 removes legacy execution and consolidates migrations.

Phases 3–5 keep workflow definitions tenant-private. Workflow runs, runtime
nodes and orchestration events carry tenant ownership. Dependency edges stay
within the same tenant and run. A node may reference a private or global task
definition. Child workflows inherit the parent’s tenant. Definition and
submission idempotency are tenant-scoped.

Resource quotas, fair scheduling, billing, RLS, RBAC and OAuth remain
deferred. [Phase 1B ownership decisions](decisions/0017-tenant-ownership.md)

### D0.2 Phase 6 fault-injection follow-up

The suspension and resume lost-response scenarios and RabbitMQ restart during
resume passed on retained test infrastructure. The [reliability matrix](reliability.md#process-fault-injection)
records their synchronization points, results and test limits.

## D0.3 SDK phases

| Phase | Scope |
| --- | --- |
| 1 — Go SDK extraction and protocol foundation | Extract the Go module, preserve behavior, establish OpenAPI and AMQP generation, and verify Go consumers against the integrated D0.2 Phase 6 baseline. |
| 2 — TypeScript client and HTTP reliability | Capability-based Node.js client, exact wire numbers, public Go and TypeScript HTTP retries, and mixed-SDK integration. [Decisions](decisions/0027-public-clients-and-http-retries.md) [Evidence](d03-phase2-evidence.md) |
| 3 — TypeScript worker | RabbitMQ consumption and worker lifecycle parity, including leases, checkpoints, suspension and shutdown. [Evidence](d03-phase3-evidence.md) |
| 4 — Interoperability certification | Expand the representative mixed-SDK coverage into an interoperability matrix and qualify both SDKs across supported configurations. |

The server, Go SDK and TypeScript SDK adopt synchronized semantic release
versions with independent distribution. Public release and branding decisions
are handled in D0.4. The comprehensive workflow fault-injection suite must
pass as a release gate in D0.4. [SDK architecture decisions](decisions/0026-sdk-modules-and-protocol.md)

## Open architecture and later decisions

- Remaining D0.1 release work covers packaging and final observability and acceptance verification. ADR 0003 records persistence, catalog and dispatch. ADR 0015 records the durable execution lifecycle.
- D0.2 child workflow lifecycle and composition.
- Cross-language SDK packaging and worker compatibility testing. Extend
  capability negotiation where consumer use cases require it.
- Scheduling: timezone/missed-run rules, trigger deduplication and external event contracts. Public event publication can build on the D0.1 outbox but requires stable public event IDs and consumer deduplication; notifications cannot be the only durable record of work.
- D0.5: cancellation/completion races, approval authorization, linked reruns and artifact storage/retention.
- D0.6: operator interface and deployment-specific access controls.

Revisit these decisions when a concrete engine use case needs them. Consumers may publish and evolve independently using supported versions of the engine.
