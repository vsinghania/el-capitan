# Workflow Engine — Project Plan

## Goal

Build an independently deployed durable execution service in Go with a Go worker SDK, starting with a distributed job processor. A client should be able to submit background work, inspect its outcome and trust that accepted work can recover after a worker crash. Multi-task workflow orchestration is the intended next capability after durable jobs.

This is an independent project. Other projects may use it through released public contracts, but its development, operation and publication must stand on their own. Consumer-specific workflows and handlers belong to their consumers.

This document describes planned work, not implemented capabilities or verified guarantees. Engineering conventions live in [AGENTS.md](../AGENTS.md).

## Decisions and proposals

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
| Persistence | Proposed | PostgreSQL as the authoritative execution store. |
| Initial dispatch | Proposed | Database polling with atomic claims and leases. |
| Execution architecture | Proposed | Persisted state transitions; no deterministic code replay initially. |
| Public contracts | Decided | Submission/inspection API, versioned worker communication contract and Go handler/worker SDK in D0.1. |
| Initial client transport | Proposed | HTTP with JSON for submission and inspection. Worker transport, wire formats and task-registration mechanics remain open. |
| Later interoperability | Planned | Additional language SDKs use the worker contract introduced in D0.1; a minimal Python example is the proposed first addition. |
| Brokers | Deferred | Introduce only for a demonstrated delivery or event-consumption need. |
| Libraries and versions | Partly decided | Go baseline recorded in ADR 0001; PostgreSQL versions, database/migration libraries and telemetry dependencies remain open. |

Record the first persistence and transport choices in an ADR before implementation relies on them. Include alternatives, tradeoffs and consequences. PostgreSQL polling is the recommended starting point; it is not yet an adopted architecture decision. API paths, schema sketches and defaults below are proposals until incorporated into the supported contracts.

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
| D0.1 — Distributed Job Processor | Durable single-task jobs, submission/inspection API, versioned worker protocol, Go SDK, compatible task dispatch, per-task-type execution policies, attempts, leases, fencing, retries, timeouts, recovery and telemetry. | Submit and inspect a job; run two consumer-owned Go workers through the service; kill an owner; recover it; reject a stale result. |
| D0.2 — Cross-language Workers | Additional language SDKs using the existing worker protocol, initially demonstrated with a minimal Python example; extend capability negotiation where needed. | Go and Python workers obey the same ownership rules without direct consumer access to engine tables. |
| D0.3 — Durable DAGs | Versioned definitions and runs, dependency validation and atomic readiness transitions. | Sequential, fan-out and fan-in work resumes after restart without an early join or duplicate logical scheduling. |
| D0.4 — Scheduling and Events | Persisted delayed/recurring starts, deduplicated triggers and external publication when needed. | Restart across a due time with a documented missed-run policy; duplicate triggers do not duplicate a logical job. |
| D0.5 — Controls and Artifacts | Cooperative cancellation, approval waits/signals, explicit reruns and artifact references. | Defined cancellation/completion races, durable waits, rejected stale signals and output provenance. |
| D0.6 — Operational Interface | Job/run inspection, attempts, failures, artifacts and supported operator actions. | A generic end-to-end demo exposes progress, recovery and supported controls. |

These are capability slices within a cohesive engine, not a service or repository per feature. Add a broker, object store or UI only when the selected milestone needs it. Reuse the engine from unrelated projects without adopting their roadmaps here.

## D0.1: first usable increment

### Outcome and boundaries

A standalone local client submits a deterministic task to the service, retrieves status/result and inspects attempt history. Two independent, consumer-owned Go worker processes share the workload through the SDK and worker protocol. Killing one worker demonstrates durable recovery without editing database records.

Included:

- One job owns one task. Store small inputs/results as bounded JSON; keep job, task and attempt responsibilities distinct without creating placeholder workflow definitions.
- Durable submission and inspection through a public service API, including submission idempotency; HTTP/JSON remains the proposed transport.
- A versioned worker communication contract covering compatible claims, heartbeat renewal, result/error reporting and ownership rejection, plus a public Go handler/worker SDK. Workers communicate with the service and do not connect to the execution store.
- A generic external consumer example supplies a handler without modifying engine internals. The SDK handles the protocol and handler lifecycle.
- A deterministic example task such as `demo.sum.v1`, accepting a bounded integer array and returning its sum. Validate size, types and overflow.
- Bounded worker concurrency, atomic claims, durable attempts, monotonic fencing, leases, absolute attempt deadlines and recovery.
- Persisted retry eligibility, bounded attempts and classified failures. Consumers configure retries and attempt timeouts per registered task type; the service supplies defaults and enforces operator limits.
- Structured logs, basic metrics and correlation across asynchronous execution.
- Migrations, local setup, configuration documentation, CI checks and a repeatable demo.

Deferred: DAGs, cross-language execution, brokers, recurring schedules, external event publication, approvals, cancellation and manual retry APIs, object storage, dashboards, production multi-tenancy and Kubernetes. The example accepts registered task inputs, not arbitrary code or shell commands. Task handlers can still receive cancellation through their Go context for timeout, ownership loss and shutdown.

This first slice targets a local, trusted setup with one consuming application and multiple worker processes. Authentication, authorization and caller isolation are outside D0.1 and must be designed before shared deployment. An embedded engine mode, arbitrary uploaded code, forced termination of Go handlers and per-job policy overrides are outside the initial scope.

### Proposed runtime layout

```text
Standalone client ----------> Execution service ------> PostgreSQL
                              ^
                              | versioned worker protocol
                              |
                      Consumer-owned Go workers
                              |
                         Worker SDK
                              |
                      Registered handlers
```

The service owns submission/inspection, worker communication and all persistence access. Consumer-owned worker commands assemble the SDK with their handlers; they receive no database connection settings. No separate scheduler service is proposed initially. Recovery belongs to the service and must remain safe with concurrent service instances or sweepers.

Consumers submit through the service API and implement handlers through the public Go SDK. Domain rules and use cases depend on small boundaries rather than transports or database drivers. The persistence boundary guarantees atomic changes without exposing database transaction objects to consumers or handlers. Service decomposition, worker transport, task-definition registration and submission validation mechanics will be resolved in the architecture review; this layout does not select them.

### Worker contract and SDK scope

The first version must support worker identification and supported task types, capacity-bounded claims, ownership-bearing assignments, heartbeat renewal, result/error reporting and explicit stale-ownership rejection. The SDK invokes handlers with task/attempt identity and a cancellation-aware context, manages communication and exposes a bounded shutdown lifecycle. Consumer business logic does not implement those mechanics.

Before implementing this contract, specify transport and versioning, registration and validation of task definitions, payload bounds, error semantics and reconciliation of uncertain claim/completion responses. Define how per-task-type policies reach the service and how policy changes affect already accepted jobs. Python support is deferred; a versioned worker contract is not.

### Proposed client contract

| Operation | Behavior |
| --- | --- |
| `POST /v1/jobs` | Validate registered type and input; require `Idempotency-Key`; persist job and task atomically; return acceptance only after commit. New submissions return `202`. |
| `GET /v1/jobs/{id}` | Return durable status, attempt summary, result or sanitized terminal error, and timestamps; unknown IDs return `404`. |
| `GET /v1/jobs/{id}/attempts` | Return ordered attempts with worker, timings, outcome and sanitized errors. |
| `GET /healthz` | Report process health. |
| `GET /readyz` | Report readiness to serve requests, including database availability. |

Example input: `{"type":"demo.sum.v1","input":{"numbers":[1,2,3]}}` with an idempotency key. Expected terminal result: `{"sum":6}`.

Repeated keys with the same canonical request return the same job ID. A key reused with different content returns `409`. Protect concurrent submissions with a durable uniqueness constraint. Resolve lost acceptance responses by resubmitting the same key.

Before implementing submission, specify canonicalization, key scope and retention, duplicate-response status, body/result limits and validation errors in the API contract. A local application scope is enough initially; shared use requires authenticated caller scope without importing a product's organization model. No progress percentage is needed initially.

### Proposed persistence model

| Record | Responsibility and minimum information |
| --- | --- |
| Job | Submission identity/key, canonical request fingerprint, task type, derived status and lifecycle timestamps. |
| Task | Job reference, versioned type, input/result, state, attempt count/limit, next eligible time, current attempt/worker, fencing token, lease expiry and latest error. |
| Attempt | Task reference, attempt number, worker identity, fencing token, start/end times, absolute deadline and outcome/error. |

Use uniqueness constraints for submission keys and attempt numbers per task. Add state constraints and indexes for eligible and expired work. Commit job/task creation together and related attempt/task/job transitions together. Attempts provide the initial execution history; an event stream and outbox arrive with an actual publication use case.

### Lifecycle and ownership

```text
queued -> running -> succeeded
             |
             +-> retry_wait -> running
             |
             +-> failed
```

An expired lease or attempt deadline ends the attempt and moves its task to `retry_wait`, or to `failed` when its attempt limit is exhausted. A failed attempt does not fail the job while a retry remains eligible.

1. Accept: validate and atomically persist the job and task before acknowledging acceptance.
2. Claim: the service selects eligible queued/retry work compatible with the worker's supported task types in a short transaction, locks and rechecks eligibility, increases the attempt number and fencing token, creates the attempt, and assigns worker, lease and absolute deadline. `FOR UPDATE SKIP LOCKED` is a candidate PostgreSQL mechanism.
3. Execute: the worker SDK invokes the consumer's handler outside the service transaction with a cancellation-aware context and stable logical task identity. Do not claim beyond available worker capacity.
4. Renew: require matching task/attempt/token, running state, an unexpired lease and an unexpired absolute deadline. Use authoritative database time; lease renewal cannot extend beyond the deadline.
5. Finalize: conditionally commit the result or classified failure only while ownership and deadline remain valid. Update attempt, task and derived job state atomically. Explicitly reject stale results.
6. Retry: persist a failed attempt and its next eligible time using bounded exponential backoff with jitter. Permanent failures and exhausted attempts become terminal.
7. Recover: service-owned recovery atomically closes expired running attempts and schedules retries or terminal failure. Concurrent sweepers and completion must resolve to one authoritative transition.

Count every claimed attempt, including those lost to a crash. Never reuse an earlier fencing token or revive a terminal task. A surviving worker process can physically keep running after losing ownership; fencing protects engine state, while external effects need their own idempotency contract.

Processing is at least once with bounded attempts. This guarantees neither eventual success nor exactly-once external effects. Accepted work survives process restarts only while committed database data is retained; database loss and disaster recovery require separate operational guarantees.

### Retry policy, configuration and shutdown

Keep lease duration, heartbeat interval, absolute attempt timeout, total attempt limit, retry backoff/cap, polling/recovery intervals, concurrency and payload limits configurable. Validate configuration at startup, including positive durations, bounded counts and heartbeat timing relative to the lease.

Consumers configure retry policy and absolute attempt timeout per registered task type. The service applies defaults for omitted settings and validates policies against operator-enforced limits. Per-job overrides are outside D0.1. Lease/recovery configuration belongs to the service; consumers deploy and size their workers through SDK configuration.

Illustrative defaults, pending implementation review: 30-second lease, 10-second heartbeat, 2-minute attempt timeout, 3 total attempts and 1-second initial backoff capped at 30 seconds with jitter. Use shorter controlled timings for tests.

Document how handlers report transient and permanent failures and how unclassified failures are treated. Ownership loss is not an ordinary handler failure: cancel work cooperatively and leave authoritative recovery to the service. Handle unexpected handler panics at the worker ownership boundary with a documented outcome.

The SDK signals cancellation on timeout, ownership loss and shutdown. Cancellation does not forcibly stop a Go handler, and losing ownership does not prove the handler has exited. Document capacity accounting for handlers that continue running; engine fencing protects authoritative state, while consumers must protect external effects against repetition.

On shutdown, stop taking new work, allow a bounded drain while maintaining valid leases, then cancel remaining handler contexts. Do not report unfinished work as successful. Work without a valid committed completion remains recoverable after expiry. Define the drain limit and API shutdown behavior in configuration/run documentation.

### Observability

Persist enough submission trace/correlation context to connect requests with later attempts. Logs include `job_id`, `task_id`, `attempt_id`, `worker_id`, fencing token and trace/correlation ID where available. Record acceptance, claim, retry, expiry, completion and stale-update rejection without routine payload logging.

Measure accepted/completed/failed jobs, retries, recovered leases, stale updates, queue wait and execution duration. Keep unique identifiers out of metric labels. A dashboard and full tracing backend are unnecessary for the initial demo.

### Implementation sequence

1. Review the architecture within the accepted service/SDK scope and record persistence/transport ADRs, including the worker protocol and task-registration approach. Choose remaining supported versions and dependencies; extend the existing module and CI with migrations and standalone local setup.
2. Implement validated durable submission, idempotency and inspection. Publish the initial API contract.
3. Introduce the versioned worker protocol, public Go handler/worker SDK and external consumer example. Implement service-owned atomic claims, compatible dispatch, per-task-type policy validation, attempts and fenced completion with bounded worker concurrency.
4. Add renewal, deadlines, failure classification, persisted retries and expired-ownership recovery. Test the relevant transactional races as each behavior arrives.
5. Complete shutdown behavior, two-worker failure demonstrations and telemetry. Keep basic observability present throughout implementation.
6. Verify the external consumer boundary, finish documentation and record acceptance results. Prepare an independently consumable candidate release.

Each step should leave a demonstrable increment; it need not create a separate service or publication.

### Acceptance checklist

All criteria are planned and currently unverified. For implementation completion, record each as passed, failed or unverified, with commands and evidence. Use real PostgreSQL for database locking, uniqueness and recovery checks if that backend is adopted.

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

Unit tests cover domain decisions, input/configuration validation and error classification. Integration tests cover durable transitions and uniqueness; concurrency checks run with the race detector. Use controlled handlers and synchronization for failures and ownership races. The demo supplements tests and does not establish production readiness, throughput or database failover guarantees.

### D0.1 completion and publication

Deliver working service code, migrations, submission/inspection API, versioned worker contract, Go handler/worker SDK, a generic external consumer example, configuration reference, local quickstart, failure-demo commands and an acceptance report. CI must run documented unit/static checks and the selected backend's integration suite.

Before publishing, verify installation/consumption of the candidate artifact outside the engine source tree. Document supported versions, API/module versioning, database upgrade behavior and known limitations. Keep credentials and local connection settings out of release artifacts. Release notes distinguish supported behavior from future roadmap items.

Publishing a useful development release does not imply production readiness. Identify incomplete criteria explicitly; do not mark the milestone complete while required criteria remain failed or unverified.

## Open architecture and later decisions

- D0.1 architecture review: persistence and transports, worker protocol wire formats/versioning, task-definition registration and validation, policy defaults/limits/evolution, and SDK packaging. These choices must preserve the accepted service/consumer boundary.
- Before shared deployment: authentication, worker authorization and caller isolation.
- D0.2: cross-language SDK packaging, schema evolution and compatibility testing against the existing worker protocol; extend capability negotiation where demonstrated needs require it. Basic task-type routing belongs to D0.1.
- D0.3: immutable definition versions, dependency failure policy and atomic successor readiness.
- D0.4: timezone/missed-run rules, trigger deduplication and whether a broker is justified. External publication requires an outbox, stable event IDs and consumer deduplication; notifications cannot be the only durable record of work.
- D0.5: cancellation/completion races, approval authorization, linked reruns and artifact storage/retention.
- D0.6: operator interface and deployment-specific access controls.

Revisit these decisions when a concrete engine use case needs them. Consumers may publish and evolve independently using supported versions of the engine.
