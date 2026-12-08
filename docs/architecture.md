# Architecture boundaries

D0.2 Phase 1B adds tenant ownership, tenant and operator API keys, and global
definitions to the Phase 1A registry. The current decisions are recorded in
[ADR 0017](decisions/0017-tenant-ownership.md), [ADR 0018](decisions/0018-api-key-authentication.md),
[ADR 0019](decisions/0019-global-task-definitions.md), and
[ADR 0020](decisions/0020-tenant-migration-and-legacy-execution.md).
D0.1 phases 1–4
provide the running job execution path described in ADRs 0003–0004. [ADR 0013](decisions/0013-worker-dispatch-and-ownership.md)
defines dispatch and worker ownership. [ADR 0015](decisions/0015-durable-execution-lifecycle.md)
extends ownership with leases, retries, recovery and stranded-dispatch reconciliation.
[ADR 0014](decisions/0014-publishing-transport-boundary.md) records the publishing boundary. [ADR 0005](decisions/0005-capability-first-organization.md)
records capability-first organization and
[ADR 0006](decisions/0006-domain-services-and-cohesion.md) defines service entry
points and implementation cohesion. Future runtime behavior is tracked in
[implementation phases](implementation.md).

[ADR 0011](decisions/0011-domain-model-files.md) records model files within their
owning capability packages. [ADR 0010](decisions/0010-http-controller-and-interface-ownership.md)
records HTTP controller placement and interface ownership. [ADR 0012](decisions/0012-capability-private-packages.md)
records compiler-enforced package privacy within capabilities.

HTTP routing uses chi as recorded in
[ADR 0007](decisions/0007-chi-http-routing.md). Framework imports remain in HTTP
adapters; core services and persistence contracts are independent of the router.

```text
cmd/workflow-engine/          dependency wiring, connections and process lifecycle
workflow (root package)       public Go definition client and worker SDK
stdlib/                       versioned reusable manifests and SDK handlers
examples/sum-worker/          development consumer using the public Go SDK
internal/
  tenant/                     tenant identity, provisioning and pagination
    internal/postgres/        tenant persistence
    factory/                  tenant service composition
  authentication/             tenant and operator authentication and credentials
    internal/postgres/        credential lookups, hashing metadata and revocation
    factory/                  credential service composition
  taskdefinition/             tenant and global registry, versioning and discovery
    internal/postgres/        logical definition locks and immutable version storage
    factory/                  registry service composition
  task/                       execution policy and temporary startup catalog
    internal/
      postgres/               immutable definition persistence and GORM models
      schema/                 schema compilation and payload validation
    factory/                  catalog service and payload validator construction
  job/                        job values, status, submission and inspection
    internal/
      postgres/               job/task/outbox acceptance and inspection projection
    factory/                  job service construction
  execution/                  named claims, lease renewal, outcomes and lifecycle scans
    internal/postgres/        atomic state changes, scheduling and reconciliation
    factory/                  execution service and maintenance construction
  dispatch/                   outbox reservations and the publishing loop
    internal/
      postgres/               atomic publication reservation and fencing
      rabbitmq/               dispatch queues, task-ready encoding and publisher confirms
    factory/                  dispatch service and publisher construction
  workerwire/                 versioned HTTP and AMQP representations
  health/                     readiness use case and dependency contracts
  httpserver/                 route composition, middleware and operational endpoints
    internal/
      jobs/                   submission, inspection and attempt history
      workers/                worker HTTP protocol and error translation
      taskdefinitions/        registry registration and scoped discovery
      authentication/         Bearer verification middleware and HTTP identity
      administration/         operator-only tenant and credential routes
    factory/                  root HTTP handler with feature controllers
  config/                     startup configuration and catalog file parsing
  platform/
    postgres/                 shared connection pool and embedded versioned migrations
      postgrestest/           integration-only isolated-schema support
    rabbitmq/                 shared AMQP connections and channels
    telemetry/                process metrics and safe lifecycle logging
    identity/                 ID generation and durable identifier validation
    jsondocument/             strict JSON parsing and canonicalization
    jsonschema/               local Draft 2020-12 compilation
```

## Dependency direction

The `job`, `task`, `taskdefinition`, `execution`, `dispatch` and `health` packages own decisions and use cases. Domain
values and invariants live in their owning package. Core packages stay
independent of transport and infrastructure adapters, HTTP frameworks, GORM and
AMQP clients. The `job` package uses `task.Policy` for the job's acceptance-time
policy snapshot.

The package that defines a contract's meaning owns the interface. Each domain
collects its contracts in `<capability>_interfaces.go`. Named Go interfaces use
the `IXyz` convention. Repository interfaces use `I<Responsibility>Repository`,
including interfaces for reads.

- `job/job_interfaces.go` declares `IService` for submission and inspection.
  It also declares `ISubmissionRepository`, `IInspectionRepository`,
  `ITaskInputValidator`, `IBrokerAvailability` and `IJobAcceptanceObserver`.
- `task/task_interfaces.go` declares `IDefinitionRepository` and the
  `SchemaValidator` function type.
- `taskdefinition/task_definition_interfaces.go` defines the registration and
  discovery service, the transaction guarantee, and the schema validation port.
- `execution/execution_interfaces.go` defines atomic ownership and result
  validation contracts. `dispatch/dispatch_interfaces.go` defines atomic
  publication reservation and confirmation contracts and the publishing
  transport interface.
- `health/health_interfaces.go` declares the database and broker availability
  contracts for readiness.
- `httpserver` owns the transport contracts for route registration, readiness
  and metrics that it uses to assemble the router.

Adapters implement these contracts. The nested `internal/` directory makes
private adapters importable only within the owning capability's subtree.
`cmd/workflow-engine` owns connections and the process lifecycle. It calls
capability factories and wiring packages to compose private adapters with
services and passes shared dependencies across capability boundaries. Core
services receive interfaces and domain values.
The architecture test checks exact package dependencies, disallows infrastructure
imports and transport/persistence tags in the core, and requires new packages to
have an explicit dependency boundary. It also checks that exported contextual
core operations belong to their service implementation and concrete repository
structs are private, and enforces `IXyz` names in `internal/`.

## Domain service entry points

Each core capability defines its entry point in `<capability>_service.go`.

- `job.NewService` accepts typed `Dependencies` and acceptance-policy `Options`
  and returns `job.IService`. Its private `jobService`
  implementation exposes `Submit` and `GetJob` through that interface. Command
  startup calls `jobServiceFactory.NewPostgresService` to inject the private
  repository.
- `task.NewService` accepts a definition repository, schema validator and policy
  limits. `RegisterCatalog` validates all definitions before atomic persistence.
  Command startup uses `taskServiceFactory.NewPostgresService` to assemble the
  catalog service and `taskServiceFactory.NewInputValidator` to compile schemas
  for job admission.
- `taskdefinition.NewService` resolves replays before applying current policy,
  validates new contracts and delegates version allocation to its private adapter.
  The HTTP factory gives the registry controller only the service and a metrics
  observer.
- `execution.NewService` validates worker operations and uses a repository
  for named dispatch claims, authoritative outcomes and attempt history. The
  result validator checks the immutable output schema outside the transaction.
- `dispatch.NewService` supplies reservation identities and duration.
  `dispatch.Publisher` owns the outbox loop and reconnects through
  `dispatch.IPublishingTransport`. The RabbitMQ adapter confirms delivery
  before the publisher marks the reservation published.
- `health.NewService` accepts database and broker availability interfaces and
  exposes the readiness operation, `Check`.

The job controller uses `job.IService`. A caller with narrower requirements
can define a local interface for the operations it needs. Model invariants and
pure validation operations live in their owning capability packages.

Each type, its constructor and all its receiver methods share one file, as
recorded in [ADR 0008](decisions/0008-type-and-method-colocation.md). Filenames
identify the subject and purpose, as in `job_service.go`, `job_handler.go`,
`job_repository.go` and `dispatch_publisher.go`.
Related value types may share a file. Pure helpers retain focused files without
artificial utility structs. `TestTypesAndReceiverMethodsShareFiles` guards the
convention across production, tagged and test code.

Job values live in `job/job_model.go`. Job and execution services share
durable identifier validation from `platform/identity`. Task definitions and policies
live in `task/task_definition_model.go` and `task/task_policy_model.go`.
Submission input, validation and fingerprinting live in `job/job_submission.go`.
Submission and inspection service methods live in `job/job_service.go`. HTTP
request DTOs and decoding helpers live in `httpserver/internal/jobs/job_request.go`.
The inspection projection and its conversion method live in
`job/internal/postgres/job_view.go`.

Repository constructors return private concrete adapters. Required methods remain
exported to implement interfaces owned by another package, as Go requires.
Capability factories, wiring and adapter tests construct repositories. Factories
and wiring expose services and shared contracts within the engine.

## Responsibilities

**Authenticated registry:** the HTTP middleware uses PostgreSQL-backed
credential services to construct tenant or operator identities. The registry
controller passes the authenticated `TenantContext` explicitly through service
calls. Scope selection derives the resource owner for reads. Ordinary writes
use the authenticated tenant, and administrative global writes target the
reserved system tenant. The repositories include ownership in all registry
queries and joins. PostgreSQL enforces tenant-consistent parent references with
composite foreign keys. The CLI and HTTP administration use the same
provisioning services.

**Legacy task catalog:** versioned task identity, definition bounds, policy validation and
atomic catalog registration. Registration validates every definition and schema
before invoking one repository operation. Its PostgreSQL adapter owns immutable
schema records; its schema adapter uses the platform compiler, which
disables external resource loading. The schema adapter also implements job input validation using
acceptance configuration and result validation against the stored schema.
Capability adapters share business contracts through their owning packages.

**Task definition registry:** PostgreSQL stores logical names and immutable
versions. The service canonicalizes schemas and computes the registration
fingerprint before lookup. It compiles schemas and resolves policy before a
fresh registration transaction. The transaction locks the logical definition,
increments its version and commits the immutable row. A key race rolls back
the losing allocation before replay lookup. The registry has no broker
dependency and discovery uses bounded indexed keyset queries.

**Job:** canonical request identity, existing-key resolution, policy selection,
broker admission checks and required job lookup. Matching submissions resolve
before consulting current schemas, policies or broker readiness. Policy, hashing
and admission decisions do not live in controllers or ORM records.

**Job HTTP controller:** `httpserver/internal/jobs` owns bounded body parsing, DTO
translation, use-case invocation and status/error mapping. Its handler depends on
`job.IService` for submission and job inspection and uses a read-only execution
interface for history. The separate worker controller adapts v1 registration,
claims and completion to `execution.IService`.

**HTTP server:** accepts one or more route registrars and composes their routes
with `/healthz`, `/readyz`, `/metrics`, request deadlines, request metrics and
the fallback response. Command wiring supplies typed feature dependencies and
shared HTTP options to `httpserver/factory.HandlerFactory`. The factory creates
the private controllers and returns the assembled root handler to the command.
New capabilities receive HTTP endpoints only when a consumer needs them.
The server installs request instrumentation with chi's middleware stack so the
matched route context remains available after dispatch. Metrics use method and
route templates, with HEAD grouped under GET and unmatched paths under `/`.
Job routes retain their JSON 405 responses and `Allow` headers; operational
method mismatches retain the shared JSON 404 fallback. GET endpoints explicitly
register HEAD because chi does not supply the old router's implicit HEAD routing.
Inspection decodes escaped identifiers once when chi matches `URL.RawPath`;
already-decoded paths are not decoded again.

**PostgreSQL:** each capability owns its private GORM records, queries and
transactions. The shared platform package owns only connection lifecycle, schema
compatibility checks and ordered migrations. Capability wiring passes its `ORM`
handle to adapters. Migration files remain one engine-owned sequence because the
current service owns one data boundary.

**Supporting packages:** configuration parses environment/file DTOs into typed
core values, preserving defaults versus explicit invalid zeros. Telemetry observes
job and HTTP operations without exposing payloads or unbounded metric labels.
`main` configures the process-wide `slog` default for JSON output. The startup
code and adapters log through context-aware `slog` functions.
`jsondocument` is a specific encoding helper used by boundary parsers, not a shared
domain model. The executable owns resource lifetimes and sanitizes diagnostics.
Command dispatch, bounded startup and catalog setup, and HTTP lifecycle live in
focused files under `cmd/workflow-engine`. Startup
returns database ownership only on success; commands close it after their work.
The startup context is released before serving. The executable starts the
dispatch publisher and execution maintenance only in trusted-development mode.
The dispatch factory assembles the PostgreSQL outbox and private RabbitMQ
transport. Shutdown drains HTTP and joins the publisher and maintenance before
closing the database. Each RabbitMQ session owns its
connection watcher and joins it on close.

## Persistence guarantees

`task.IDefinitionRepository.RegisterDefinitions` commits the whole catalog or
nothing. Repeated canonical schemas remain compatible when policy changes. A
schema conflict returns `task.ErrDefinitionConflict` and rolls back new types in
that catalog. Concurrent registration acquires type locks in a consistent order.
Stored definitions remain when admission configuration removes them.

`job.ISubmissionRepository.Accept` resolves uniqueness races and commits
the job, task, policy snapshot and initial outbox record in one transaction. These related
records remain in the job adapter so capability organization does not fragment
atomic acceptance. Inspection uses one job/task projection to preserve a
consistent snapshot. Unknown commit outcomes are recovered by repeating the same
submission key.

The dispatch adapter uses a bounded `FOR UPDATE SKIP LOCKED` reservation
statement. Publishing and waiting for RabbitMQ confirmation occur after the
statement commits. A new reservation after expiry creates a new token and fences
any late confirmation from the previous publisher.

The execution adapter takes the task lock first for claims, heartbeat, completion,
recovery, retry activation and reconciliation. It samples PostgreSQL time after
locking. A claim persists its fenced attempt and moves the job and task to
running together. Completion checks a committed fingerprint before validating
fresh authority. Recovery checks the current attempt and uses the same retry
decision as worker completion. Retry activation creates a new current dispatch
and a pending outbox row in one transaction.

Maintenance reads bounded indexed batches and skips task rows locked by another
operation. Reconciliation takes the outbox lock after the task lock and resets
the confirmed marker for the same dispatch. Publication transactions only lock
outbox rows. The reservation token fences old publishers independently of
execution ownership.

## Runtime ownership

Registry readiness requires PostgreSQL. In trusted-development legacy mode,
job admission readiness also requires an active publishing session
that can accept messages. Registry operations need PostgreSQL and remain
available during a broker outage. The publisher continues to provision only
types from the legacy startup catalog. Heartbeats, completion and the maintenance loops depend
on PostgreSQL, so they continue during a broker outage. The RabbitMQ session reports its readiness after topology setup and
while broker flow is unblocked. The SDK connects to that topology, shares its
configured handler capacity across supported task types and acknowledges each
delivery after an authoritative claim result. Its HTTP retry loop preserves the
request identity when a response is lost. The SDK renews with server-relative
timing, releases intake on shutdown, and keeps renewing through bounded drain.
A cancelled handler keeps its slot until it returns or the worker exits. The
SDK uses public task values and connects only to HTTP and AMQP.

Job acceptance, dispatch and execution share one PostgreSQL boundary. Their
service contracts and private adapters keep admission, publication and worker
ownership changes independently testable. Any later extraction would need
explicit ownership and transaction guarantees for the shared tables.
