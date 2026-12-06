# Architecture boundaries

The implementation covers phases 1–2. ADRs 0003–0004 define persistence and
admission behavior; [ADR 0005](decisions/0005-capability-first-organization.md)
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
internal/
  task/                       task definitions, execution policy and catalog registration
    internal/
      postgres/               immutable definition persistence and GORM models
      schema/                 schema compilation and input validation
    factory/                  catalog service and input validator construction
  job/                        job values, status, submission and inspection
    internal/
      helpers/                reusable job functions, including durable identifier validation
      postgres/               job/task/outbox acceptance and inspection projection
    factory/                  job service construction
  health/                     readiness use case and dependency contracts
  httpserver/                 route composition, middleware and operational endpoints
    internal/
      jobs/                   job controllers, HTTP DTOs and error translation
    factory/                  root HTTP handler with feature controllers
  config/                     startup configuration and catalog file parsing
  platform/
    postgres/                 shared connection pool and embedded versioned migrations
      postgrestest/           integration-only isolated-schema support
    rabbitmq/                 AMQP availability and reconnection lifecycle
    telemetry/                process metrics and safe lifecycle logging
    identity/                 ID generation
    jsondocument/             strict JSON parsing and canonicalization
```

## Dependency direction

The `job`, `task` and `health` packages own decisions and use cases. Domain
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
- `health.NewService` accepts database and broker availability interfaces and
  exposes the readiness operation, `Check`.

The job controller uses `job.IService`. A caller with narrower requirements
can define a local interface for the operations it needs. Model invariants and
pure validation operations live in their owning capability packages.

Each type, its constructor and all its receiver methods share one file, as
recorded in [ADR 0008](decisions/0008-type-and-method-colocation.md). Filenames
identify the subject and purpose, as in `job_service.go`, `job_handler.go`,
`job_repository.go` and `rabbitmq_broker.go`.
Related value types may share a file. Pure helpers retain focused files without
artificial utility structs. `TestTypesAndReceiverMethodsShareFiles` guards the
convention across production, tagged and test code.

Job values live in `job/job_model.go`. The job service uses
`job/internal/helpers/job_identifier.go` to validate lookup IDs and newly
generated IDs. Task definitions and policies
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

**Task:** versioned task identity, definition bounds, policy validation and
atomic catalog registration. Registration validates every definition and schema
before invoking one repository operation. Its PostgreSQL adapter owns immutable
schema records; its schema adapter owns the pinned compiler and disables external
resource loading. The schema adapter also implements job input validation using
acceptance configuration. No adapter imports another capability's adapter.

**Job:** canonical request identity, existing-key resolution, policy selection,
broker admission checks and required job lookup. Matching submissions resolve
before consulting current schemas, policies or broker readiness. Policy, hashing
and admission decisions do not live in controllers or ORM records.

**Job HTTP controller:** `httpserver/internal/jobs` owns bounded body parsing, DTO
translation, use-case invocation and status/error mapping. Its handler depends on
`job.IService` and registers its routes on a `chi.Router` supplied by the
server.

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
The startup context is released before serving. The broker goroutine starts
during HTTP setup, and `serve` defers cancelling and joining it before building
the HTTP handler. Shutdown joins the HTTP and broker goroutines before closing
the database.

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

Later execution contracts will express atomic claim/renew/finalize operations.
They will keep core decisions separate from database locking and conditional
writes. The root `workflow` package reserves the supported SDK namespace; it does
not export internal domain or GORM types. The public SDK arrives in phase 3.

## Lifecycle and future extraction

The executable owns and joins the HTTP server and AMQP availability loop. Signals
stop admission and trigger bounded HTTP drain; database closure follows request
shutdown. The broker monitor logs outage transitions and does not publish or
consume work. Phase 3 will add confirmed publication and topology readiness.

Capability boundaries support later extraction, but they are not independent
microservices today. Job admission shares task policy contracts and an atomic
job/task/outbox data boundary. Extraction requires an explicit decision about API
contracts, data ownership and transactional guarantees; directories alone do not
provide deployment independence. No future worker or dispatch packages are
created until their behavior is implemented.
