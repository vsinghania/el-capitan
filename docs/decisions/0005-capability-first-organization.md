# ADR 0005: Capability-first organization with inward dependencies

- Status: Accepted
- Date: 2026-12-01
- Later refinements: [ADR 0011](0011-domain-model-files.md) defines model
  file placement and [ADR 0010](0010-http-controller-and-interface-ownership.md)
  defines controller placement and contract ownership.

## Context

Layer-first directories spread one capability across domain, application and
adapter trees. The current code has cohesive task-definition/catalog behavior and
job submission/inspection behavior. These should be easy to navigate and extend
without adding a package for every operation or weakening Clean and Hexagonal
Architecture boundaries.

## Decision

Organize core values and use cases under `internal/task`, `internal/job` and
`internal/health`. Put task schema and persistence adapters under `task/schema`
and `task/postgres`; put job controllers and persistence under `job/httpapi` and
`job/postgres`. Use separate files within the core for related operations.

Define small interfaces beside the consuming use case. Job services depend on
submission, lookup, input-validation and broker-availability contracts, never
PostgreSQL or RabbitMQ implementations. The command constructs and injects those
implementations. Adapters point inward; core packages cannot import their nested
adapters or infrastructure libraries.

Job controllers consume operation interfaces and expose route registration.
`internal/httpserver` composes injected routes, shared middleware and operational
endpoints. Capability controllers remain independent of server assembly. A
capability does not require an HTTP API merely because it has its own package.

Keep shared technical infrastructure in narrowly scoped `internal/platform`
packages. The PostgreSQL platform package owns connections, schema checks and
versioned migrations. Capability adapters receive the shared GORM connection from
command wiring; services receive only repository interfaces. Job acceptance keeps
its job, task and outbox records in one adapter-owned transaction.

Update dependency tests to enforce exact capability and adapter import boundaries.
Record the enduring organization rules in `AGENTS.md` and keep the current package
map in `docs/architecture.md`.

## Consequences

This refactor changes internal package paths and constructor wiring. HTTP
contracts, public package paths, persisted data, migration versions and migration
contents remain unchanged. Existing deployments require no data conversion or
additional migration. Internal packages are not supported consumer APIs.

The result remains one engine service. Future extraction will require explicit
contracts, data ownership and treatment of shared atomic operations. It will not
be accomplished through directory moves alone. No speculative service scaffolding,
new runtime features or router-framework change is included.
