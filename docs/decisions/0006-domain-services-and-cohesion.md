# ADR 0006: Domain services and cohesive implementation

- Status: Accepted
- Date: 2026-12-01
- File-placement convention superseded by [ADR 0008](0008-type-and-method-colocation.md); service boundaries and behavioral guarantees remain in effect.

## Context

Capability-first directories improved ownership, but job submission and inspection
still exposed separate service objects. Some files mixed values, validation and
identity calculations, while startup and infrastructure operations mixed
orchestration with implementation details.

## Decision

Use one `Service` entry point per current core capability (`job`, `task`, `health`),
with constructors and dependency fields in its service file. Implement business
operations in focused files on that service. Controllers consume small operation
interfaces; services consume repository, validation, broker and observation
contracts. Do not introduce a forwarding layer around existing use-case objects.

Keep pure value behavior as package functions or value methods where appropriate.
Make identifier validation and submission identity helpers private. Keep job/state
values, submission identity and identifier validation in cohesive files without
introducing additional packages.

Make concrete PostgreSQL repository structs private. Export constructors and the
methods needed to implement core-owned interfaces across Go packages. Services
never receive database handles or broker clients. Architecture checks restrict
adapter imports, exported contextual core operations and concrete repository
visibility; executable composition and adapter tests retain direct adapter access.

Extract meaningful stages of command startup, HTTP decoding, catalog validation,
atomic acceptance, connection setup and migration lifecycle into named operations.
Keep resource ownership and transaction boundaries visible at their orchestration
point. Function length is a review signal, not a numeric limit or justification
for trivial wrappers.

Consolidate `AGENTS.md` around Go conventions, service boundaries and function/file
cohesion. Retain the durable-execution invariants and use idiomatic Go package
functions rather than class-only conventions from other languages.

## Consequences

Internal constructors and service names change, including `job.NewService`,
`task.NewService`, `health.NewService` and capability `postgres.NewRepository`.
Update wiring, test doubles and documentation together. Internal packages remain
unsupported consumer APIs; the public SDK is still a later milestone.

HTTP contracts, migration versions/files, canonical submission identity and
acceptance atomicity remain unchanged. No data conversion is required. Startup
setup releases its bounded context before serving; commands retain database
ownership through shutdown. Integration checks cover persistence invariants,
broker lifecycle and draining an active HTTP request.
