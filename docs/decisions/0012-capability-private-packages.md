# ADR 0012: Capability-private packages

- Status: Accepted
- Date: 2026-12-05

## Decision

Use a nested `internal/` directory for a capability's private subpackages.
PostgreSQL adapters belong to `job/internal/postgres` and
`task/internal/postgres`. The JSON Schema adapter belongs to
`task/internal/schema`. The HTTP server owns feature controllers under
`httpserver/internal/`. Keep domain models, services and their contracts in the
capability root. Use `<capability>/internal/helpers` for reusable functions with
a distinct purpose, such as durable identifier validation in
`job/internal/helpers/job_identifier.go`. Keep helpers that belong to a single
operation or type beside that code. Shared technical functions belong in focused
`internal/platform` packages such as `identity` for random ID generation.

Go allows imports of these packages only from the owning capability's subtree.
Use a capability factory or wiring package when the executable needs to
construct a service with private adapters. Command wiring opens and closes
shared resources and supplies cross-capability dependencies. The capability
package assembles private adapters with the service and exposes the resulting
service or shared contract. The job and task service factories live in
`job/factory` and `task/factory`.

Command wiring supplies feature-specific dependencies to
`httpserver/factory.HandlerFactory`. The factory builds the private controllers
and hands their route registrars to the shared router. The command receives a
single root handler to serve.

The executable configures the standard `slog` default once before dispatching
a command. Application boundaries use that process logger through the
context-aware `slog` functions.

## Consequences

Compiler-enforced privacy prevents commands and sibling capabilities from
importing implementation packages directly. Construction is split between
process setup in `cmd/` and adapter assembly in each capability that needs it.
Core constructors remain available for dependency injection in tests and other
assemblies. Because adapters import the contracts they implement, capability
wiring lives in a sibling package to keep the dependency graph acyclic.

This refines package placement in [ADR 0005](0005-capability-first-organization.md)
and [ADR 0010](0010-http-controller-and-interface-ownership.md).
