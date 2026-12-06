# ADR 0008: Type and method colocation

- Status: Accepted
- Date: 2026-12-01

## Context

Methods for the same service, repository, HTTP handler and broker monitor were
spread across operation files. That required opening multiple files to understand
one object's state, constructor and behavior. The requested convention favors
reading those together, as with a class in TypeScript or Java.

## Decision

Keep each struct or named type, its constructor and all its receiver methods in
one file, including private methods. Keep related type-specific helpers nearby.
Domain services use `<capability>_service.go`. Controllers and persistence
adapters follow the same naming pattern, such as `job_handler.go` and
`job_repository.go`. The RabbitMQ adapter follows the same convention. See
[ADR 0014](0014-publishing-transport-boundary.md) for the current files.

Retain cohesive value/model and boundary-parsing files. Related small types may
share a file. Shared pure functions remain package functions; do not introduce
utility structs, methods or extra packages solely to imitate classes. Tests may
remain separate, with test doubles and their methods colocated in their test file.

Add an ownership check for receiver methods across production, tagged and test
files. Keep existing dependency, service-entry and repository-visibility checks.
This replaces only ADR 0006's convention of splitting one service's methods into
separate operation files; the capability-first architecture remains unchanged.

## Consequences

Some owner files become longer. Functions still need to be small and cohesive;
file length alone is not a reason to scatter a type's methods. If a type grows
into unrelated responsibilities, split those responsibilities deliberately.

Go visibility remains package-based. Colocation does not make a file a new access
boundary, and core services still depend on interfaces rather than adapters.
This is a declaration-placement change: exported contracts, function bodies,
transactions, cancellation, lifecycle, HTTP behavior and migrations are preserved.
