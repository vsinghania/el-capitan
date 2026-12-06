# ADR 0009: Capability-owned domain models

- Status: Superseded by [ADR 0011](0011-domain-model-files.md)
- Date: 2026-12-05

## Decision

Place domain entities and value objects in a `models` package within the
capability that owns them. The initial targets are `internal/job/models` for
`Job` and its status, and `internal/task/models` for task definitions and
execution policies. Model invariants, constructors and receiver methods travel
with their types.

The capability root owns its `Service`, use-case inputs and dependency
interfaces. Services use the model packages. Model packages may depend on
other domain model packages where the relationship is required. For example,
a job's acceptance snapshot includes a task policy.

PostgreSQL adapters own private GORM records and map them to domain models.
HTTP controllers own request and response DTOs and translate between the wire
contract and service operations. Model packages depend only on the standard
library and required domain model packages. Create a `models` package where a
capability has domain entities or value objects to own.

## Consequences

The package boundary makes domain shapes available independently of service
orchestration and adapter representations. The implementation uses the model
packages in service contracts and adapter mappings. HTTP and database schemas
remain governed by the existing admission and persistence contracts.
