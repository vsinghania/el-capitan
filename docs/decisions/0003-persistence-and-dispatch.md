# ADR 0003: GORM persistence and RabbitMQ dispatch

- Status: Accepted
- Date: 2026-12-01

[ADR 0016](0016-dynamic-task-definitions.md) supersedes the catalog decision for
D0.2 task definitions. This ADR continues to describe D0.1 job execution during
the transition.

## Context

The service/SDK product boundary is accepted in ADR 0002. Implementation needs
explicit persistence and dispatch choices, clear dependency boundaries and readable
Go. Idle worker polling should not generate a database claim query per worker.

## Decision

- Use PostgreSQL 18 as the authoritative execution store and GORM inside the
  PostgreSQL adapter. Keep ORM models and transaction objects out of the domain,
  application, transport and public SDK contracts.
- Use explicit, embedded, versioned SQL migrations with golang-migrate. Startup
  checks the exact clean schema version and never calls AutoMigrate. A migration
  command applies forward changes; no command resets existing data.
- Load task definitions from JSON service configuration. Compile Draft 2020-12
  schemas locally with santhosh-tekuri/jsonschema; disable external references.
  Normalize object ordering and whitespace, preserve numeric tokens, and reject
  duplicate JSON keys. Schemas are immutable per versioned task type. A formatting
  change is compatible; changing `1` to `1.0` changes the schema fingerprint.
- Register the complete catalog atomically through a small application-owned
  repository interface. Compilation happens before transactions. Stable type
  ordering avoids opposite lock ordering during concurrent registration. Removal
  from a supplied catalog never deletes a stored definition.
- Retry/timeout policies are admission configuration, validated against operator
  limits. They are not stored in the immutable schema registry. Phase 2 will
  snapshot the effective policy on accepted work.
- Use one RabbitMQ 4.4 deployment connection/namespace for dispatch. The service
  owns topology and the SDK consumes task-type queues. HTTP/JSON carries
  submission, inspection and ownership operations. No broker plugin framework or
  per-consuming-application broker registry is required.
- Phase 2 will persist acceptance and task-ready outbox records together. Phase 3
  will publish persistent messages through mandatory routing and publisher confirms
  to durable quorum queues. SDKs claim named dispatches through the service and
  acknowledge after a durable claim or definitive obsolete response.
  [ADR 0035](0035-late-acknowledgement-and-subscription-capacity.md) later moved
  the acknowledgement of a claimed notification to the end of its attempt. PostgreSQL
  remains authoritative for attempts, fencing, leases, deadlines and outcomes.
- Known broker outages reject new submissions with 503 and fail readiness. Existing
  submission keys remain resolvable. A failure racing acceptance cannot revoke a
  committed job; the outbox retains its delivery obligation.

## Alternatives and consequences

Direct pgx queries can implement correct persistence, but the agreed project
standard uses an ORM for mapping and ordinary persistence operations. GORM still
uses a PostgreSQL driver internally; a driver is not a replacement for an ORM.
Narrow SQL remains appropriate for migrations, metadata and later PostgreSQL
locking/time predicates. Raw SQL must stay readable and inside the adapter.

Worker polling has fewer operational components but its empty claims scale with
idle worker count. RabbitMQ adds outbox, confirmation, reconnection, quarantine
and duplicate-delivery behavior. Background database scans remain service-owned
and bounded. No throughput or HA claim follows from the local demo.

Neither GORM nor package names establish clean architecture. Domain rules and
application use cases must be independently testable; adapters implement their
ports. HTTP DTOs, domain entities and persistence records remain distinct.

Phase 1 implements configuration, catalog registration, GORM connectivity and
migrations only. Broker delivery and durable execution remain later phases.
