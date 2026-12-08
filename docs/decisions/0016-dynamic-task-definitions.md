# ADR 0016 — Dynamic, immutable task definitions

Status accepted for D0.2 Phase 1.

PostgreSQL owns the dynamic task definition registry. A logical task name has
one identity and an independent, monotonically increasing sequence of versions.
The engine assigns versions. The API creates and reads versions, and consumers
use discovery to find exact versions. Registration is independent of worker
registration, dispatch and RabbitMQ availability.

Registration keys are unique within the registry. A fingerprint covers the
name, canonical input and output schemas, and the policy fields supplied by the
consumer. Omitted fields are absent from that fingerprint. A matching replay
returns its original version before applying current policy defaults and limits.
The content hash covers the name, canonical schemas and complete resolved policy.
A different registration key always creates a version, including when the
content hash matches an earlier version.

A READ COMMITTED transaction creates the logical row if needed, increments its
counter under the PostgreSQL row lock and inserts the immutable version.
PostgreSQL supplies timestamps. A conflicting key rolls back the transaction before the service
compares the committed registration. A failed transaction consumes neither a
version number nor a logical identity. Registrations for different names use
different row locks.

Schemas use Draft 2020-12 with local compilation and external resource loading
disabled. Canonical JSON preserves number tokens. The registry stores schemas as
PostgreSQL `json` so retrieval retains the tokens used to compute the hash.
Policy defaults are resolved field by field and checked against operator limits.
Each version persists the complete resolved policy.

## Temporary execution boundary

Migration 5 renames the existing catalog table to `legacy_task_definitions`
and creates the two registry tables. PostgreSQL preserves existing foreign keys
across the rename. Job admission, worker validation, output validation and
RabbitMQ topology continue using the startup catalog and its legacy table.
The registry starts empty and has its own API and SDK. Neither registry import
nor synchronization occurs during startup or registration.

Phase 2 will replace job admission with standalone tasks that pin an exact
registry version and snapshot their effective execution policy. It will remove
the startup catalog and legacy job schema and consolidate the development
migration baseline. Backward-compatible production data migration is outside
the unreleased milestone. An existing Phase 4 database can apply migration 5
in place with its retained volumes.

## Workflow composition decision

A future workflow definition node pins either an executable task definition
version or a child workflow definition version. A runtime workflow node tracks
orchestration state independently of the executable task or child workflow run
it may start. Node persistence, dependency scheduling and child workflow
execution are deferred.
