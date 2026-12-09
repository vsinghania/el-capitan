# ADR 0020 — Incremental tenancy migration and legacy execution isolation

Historical decision for D0.2 Phase 1B. [ADR 0021](0021-tenant-standalone-execution.md) supersedes it for Phase 2.

Migration 6 creates the reserved system tenant, the `phase1a` migration
tenant and the credential tables. It backfills all Phase 1A definitions and
versions to `phase1a` before enforcing ownership and replacing the uniqueness
and foreign key constraints. The update preserves IDs, versions, schemas,
policies, hashes, fingerprints, registration keys and timestamps.
An operator must provision a credential for the migration tenant. Startup
neither creates credentials nor activates unauthenticated tenant access.
Existing job and worker tables stay intact.

Normal startup requires PostgreSQL and schema version 6. RabbitMQ, the startup
catalogue and background execution processors belong to the legacy mode.
`ENABLE_LEGACY_EXECUTION=true` is a loopback-only, trusted-development
setting. It opts in to the original job/worker routes and processors and
emits a startup warning. Authenticated definitions use the tenant registry
in both modes.

Stop the previous binary before applying migration 6. Keep existing
PostgreSQL and RabbitMQ data. The included development down migration
refuses to run after tenancy data or credentials have been provisioned.
Phase 2 removes legacy execution and consolidates the development schema
baseline. [Migration and provisioning guide](../../api/administration-v1.md)
