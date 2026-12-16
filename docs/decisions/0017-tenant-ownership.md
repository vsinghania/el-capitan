# ADR 0017 — Shared-schema tenant ownership

Status accepted for D0.2 Phase 1B.

The engine stores flat tenants in one shared PostgreSQL schema. Tenant IDs are
stable and tenant names are unique. The service supports creating, listing and
retrieving tenants. Tenant status, hierarchy, suspension and deletion are deferred.

Both registry tables store tenant ownership. Names, registration keys and
version numbers are unique within their owning tenant. A composite foreign key
from `(tenant_id, task_definition_id)` to `(tenant_id, id)` prevents a version
from referencing another tenant’s definition. IDs remain globally unique.
Content hashes and registration fingerprints keep their Phase 1A meaning
and algorithms. A version allocation locks only the owner’s logical row.

HTTP authentication supplies a typed `TenantContext` with tenant and API key
IDs. HTTP handlers extract the value and pass it explicitly to services.
Repository calls receive the owner explicitly, including the keys and joins
used to resolve a replay. An empty tenant ID fails validation and an empty
API key ID conveys no privileges. Private resource lookups return the same
404 for unknown and inaccessible definitions. Tenant identity comes from the
authenticated credential.

PostgreSQL grants the engine access to the shared schema. Application queries
enforce read isolation and PostgreSQL constraints enforce write consistency.
RLS and resource governance are deferred. Phase 2 adds ownership to execution
records and workers. [Project plan](../d01-d02-plan-history.md#d02-phases)
