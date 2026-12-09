# ADR 0019 — Global task definitions and built-in contracts

Status accepted for D0.2 Phase 1B.

The reserved `system` tenant owns global task definitions. It has no tenant
API keys and is distinct from operator identity. Operators register global
versions through the CLI or the administrative endpoints. Every authenticated
tenant can discover global definitions by selecting `scope=global`. Tenant
reads default to private scope. Private and global versions may share a
name. Clients use the chosen scope on every page and exact-version lookup.

Global definitions use the same persistence, hashing, idempotency and
allocation logic as private definitions. The HTTP surface assigns scope
from authorization and the explicit read option. Registration in the
tenant surface always targets the authenticated tenant.

The Go SDK supplies a reusable `data.sha256` version 1 handler and manifest.
An operator runs `builtin install` to install this exact global version.
Installation verifies the content hash at the pinned identity. If the
definition is missing, the expected allocation is checked under the logical
row lock. A matching installation replays and an incompatible occupant
fails. Authenticated tenants execute global contracts through their own workers and queues. [ADR 0021](0021-tenant-standalone-execution.md) defines that execution boundary.
