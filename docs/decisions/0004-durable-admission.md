# ADR 0004: Durable admission and phase 2 HTTP contract

Historical D0.1 admission contract. [ADR 0021](0021-tenant-standalone-execution.md) defines current standalone task admission.

- Status: Accepted
- Date: 2026-12-01

## Decision

Implement HTTP/JSON submission and inspection using application-owned admission,
inspection and readiness ports. GORM records stay private to the PostgreSQL
adapter. A submission transaction creates one job, one task with its effective
policy snapshot and one task-ready outbox record. A database uniqueness constraint
resolves concurrent requests with the same deployment-scoped key.

Keys contain 1–128 visible ASCII characters, with no expiry or deletion API in
D0.1. Canonical identity includes task type and input, excluding the key,
correlation metadata and configured policy. Object key order/whitespace normalize;
array order and numeric tokens remain significant (`1` differs from `1.0`).
Duplicate object keys, malformed JSON and oversized bodies/inputs are rejected.

Lookup existing submissions before consulting the current catalog or broker.
Matching duplicates return the original job and acceptance-time policy/correlation
with 200, even during an outage or after type removal. New work returns 202 only
after commit. Conflicting content returns 409. A broker failure racing acceptance
does not revoke a committed job. Failed transactions leave no partial work.

The service validates registered schemas through immutable compiled validators.
Per-type policies are fixed for the process lifetime; a restart can configure new
policies, which affect only new jobs. Database time owns durable timestamps.

Phase 2 adds a persistent AMQP connection monitor to reject new submissions on
known outages/flow blocking and reconnect with bounded backoff. It does not publish
or execute work. Admission readiness checks PostgreSQL and this monitor. Phase 3
will extend readiness to confirmed publisher/topology readiness and consume the
stored outbox. Inspection remains available during broker outages.

HTTP uses bounded request bodies, operation timeouts, explicit shutdown and
sanitized errors. Payloads and results are not logged or returned by inspection in
this phase. The API includes identifiers, state, attempt count (zero), policy
snapshot, correlation and timestamps. Attempt/result endpoints arrive with phase 3.

## Consequences

Accepted jobs remain queued until dispatch/SDK implementation. No execution or
production-readiness guarantee follows from phase 2. The service can run before
RabbitMQ is reachable, but readiness and new submissions fail until it connects.
AMQP credentials belong to deployment configuration; they are never exposed by
HTTP or logged. The schema upgrade is explicit and preserves the phase 1 registry.
