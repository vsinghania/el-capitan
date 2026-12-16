# ADR 0021 — Tenant-owned standalone execution

Status accepted for D0.2 Phase 2.

Standalone tasks replace the job and startup catalog abstractions. A task
pins an exact registry version and the effective policy derived from its
persisted defaults and the submitted overrides. The version owner is either
the execution tenant or the system tenant. PostgreSQL enforces this rule and
the tenant/task/dispatch relationships. Future workflow-created tasks can
share these invariants when their ownership model is defined.

The task and its initial outbox record commit atomically. Submission keys are
tenant-scoped. Fingerprints cover normalized scope, exact version reference,
canonical input and explicit overrides. They exclude operator defaults and
correlation metadata. PostgreSQL JSON preserves canonical number tokens in task input and results. Replay checks precede version resolution and current
hard limits. HTTP readiness is database-only and the broker has its own
publisher and backlog signals.

Stateless worker registration resolves exact version IDs and returns the
tenant-specific queue and content hash. The authenticated tenant scopes every
worker operation. PostgreSQL remains authoritative for named claims and fenced
ownership. The SDK selects handlers using the resolved reference including
scope. A handler can pin an expected content hash. The built-in SHA-256
example always pins the hash.

One RabbitMQ virtual host hosts tenant-specific quorum ready queues, direct
dead-letter exchanges and quorum quarantine queues. Either worker or
publisher can declare topology per channel. The trusted publisher uses the
default exchange with mandatory routing. Tenant worker permissions cover only
their namespace and exclude default exchange publishing. Worker credentials
can declare and consume their own ready queues and establish their own
dead-letter topology. Provisioning is an operator action with broker tooling
and does not participate in the database tenant transaction. [Provisioning](../../api/administration-v1.md#provision-rabbitmq-workers)

A definitive HTTP 401 ends a Go worker's API session. The SDK stops claims
and cancels active handlers. With RabbitMQ available, it cancels its
consumers and returns outstanding deliveries without using their quorum
delivery budget. Broker cleanup has the worker's configured shutdown bound.
Previously claimed attempts still follow the existing lease and recovery
rules. Worker credentials can manage their own RabbitMQ topology, and
capacity remains shared across tenants. [Worker protocol](../../api/worker-v1.md)

When completion begins with valid local ownership, the SDK retries the exact
payload for up to 15 seconds, capped by the worker shutdown drain. Heartbeat
rejection still cancels handler authority immediately. The server returns
success for a matching committed outcome and applies its original ownership
checks for any new outcome.

Schema 7 replaces the earlier development migrations. It deliberately refuses
an in-place upgrade and an automatic downgrade. Compatible registry and
credential rows can be carried over under operator control, and the prior
execution state remains in its original database. The boundary allows a
clean development schema while protecting retained data.
[Initialization and carryover](../configuration.md#initialize-alongside-a-retained-legacy-development-database)

This supersedes the legacy admission and startup decisions in ADRs 0003, 0004
and 0020 and the task-type queue and registration portions of ADR 0013.
The durable ownership rules of ADR 0015 remain in force.
