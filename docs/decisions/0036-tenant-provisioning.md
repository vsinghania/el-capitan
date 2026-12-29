# ADR 0036 — Tenant provisioning and lifecycle

Accepted. Replaces the manual broker setup of
[ADR 0021](0021-tenant-standalone-execution.md) for new tenants and the per-run
credentials of [ADR 0030](0030-development-demo.md).

## Context

A usable tenant needed three manual steps in two systems: a tenant row, an API
key, and a RabbitMQ user with exact permissions. A failure between them left a
tenant that accepted tasks no worker could receive. There was also no way to stop
a tenant from adding work without revoking its keys, which also stops its workers.

PostgreSQL and RabbitMQ share no transaction, and a lost management response does
not say whether the change was applied.

## Decision

**One resumable operation.** Creation reserves the tenant as `provisioning`,
prepares RabbitMQ, then activates the tenant, issues the first key and completes
the idempotency record in one transaction. The caller resumes it by repeating
the request. No background process does, because only the caller can receive the
credentials.

**A lease, not a lock.** An attempt holds a persistent lease on the tenant's
broker account and no transaction during network calls. The lease outlasts the
broker timeout by 10 seconds. A failed attempt releases it at once. The final
commit requires it, so a superseded attempt cannot activate the tenant.

**One password per change.** The password is stored encrypted before the first
broker write, and every attempt at that change uses it. A late write from an
earlier attempt therefore sets the same value. The final commit deletes it. API
keys are stored only as hashes. A replay returns no credentials.

**Ownership of broker users.** The engine checks that a username is unused and
records its claim before the first write. It never changes a user that it did not
claim.

**Verified, not assumed.** The engine reads back the user and its permissions,
and checks that the policy for the tenant's ready queues allows a long enough
acknowledgement timeout. Setting that policy remains a deployment task, because
RabbitMQ applies only one policy per queue and another one may exist.

**Rotation ends old access.** RabbitMQ keeps connections open after a password
change. Rotation closes them and succeeds after two consecutive reads find none.

**Suspension stops admission only.** Each admitting transaction takes a share
lock on the tenant row and checks its status. Worker, recovery and orchestration
paths do not. Reads by the tenant are rejected too, except `GET /v1/tenants/me`,
so that a client can tell suspension from a bad key. Due schedules wait and then
follow their misfire policy.

## Consequences

- Creating a tenant now depends on RabbitMQ. Admission still does not.
- The engine holds a RabbitMQ administrator credential, because RabbitMQ has no
  narrower right to manage users. It is separate from the publisher's and
  optional.
- An abandoned creation stays `provisioning` and keeps its name until someone
  repeats it.
- Rotation takes no idempotency key. After a lost response, rotating again is the
  recovery.
- A client that logged in with the old password but has not finished opening its
  connection may not be listed during a rotation. RabbitMQ allows 10 seconds for
  that handshake. Such a connection could outlive the rotation. Rotate again if
  the old password was compromised.
- The down migration refuses to run.

## Alternatives

- Configuring AMQP-only access with `rabbitmqctl`: needs shell access to the
  broker node from every engine.
- A provisioning worker: adds a daemon and a place to deliver secrets.
- Returning the credentials on replay: requires storing recoverable secrets.
- Setting the acknowledgement policy from the engine: could replace an operator's
  policy on the same queues.
- Revoking keys on suspension: also stops the workers that must drain accepted
  tasks.
