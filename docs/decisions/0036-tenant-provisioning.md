# ADR 0036 — Tenant provisioning and lifecycle

Accepted. Replaces the manual broker setup of
[ADR 0021](0021-tenant-standalone-execution.md) for new tenants and the per-run
credentials of [ADR 0030](0030-development-demo.md). [ADR 0039](0039-tenant-broker-credential-retrieval.md)
now stores the issued password encrypted.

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

**One broker user per attempt.** RabbitMQ has no conditional writes, and a
request that failed or timed out here may still take effect there at any later
time. No lease or delay on this side can exclude that. So each attempt records and
creates its own user, `wfe-tenant-<tenant_id>.<attempt_id>`, with its own password.
Only an attempt whose writes were all confirmed returns credentials. A late write
from any other attempt can only reach a user whose password nobody received. The
next attempt deletes the user of the one before. The password is never stored.

**A current and a pending username.** The broker account holds the user that was
issued last and at most one candidate. An attempt first deletes the pending user of
an unfinished attempt and clears it only once RabbitMQ confirmed the deletion. It
then records its own candidate, before the first write to RabbitMQ. The final
commit makes that candidate current. Each of these changes requires the lease, and
none overwrites another pending name. If the deletion fails, the attempt ends
without a new user, so an outage never leaves more than one behind.

**New users only.** Usernames are unique, and RabbitMQ must report each write as a
creation. The engine changes and deletes only users that it recorded first.

**Verified, not assumed.** The engine reads back the user and its permissions.

**One policy owned by the deployment.** The acknowledgement timeout of all ready
queues comes from a single named policy. `scripts/worker-ack-timeout.sh` installs it
and the engine only checks it. The policy must outrank every other queue policy in
the virtual host. RabbitMQ then applies it to each ready queue, whatever patterns the
other policies have, so the guarantee covers queues that do not exist yet. An
unrelated policy with a higher priority is therefore refused as well. Setting the
policy remains a deployment task, because RabbitMQ applies only one policy per queue
and another one may exist.

**Rotation ends old access.** RabbitMQ keeps connections open after a password
change, and lets a login finish that had already sent the old password. It checks
permissions by username when it opens a connection. Rotation therefore creates the
new user, deletes the old one for good and closes its connections. From the
deletion on, RabbitMQ itself refuses unfinished logins, so the handshake timeout
does not matter. Only connections that were already open remain. Rotation succeeds
once none has been listed for one second. RabbitMQ usually lists a connection
within milliseconds of opening it. If that cannot be confirmed in time, the
rotation stays pending and returns an error.

**Suspension stops admission only.** Each admitting transaction takes a share
lock on the tenant row and checks its status. Worker, recovery and orchestration
paths do not. Reads by the tenant are rejected too, except `GET /v1/tenants/me`,
so that a client can tell suspension from a bad key. The scheduler checks the status
before it evaluates an occurrence, so a suspended schedule is neither advanced nor
paused. Due occurrences wait and then follow their misfire policy.

## Consequences

- Creating a tenant now depends on RabbitMQ. Admission still does not.
- The engine holds a RabbitMQ administrator credential, because RabbitMQ has no
  narrower right to manage users. It is separate from the publisher's and
  optional.
- An abandoned creation stays `provisioning` and keeps its name until someone
  repeats it.
- Rotation takes no idempotency key. After a lost response, rotating again is the
  recovery.
- A tenant's broker username changes with every rotation. Tools must read it from
  the tenant instead of deriving it.
- A late write can leave an unused user in RabbitMQ. It gives no access, because
  nobody knows its password.
- Revocation is as complete as RabbitMQ's list of open connections. A connection
  opened just before the deletion and listed more than a second later, or one on a
  cluster node that is unreachable at the time, could keep consuming until it
  ends.
- The down migration of schema 15 refuses to run. Schema 16 can be reversed.

## Alternatives

- Configuring AMQP-only access with `rabbitmqctl`: needs shell access to the
  broker node from every engine.
- One stable username per tenant: a delayed write could restore an old password,
  and an unfinished login could complete once the user exists again. Both were
  excluded only by waiting for limits that the engine cannot verify.
- Storing the pending password encrypted, so that attempts share it: needs another
  key to manage and does not stop writes from an earlier rotation.
- A table with every user that an attempt recorded, as in schema 15: it could hold
  several unfinished users, although attempts run one at a time and each cleans up
  first.
- A provisioning worker: adds a daemon and a place to deliver secrets.
- Returning the credentials on replay: requires storing recoverable secrets.
- Selecting the effective policy for a sample queue name, as the first version did:
  proves nothing about other names, and copies RabbitMQ's pattern matching.
- Setting the acknowledgement policy from the engine: could replace an operator's
  policy on the same queues.
- Revoking keys on suspension: also stops the workers that must drain accepted
  tasks.
