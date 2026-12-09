# Worker protocol v1

Each worker instance belongs to one authenticated tenant. Worker IDs are
unique among live workers of that tenant. A process may run independent
workers with different credentials. Worker API keys and RabbitMQ credentials
are issued separately. [Provisioning](administration-v1.md#provision-rabbitmq-workers)

## Registration and HTTP ownership

Send `Authorization: Bearer <tenant_api_key>` and `Content-Type: application/json`
on all four POST endpoints. Each request is limited to 96 KiB of strict JSON.
Unknown or duplicate fields, including a supplied execution tenant ID, are
rejected. Durable identifiers allow 1–128 ASCII letters, digits, underscores
and hyphens. Definition version IDs returned for execution use up to 100.

| Path | Request | Success |
| --- | --- | --- |
| `/v1/workers/register` | `worker_id` and 1–32 distinct `capabilities` | 200 with the tenant and resolved subscriptions |
| `/v1/workers/claim` | `worker_id`, `request_id`, `dispatch_id`, `task_id`, `definition_version_id` | 200 with an assignment, or 204 for an obsolete or inaccessible dispatch |
| `/v1/workers/heartbeat` | `worker_id`, `task_id`, `attempt_id`, positive `fencing_token` | 200 with renewed timing |
| `/v1/workers/complete` | Same ownership fields as heartbeat and either `result` or `error_code` | 204 for a committed or replayed outcome |

The engine resolves every capability in the authenticated tenant's registry
scope. A capability specifies scope, name, and exact positive version. Omitted
scope means tenant-private. Unknown or inaccessible versions return 404.
Registration leaves definitions and worker membership unchanged.

```json
{
  "worker_id":"processor-01",
  "capabilities":[
    {"scope":"global","name":"data.sha256","version":1},
    {"scope":"tenant","name":"repository.parse","version":2}
  ]
}
```

The response includes `tenant_id` and an ordered `subscriptions` array.
Each subscription has `definition` with normalized scope, name and version,
`definition_version_id`, `content_hash` and `queue`. The Go SDK matches
handlers by the full definition reference, validates each subscription, and
checks configured hashes before opening AMQP subscriptions.

An assignment carries `task_id`, `attempt_id`, `definition_version_id`,
`input`, `correlation_id`, `fencing_token`, `heartbeat_interval_ms`, and timing
fields. A claim must match the task's tenant, current dispatch and definition
version. Replaying the same worker and claim request against the same current
dispatch returns the original assignment with fresh relative timing while
ownership is valid. The outbox publication marker may arrive after the claim.

## RabbitMQ delivery

A shared virtual host holds `workflow.v1.ready.<tenant_id>.<definition_version_id>`
quorum queues, a `workflow.v1.dlx.<tenant_id>` direct exchange and a
`workflow.v1.quarantine.<tenant_id>` quorum queue per execution tenant.
Publisher and SDK declare compatible durable topology lazily per channel.
Rejection or exhausting the 20-delivery limit dead-letters the notification.
The engine publisher uses persistent messages, mandatory routing and broker
confirms.

The notification is at most 1 KiB. Set AMQP content type to `application/json`
and message ID to the dispatch ID.

```json
{"version":1,"tenant_id":"01-tenant","dispatch_id":"01-dispatch","task_id":"01-task","definition_version_id":"01-contract"}
```

Workers ACK after a committed claim or a definitive obsolete response. They
reject malformed or misrouted messages without requeue. For an uncertain
claim, retry the same request ID while handling the delivery. A reconnect can
redeliver an unacknowledged notification. Only the authenticated HTTP claim
supplies the input and execution authority.

## Lease timing and completion

Claim and heartbeat responses carry `lease_expires_at` and `deadline_at` as
RFC 3339 timestamps and `lease_remaining_ms` and `deadline_remaining_ms` as
nonnegative integers. Anchor relative timings to the monotonic request start
to account for the round trip. PostgreSQL time is sampled after acquiring the
task lock. Renewal preserves an existing longer lease and cannot extend the
absolute deadline. Recovery records the deadline reason when both clocks have
expired.

The SDK renews leases while running the handler and delivering a completion.
Loss of ownership cancels the handler context. Once completion delivery
starts, the SDK can replay the same completion for up to 15 seconds subject to
the worker shutdown deadline, even if a heartbeat reports stale ownership.
The server checks ownership for a new completion and returns 409
`stale_owner` if it is expired, fenced, or inaccessible. An identical
committed completion returns 204 even after reassignment. The SDK drains for
five seconds by default on shutdown. Handler code that ignores cancellation
may continue running in the process, so protect external effects using
idempotency or fencing.

A result is at most 64 KiB of valid JSON and is checked against the pinned
output schema. Result replay normalizes object order and whitespace but
preserves number tokens and array order. A 422 `invalid_result` leaves a valid
owner able to report a definitive failure. Use one of these sanitized codes:

| Completion code | Effect |
| --- | --- |
| `retryable_failure` | Retry if the saved attempt budget permits. |
| `permanent_failure` | Terminal failure, including `workflow.Permanent(err)`. |
| `invalid_result` | Terminal failure for malformed, oversized or schema-invalid output. |
| `handler_panicked` | Terminal failure when the SDK recovers a panic. |
| `handler_failed` | Terminal failure for existing protocol clients that classify errors generically. |

Expired and revoked tenant API keys receive 401 on subsequent requests. A
401 from registration, claim, heartbeat or completion ends the SDK worker
with `workflow.ErrWorkerAuthentication`. The SDK stops intake, cancels its
handler contexts, and closes its broker subscriptions within the configured
shutdown bound. It cancels the broker consumers and returns outstanding
deliveries for healthy workers. With RabbitMQ 4.4, returning these deliveries
with a requeued nack preserves their quorum delivery budget. If the broker
cannot complete that exchange within the bound, closing the connection
returns unacknowledged deliveries under the broker's normal delivery-limit
rules. Previously claimed work retains its existing lease and recovery
rules. Start a new worker with a replacement key after resolving the
credential failure.
[RabbitMQ quorum delivery counts](https://www.rabbitmq.com/docs/quorum-queues#when-is-delivery-count-incremented)

Operational failures use the shared error envelope with sanitized messages.
[OpenAPI](openapi.json) · [Task and attempt inspection](tasks-v1.md)

Phase 2 changes the prerelease v1 worker wire and SDK contracts. Start the new
server and SDK together using the consolidated baseline.
[Migration and initialization](../docs/configuration.md)
