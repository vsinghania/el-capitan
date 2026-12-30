# Worker protocol v1

Each worker instance belongs to one authenticated tenant. Worker IDs are
unique among live workers of that tenant. A process may run independent
workers with different credentials. Worker API keys and RabbitMQ credentials
are issued separately. [Provisioning](administration-v1.md#provision-a-tenant)

## Registration and HTTP ownership

Send `Authorization: Bearer <tenant_api_key>` and `Content-Type: application/json`
on all POST endpoints. Registration, claim, heartbeat and completion requests
are limited to 96 KiB of strict JSON. Checkpoint and suspension have larger
operation-specific limits.
Unknown or duplicate fields, including a supplied execution tenant ID, are
rejected. Durable identifiers allow 1–128 ASCII letters, digits, underscores
and hyphens. Definition version IDs returned for execution use up to 100.

| Path | Request | Success |
| --- | --- | --- |
| `/v1/workers/register` | `worker_id` and 1–32 distinct `capabilities` | 200 with the tenant and resolved subscriptions |
| `/v1/workers/claim` | `worker_id`, `request_id`, `dispatch_id`, `task_id`, `definition_version_id` | 200 with an assignment, or 204 for an obsolete or inaccessible dispatch |
| `/v1/workers/heartbeat` | `worker_id`, `task_id`, `attempt_id`, positive `fencing_token` | 200 with renewed timing |
| `/v1/workers/complete` | Same ownership fields as heartbeat and either `result` or `error_code` | 204 for a committed or replayed outcome |
| `/v1/workers/checkpoint` | Ownership, operation identity, expected revision and state | 200 with the committed checkpoint revision |
| `/v1/workers/suspend` | Ownership, operation identity, expected revision, checkpoint and request | 200 with a suspension ID or committed terminal outcome |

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
dispatch returns the same attempt, current checkpoint and pending input,
and fresh relative timing while ownership is valid. The outbox publication marker may arrive after the claim.

## RabbitMQ delivery

The [task-ready JSON Schema](schemas/task-ready-v1.json) defines the notification
body. Its AMQP metadata defines the message size and content type, queue and
exchange names, and declaration arguments. Both Go implementations derive their
constants from this schema.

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

Only the authenticated HTTP claim supplies the input and execution authority.
A worker holds the notification while it owns the assignment and settles it on
the channel that delivered it.

| Case | Settlement |
| --- | --- |
| Malformed or misrouted notification | Reject without requeue, which quarantines it. |
| Claim returns 204 because the dispatch is obsolete, already owned or terminal | ACK immediately. No handler runs. |
| Temporary or uncertain claim failure | Retry the same request ID within the claim window, then reject with requeue under the delivery limit. |
| Claim returns an assignment | Run the handler, report the outcome, stop lease renewal, ACK, then release the execution slot. |
| Handler failure, suspension, deadline or lost ownership | Finish the lifecycle, then ACK. The engine creates a new dispatch for any retry. |
| Outcome still ambiguous after its replay window | ACK. Lease recovery resolves the attempt. |
| Intake stops before the claim is confirmed | Return the notification to the queue. |

An ACK releases delivery capacity. It does not report task success, and a failed
ACK never repeats the handler. RabbitMQ redelivers a notification whose
connection was lost. While the attempt is live or after it ends, the claim
returns 204 and the notification is discarded. A crashed worker's task recovers
through lease expiry and a new dispatch, not through redelivery.

### Execution capacity

Both SDKs give each subscription its own execution slots. A subscription is one
tenant, definition version and worker instance. `concurrency_per_subscription`
in TypeScript and `ConcurrencyPerSubscription` in Go set the slot count, one by
default. Subscriptions multiplied by that value cannot exceed 64. Idle slots are
not lent to other subscriptions.

The SDK sets the consumer prefetch to the same value, so a saturated worker
receives nothing more. Further notifications stay in RabbitMQ for any worker
that frees a slot.

A reconnect is the one exception. Assignments from the lost connection keep
their slots, and the new consumer can receive up to one prefetch window behind
them. Those notifications are not claimed until a slot is free, and they are
dropped if that connection is also lost.

RabbitMQ limits how long a notification can stay unacknowledged. Raise that
limit before running these workers.
[Acknowledgement timeout](../docs/operations.md#rabbitmq-acknowledgement-timeout)

## Lease timing and completion

Claim and heartbeat responses carry `lease_expires_at` and `deadline_at` as
RFC 3339 timestamps and `lease_remaining_ms` and `deadline_remaining_ms` as
nonnegative integers. Anchor relative timings to the monotonic request start
to account for the round trip. PostgreSQL time is sampled after acquiring the
task lock. Renewal preserves an existing longer lease and cannot extend the
absolute deadline. The assignment deadline is the earlier of the attempt
timeout and any [overall task deadline](tasks-v1.md#overall-task-timeout).
Recovery records `timed_out` on a deadline-expired attempt and `task_timeout`
on the task when its overall budget is exhausted.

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
| `retryable_failure` | Retry if the saved failure budget permits. |
| `permanent_failure` | Terminal failure, including `elcapitan.Permanent(err)`. |
| `invalid_result` | Terminal failure for malformed, oversized or schema-invalid output. |
| `handler_panicked` | Terminal failure when the SDK recovers a panic. |
| `handler_failed` | Terminal failure for existing protocol clients that classify errors generically. |

Workers of a [suspended tenant](administration-v1.md#suspend-and-reactivate-a-tenant)
keep using these operations to finish accepted work.

Expired and revoked tenant API keys receive 401 on subsequent requests. A
401 from registration, claim, heartbeat or completion ends the SDK worker
with `elcapitan.ErrWorkerAuthentication`. The SDK stops intake, cancels its
handler contexts, and closes its broker subscriptions within the configured
shutdown bound. It cancels the broker consumers and returns unclaimed
deliveries for healthy workers. Normal shutdown keeps the channel open so that
draining assignments can ACK on it. If the broker stops accepting data, the SDK
closes the connection shortly after the drain period and leaves recovery to the
engine. With RabbitMQ 4.4, returning these deliveries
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

## Checkpoints and suspension

Assignments carry `checkpoint_revision`, `failure_count`, `max_attempts`,
`suspension_count` and `max_suspensions`. An absent checkpoint is revision
zero and omits `checkpoint`. A committed JSON null checkpoint includes
`"checkpoint": null`. A `pending_resume` envelope has a `suspension_id` and
`input` even when the input is JSON null.

Both new endpoints require the same fenced ownership tuple as heartbeat,
an `operation_id`, and an `expected_checkpoint_revision`. Use a fresh
operation ID for each new write and retain the original request on retries.

- Checkpoint body adds `state` and optional `consume_resume_input`. The
  response includes the committed `checkpoint_revision`. The state limit is
  256 KiB and the endpoint body limit is 260 KiB. A schema or acknowledgement
  failure returns 422 and leaves the attempt running. Matching replay of the
  latest checkpoint returns its revision. A superseded write or conflicting
  replay returns 409. This operation preserves both lease and deadline.
- Suspension body adds `checkpoint`, `request`, optional `timeout_ms`,
  optional `resume_input_schema` and optional `consume_resume_input`. The
  checkpoint limit is 256 KiB, request and dynamic schema are limited to
  64 KiB each, and the endpoint body limit is 388 KiB. Omit the timeout for
  indefinite waiting. On schema 13, the overall task budget pauses on
  successful suspension and continues when the task is queued on resume.
  If the task has pending resume input, a new suspension
  must set `consume_resume_input` so acknowledgement and suspension commit
  together.

Successful suspension returns `{"suspension_id":"..."}`. An authorized
attempt that commits a terminal rejection returns `{"error_code":
"invalid_suspension"}` or `{"error_code":"suspension_budget_exhausted"}`
in a 200 response so the worker can reconcile the outcome. Retrying the
same committed suspension returns the original ID or terminal code even
after subsequent execution. Other conflicting or stale writes return 409.
Both operations terminate SDK consumption on HTTP 401.

A Go handler returns `elcapitan.Success(output), nil`,
`elcapitan.Suspend(suspension), nil`, or an empty `elcapitan.HandlerResult`
with an error. Use `task.Checkpoint(ctx, request)` to persist recoverable
application state during execution. The SDK shares revision tracking across
task copies and retries the same request within bounded contexts. An
unreconciled revision blocks further checkpoints and suspension on that
attempt. Once the checkpoint operation has drained, a valid owner can still
submit ordinary success or failure completion. [SDK example](../sdk/go/examples/planning-worker/README.md)

## Numeric values and JSON documents

Definition versions and pagination cursors, fencing tokens and checkpoint
revisions use signed 64-bit JSON integers. Duration fields carry integer
milliseconds, and timestamps use RFC 3339. A client must preserve the exact
integer token when it replays an ownership or checkpoint operation. Go decodes
these fields as `int64`. The TypeScript protocol codec preserves original JSON
number tokens and can convert an integer token to checked `bigint`.

Application documents can contain any JSON value allowed by its task or workflow
schema. Missing and explicit null have different meanings. A completion with
`"result": null` supplies a result, while a completion without `result`
must supply `error_code`. Server request decoders reject duplicate members and
apply depth and body limits before execution.

## TypeScript worker

The private Node.js SDK exposes `ElCapitanWorker`, `WorkerOutcome` and a
pinned `Sha256Handler`. It uses the same queues, fenced request identities
and checkpoint lifecycle as the Go worker. TypeScript handlers receive an
`AbortSignal`, and callers control intake shutdown through a separate
signal. Native asynchronous execution keeps ownership checks independent of
broker reconnect. An event-loop stall can delay timers, so each new durable
operation also checks the monotonic ownership bound at initiation.
[TypeScript worker usage](../sdk/typescript/README.md#run-a-typescript-worker)
