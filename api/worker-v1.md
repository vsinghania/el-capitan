# Worker protocol v1

The engine owns RabbitMQ topology and PostgreSQL state. Workers need a base HTTP
URL, AMQP URL, unique worker ID per live process and one handler per supported
task type. The initial deployment assumes trusted local peers.

## RabbitMQ delivery

The service declares durable quorum queues named `workflow.v1.ready.<task_type>`
and a durable quorum queue named `workflow.v1.quarantine`. It publishes persistent
messages via the default exchange using the ready queue as the routing key,
mandatory routing and publisher confirms. Ready queues dead-letter to the
quarantine queue on rejection or when their 20-delivery limit is exhausted.

The JSON notification is at most 1 KiB. AMQP content type is `application/json`;
message ID equals `dispatch_id`.

```json
{"version":1,"dispatch_id":"01-dispatch","task_id":"01-task","type":"demo.sum.v1"}
```

Workers acknowledge after a committed claim or a definitive obsolete response.
They reject malformed or misrouted messages without requeue. An uncertain claim
can be retried on the same delivery with the same request ID. A broker reconnect
can redeliver unacknowledged work. Workers do not periodically claim available
work.

## HTTP requests

All three operations are POST with `application/json`. Unknown or duplicate
fields, invalid UTF-8 and trailing JSON are rejected. Worker and durable IDs
contain 1–128 ASCII letters, digits, underscores or hyphens. Task types contain
1–128 ASCII letters, digits, periods, underscores or hyphens, begin with a letter
or digit and end in a version such as `.v1`. Each request has a 96 KiB body limit.

| Path | Request | Success |
| --- | --- | --- |
| `/v1/workers/register` | `worker_id`, `types` (1–32 distinct registered task types) | `204` |
| `/v1/workers/claim` | `worker_id`, `request_id`, `dispatch_id`, `task_id`, `type` | `200` assignment or `204` obsolete |
| `/v1/workers/heartbeat` | `worker_id`, `task_id`, `attempt_id`, positive integer `fencing_token` | `200` timing |
| `/v1/workers/complete` | Same ownership fields as heartbeat, and exactly one of `result` or `error_code` | `204` |

An assignment carries `job_id`, `task_id`, `attempt_id`, `type`, `input`,
`correlation_id`, `fencing_token`, `heartbeat_interval_ms` and the same timing
fields as a heartbeat response. Claim replays for the same worker and request ID
return the original assignment with refreshed timing while both ownership
clocks are valid. The request ID is scoped to the dispatch. A different request
for an already claimed dispatch, an older generation, a task/type mismatch or an
unknown dispatch receives `204`. Retry an uncertain claim using its original
identity. The published outbox marker can arrive after claim.

### Ownership timing

Claim and heartbeat responses carry `lease_expires_at` and `deadline_at` as
RFC 3339 timestamps plus `lease_remaining_ms` and `deadline_remaining_ms` as
nonnegative integers. The service samples time from PostgreSQL while holding the
task lock. Use the relative timings for decisions and anchor them to the local
monotonic request start to account for the full round trip. A heartbeat can
extend the lease only before both clocks expire. Renewals preserve an existing
longer lease when service configuration changes and cannot extend the fixed
deadline. Zero remaining milliseconds gives a caller no usable time.

The SDK renews throughout execution, during completion retries and during its
bounded shutdown drain. It retries transient transport errors, `429` and
`5xx` with jitter while conservative local ownership remains. A stale-owner
response or an unconfirmed lease cancels the handler context. An occupied slot
stays occupied until its handler returns or the worker exits. After the
configured drain (five seconds by default) the SDK cancels contexts and joins
the heartbeat goroutines. Go handlers that ignore cancellation can keep running
until they return or their process exits. Preserve idempotency or fencing of
external effects using the stable task identity.

### Completion and failures

A result is a JSON value of up to 64 KiB, validated against the immutable task
output schema. Matching JSON results ignore object key order and whitespace and
preserve array order and number tokens. Matching committed completion replays
return `204`, including after expiry or reassignment. Stale fresh completions
and conflicting replays return `409`. The attempt deadline wins if both clocks
expire when sampled. Recovery records expiry before scheduling any retry.

| Completion code | Effect |
| --- | --- |
| `retryable_failure` | Ordinary SDK handler error. Retry while attempts remain. |
| `permanent_failure` | Explicit `workflow.Permanent(err)`. End the job. |
| `invalid_result` | Malformed, oversized or schema-invalid result. End the job. |
| `handler_panicked` | Recovered handler panic. End the job. |
| `handler_failed` | Legacy Phase 3 failure code. End the job and preserve replay behavior. |

Error envelopes carry `{"error":{"code":"...","message":"..."}}`. `400 invalid_request`
covers an invalid request or registration. `413 payload_too_large` covers
body size. `415 unsupported_media_type` requires JSON. `422 invalid_result`
indicates a result validation failure and leaves the attempt available for a
definitive failure response from its valid owner. `409 stale_owner` means the
operation cannot change execution state. Handler errors, panic values and
infrastructure diagnostics are absent from protocol responses.

Upgrade the service and workers together after stopping Phase 3 processes and
running migration 4. The v1 notification payload and existing request formats
remain valid. Old workers never renew the shorter Phase 4 leases. The new SDK
requires timing fields from the upgraded service.

## Inspection

`GET /v1/jobs/{id}` includes `result` on success, `error_code` on failure, and
`next_eligible_at` during `retry_wait`. Exhausted retryable outcomes use
`attempts_exhausted` at the job level. The attempt history retains the cause.
`GET /v1/jobs/{id}/attempts` returns `{"attempts":[...]}` ordered by attempt
number. Entries include `id`, `number`, `worker_id`, `fencing_token`,
`status`, `started_at`, `deadline_at`, `lease_expires_at` and, when present,
`last_heartbeat_at`, `finished_at` and `error_code`. Recovered attempts use
`lease_expired` or `timed_out` for both status and error code. Known jobs
without attempts return an empty array. Unknown jobs return `404`.
