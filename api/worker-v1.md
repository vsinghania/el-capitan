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
| `/v1/workers/complete` | `worker_id`, `task_id`, `attempt_id`, positive integer `fencing_token`, and either `result` or `error_code` | `204` |

An assignment carries `job_id`, `task_id`, `attempt_id`, `type`, `input`,
`correlation_id`, `fencing_token` and an RFC 3339 `deadline_at`. A claim replay
for the same request ID and worker returns the original assignment only while it
can still execute. The ID is scoped to the dispatch. A different request for an
already claimed dispatch, a task/type mismatch or an unknown dispatch receives
`204`. On an uncertain response, retry the original claim without changing its
identity.

A result is a JSON value of up to 64 KiB, validated against the immutable task
output schema. Matching JSON results ignore object key order and whitespace and preserve
array order and number tokens. The only worker failure code in phase 3 is
`handler_failed`.
The SDK also reports malformed, oversized or schema-invalid handler results as
`handler_failed`. Handler error strings and panic values remain on the worker
side. A matching completion replay returns `204`. A mismatched or expired
owner, or a different outcome for a committed attempt, receives `409`.

Errors carry `{"error":{"code":"...","message":"..."}}`. `400 invalid_request`
means an invalid body or unknown registration type. `413 payload_too_large`
means the body exceeded its limit. `415 unsupported_media_type` means the
content type is unsupported. `422 invalid_result` means the result failed
validation. `409 stale_owner` means the completion cannot change engine state.
Transport failures, `429` and `5xx` can be retried with the identical request
within the delivery or ownership window. The SDK holds a handler slot until the
handler returns, including after its deadline. On shutdown it stops new claims,
allows up to five seconds of handler drain and then cancels remaining contexts.

## Inspection

`GET /v1/jobs/{id}` includes `result` on success or `error_code` on failure.
`GET /v1/jobs/{id}/attempts` returns `{"attempts":[...]}` ordered by attempt
number. Each entry has `id`, `number`, `worker_id`, `fencing_token`, `status`,
`started_at`, `deadline_at`, and when present `finished_at` and `error_code`.
Known jobs without attempts return an empty array. Unknown jobs return `404`.
