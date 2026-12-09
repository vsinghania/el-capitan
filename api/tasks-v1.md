# Standalone tasks API

Send `Authorization: Bearer <tenant_api_key>` on every request. The credential
determines execution ownership. Task and attempt inspection for another tenant
returns the same 404 as an unknown task.

| Method and path | Result |
| --- | --- |
| `POST /v1/tasks` | Submit a task with `Idempotency-Key`. Returns 202 for a new task and 200 for a matching replay. |
| `GET /v1/tasks/{task_id}` | Read a task, including its input and terminal result when present. |
| `GET /v1/tasks` | List task summaries in ascending ASCII order by task ID. Use `after_id` with the returned `next_after_id`. |
| `GET /v1/tasks/{task_id}/attempts` | List attempts ordered by attempt number. Use `after_number` with the returned `next_after_number`. |

Both lists return `items`, default to 25 and accept a `limit` from 1 through
100. The cursor is exclusive and omitted at the end. Task summaries omit
inputs and results. An existing task with no attempts returns an empty array.

## Submit an exact version

Use `application/json` and a visible ASCII idempotency key of 1–128 characters.
An optional `X-Correlation-ID` follows the same format. The engine generates an
opaque correlation ID when omitted. Both accepted and replayed responses
include the task URI in `Location` and return its original correlation ID.

```json
{
  "definition": {"scope":"global","name":"data.sha256","version":1},
  "input": {"value":"hello"},
  "execution_policy": {"max_attempts":2,"attempt_timeout_ms":10000}
}
```

Scope defaults to `tenant`. The reference supplies a name and positive exact
version. Global references resolve only in the system registry. The registry
version supplies input validation and the base policy. Overrides may set
`max_attempts`, `attempt_timeout_ms`, `retry_base_ms` and `retry_cap_ms`.
The engine validates the complete policy against operator limits and stores it
on the task. Input may be any JSON value admitted by the schema. The body is
limited to 68 KiB and input to 64 KiB before and after canonicalization. Unknown
fields and duplicate JSON keys are rejected.

Replay identity includes definition scope, name, version, canonical input and
explicit policy fields. JSON object ordering and whitespace are normalized.
Array order and number tokens remain significant. A key reused with different
content in the same tenant returns 409 `idempotency_conflict`. A matching replay
returns the original task and its current state even after policy limits change.

A task and its initial dispatch commit together in PostgreSQL. The task starts
queued and can be accepted while RabbitMQ is offline or while compatible
workers are absent. Workers may claim the task before the client reads the
acceptance response. The task's `definition_version_id`, input, and effective
policy stay fixed across retries.

## Outcomes

`queued`, `running`, `retry_wait`, `succeeded` and `failed` describe current
execution state. Results appear on success. A failed task has a sanitized
`error_code`. During retry backoff the next eligibility time is published as
`next_eligible_at`. The attempt history retains individual failure causes when
the task reports `attempts_exhausted`. [Worker protocol](worker-v1.md)

Invalid HTTP requests return 400, missing or inaccessible resource identities
return 404, an oversized body returns 413, and unsupported media types return
415. Input schema or policy violations return 422 with `invalid_input` or
`invalid_policy`. Errors use the shared `{"error":{"code":"…","message":"…"}}`
envelope.

## Go client

```go
client, err := workflow.NewClient(workflow.ClientOptions{
    Endpoint: "http://127.0.0.1:8080",
    APIKey:   os.Getenv("WORKFLOW_API_KEY"),
})
if err != nil {
    return err
}

accepted, created, err := client.SubmitTask(ctx, workflow.SubmitTaskRequest{
    IdempotencyKey: "sha256-demo",
    Definition: workflow.DefinitionReference{
        Scope: workflow.GlobalScope, Name: "data.sha256", Version: 1,
    },
    Input: json.RawMessage(`{"value":"hello"}`),
})
```

Use `GetTask(ctx, accepted.ID)`, `ListTasks(ctx, options)`, and
`ListTaskAttempts(ctx, accepted.ID, options)` to inspect state. After an
uncertain submission response, reuse the exact request and key.
