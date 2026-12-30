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
  "execution_policy": {"max_attempts":2,"attempt_timeout_ms":10000,"task_timeout_ms":15000}
}
```

Scope defaults to `tenant`. The reference supplies a name and positive exact
version. Global references resolve only in the system registry. The registry
version supplies input validation and the base policy. Overrides may set
`max_attempts`, `attempt_timeout_ms`, `task_timeout_ms`, `retry_base_ms`, `retry_cap_ms` and `max_suspensions`.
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

## Overall task timeout

Set `task_timeout_ms` to a positive whole number of milliseconds up to the
operator's `MAX_TASK_TIMEOUT` (default 24 hours, or 86,400,000 ms). A submission
or workflow node may shorten or extend the definition's default. With both
fields omitted the task has no overall deadline. Task inspection returns the
effective value in `execution_policy` when configured.

PostgreSQL starts the clock once when a task first becomes eligible. For
standalone tasks and runnable workflow roots this happens at admission.
Dependents start when their inputs resolve and they enter the queue. The
budget includes queueing, execution, recovery and retry backoff. A committed
suspension pauses the budget until resume. For example, a task that uses 20
seconds of a 60-second budget before a five-minute suspension resumes with 40
seconds left. Queueing after resume counts immediately. Each suspension excludes
only its own wait. Replays preserve the committed deadline.

This behavior requires the [schema 13 engine](../docs/configuration.md#upgrade-to-schema-13).
With schema 12, suspension consumes the overall budget.

Each attempt gets the earlier of its own deadline and the task deadline.
For example, three 60-second attempts under a 90-second task budget share
those 90 seconds, including any wait between attempts. An earlier attempt
timeout can still trigger a retry. When the overall deadline passes, the engine
rejects new claims, renewals, checkpoints, suspensions and completions.
It records `failed` with `task_timeout`, even with retries left. Recovery can
finalize the task after the deadline. A previously committed outcome stays
replayable.

The worker receives the capped deadline and signals cancellation locally.
Handlers must cooperate with cancellation and make external effects idempotent.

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
client, err := elcapitan.NewClient(elcapitan.ClientOptions{
    Endpoint: "http://127.0.0.1:8080",
    APIKey:   os.Getenv("WORKFLOW_API_KEY"),
})
if err != nil {
    return err
}

accepted, created, err := client.SubmitTask(ctx, elcapitan.SubmitTaskRequest{
    IdempotencyKey: "sha256-demo",
    Definition: elcapitan.DefinitionReference{
        Scope: elcapitan.GlobalScope, Name: "data.sha256", Version: 1,
    },
    Input: json.RawMessage(`{"value":"hello"}`),
    ExecutionPolicy: &elcapitan.TaskDefinitionPolicyOverrides{TaskTimeoutMS: new(int64(15000))},
})
```

Use `GetTask(ctx, accepted.ID)`, `ListTasks(ctx, options)`, and
`ListTaskAttempts(ctx, accepted.ID, options)` to inspect state. After an
uncertain submission response, reuse the exact request and key.

## Suspensions

A handler can leave a task waiting for external input. The attempt ends with
status `suspended` and its lease becomes inactive. The same task ID is queued
when an external consumer resumes the relevant suspension.

Task inspection reports `attempt_count`, `failure_count`, `suspension_count`,
`checkpoint_revision`, optional `checkpoint_updated_at`, and
`has_pending_resume`. The effective limit is in
`execution_policy.max_suspensions`. A suspended task exposes its current
`suspension` metadata and the exact task response includes its request.
Use `GET /v1/tasks?status=suspended` to find waiting tasks.

| Method and suffix after `/v1/tasks/{task_id}` | Purpose |
| --- | --- |
| `GET /suspensions` | History summaries with `limit` (default 25, maximum 100) and an exclusive `after_number` cursor. |
| `GET /suspensions/{suspension_id}` | Exact record with snapshot, request, optional dynamic schema, resume input and lifecycle timestamps. |
| `POST /suspensions/{suspension_id}/resume` | Body `{"input": <JSON value>}`. Returns the committed dispatch ID. |
| `POST /suspensions/{suspension_id}/terminate` | Body `{"reason":"abandoned"}`. Fails the task with `suspension_terminated`. |

Resume and termination require one `Idempotency-Key` and return HTTP 200 on
commit or matching replay. Replays use the same key and content for the exact
suspension. Competing or expired operations return 409. A missing or inaccessible
task or suspension returns 404. Input may be explicit JSON null and is limited
to 64 KiB. Invalid inputs return 422 and leave the suspension waiting. Both the
registered schema and the suspension-specific schema apply when present.
Termination reasons are limited to 4 KiB. The worker can set an independent
suspension timeout. At its expiry, fresh resume and termination requests
conflict and recovery fails the task with `suspension_timeout`. With no
suspension timeout, the task can wait indefinitely for resume or termination.
Expiration and termination create no attempt or dispatch.

Resume commits the new dispatch before publication. It succeeds with PostgreSQL
available while RabbitMQ is offline. A replacement worker receives pending
input until its handler explicitly acknowledges that input through a
checkpoint or another suspension. History retains the original input and its
acknowledgement timestamp. Consumers can poll the inspection APIs and manage
human authorization in their own application.

The Go client exposes `ListTaskSuspensions`, `GetTaskSuspension`, `ResumeTask`
and `TerminateTaskSuspension`. [Two-interaction example](../sdk/go/examples/planning-worker/README.md)

## Workflow ownership

Workflow-owned tasks include `workflow_run_id` in inspection. The task list
accepts `status=blocked` and `status=skipped`. Blocked and skipped tasks have
zero attempts and omit unresolved input. A resolved JSON null appears as
`"input": null`. A skipped task has no dispatch or execution lease and reports
`dependency_failed`. A task that fails during input preparation has zero
attempts and reports `input_mapping_failed` or `invalid_task_input`.
[Workflow run API](workflow-runs-v1.md)

## Public SDK retries

The Go and TypeScript public clients automatically replay an eligible read
or keyed mutation after an eligible transient HTTP failure. A submission
reuses its original `Idempotency-Key`, correlation header and request body.
The API returns the retained resource when the same key and semantic request
committed earlier. Keep the original application operation and key across
process restarts. A transport failure can occur after the engine commits.
Durable execution retry policy governs handler attempts independently.
[Go client options](../sdk/go/README.md#public-http-retries)
[TypeScript client options](../sdk/typescript/README.md#retries-and-errors)
