# Workflow runs v1

Use a tenant API key as a bearer token. Each run, runtime node and task has a
stable ID. The workflow input and mappings are JSON values, including explicit
null when permitted by the applicable schema.

| Method | Path | Result |
| --- | --- | --- |
| POST | `/v1/workflow-runs` | Admit or replay a workflow run |
| GET | `/v1/workflow-runs` | List compact run summaries in ID order |
| GET | `/v1/workflow-runs/{run_id}` | Read the workflow input, schemas, output mapping and run state |
| GET | `/v1/workflow-runs/{run_id}/nodes` | List node identities, task identities, current task statuses and direct predecessor keys |
| GET | `/v1/workflow-runs/{run_id}/nodes/{node_key}` | Inspect one node, including its input mapping |

## Submit a workflow

Send JSON with an `Idempotency-Key` and either an exact registered reference
or an inline definition. An optional `X-Correlation-ID` is recorded on the run
and its tasks. A registered submission looks like this.

```json
{
  "definition": {"name": "repository-analysis", "version": 2},
  "input": {"repository": "example/service"}
}
```

An anonymous submission uses the same node, schema and mapping contract as
workflow registration. The inline object has no registered name.

```json
{
  "inline_definition": {
    "nodes": [
      {
        "key": "digest",
        "kind": "task",
        "definition": {"scope": "global", "name": "data.sha256", "version": 1},
        "input": {"$ref": {"source": "workflow_input", "pointer": ""}}
      }
    ],
    "output": {"$ref": {"source": "node_output", "node": "digest", "pointer": ""}}
  },
  "input": {"value": "hello"}
}
```

A new run returns HTTP 202. An identical committed replay returns HTTP 200
with the same run identity and original correlation ID. Both return the run
summary with a `Location` header. Keys are scoped to the tenant's workflow run
submissions. Canonical input and the exact declaration identify a replay.
Reusing the key with a different declaration or input returns HTTP 409.

An invalid graph, declaration or effective policy returns HTTP 400. Workflow
input that fails its schema returns HTTP 422. Missing or inaccessible exact
versions, runs and nodes return HTTP 404. Oversized requests return HTTP 413.
Temporary service failures return HTTP 503. See the OpenAPI contract for the
error envelope. [OpenAPI](openapi.json)

Workflow input is limited to 64 KiB and the complete request body to 1,344 KiB.
Inline definitions use the existing limits of 100 nodes, 1,000 edges, 1 MiB for
the definition and 64 KiB per mapping. Resolved root and dependent inputs use the standalone
task payload limit. [Definition and mapping rules](workflow-definitions-v1.md)

## Inspect a run and its tasks

Run lists accept `after_id` and return `next_after_id`. Node lists accept
`after_key` and return `next_after_key`. Both accept `limit` from 1 to 100,
defaulting to 25. Follow the returned cursor to retrieve the next page.

Runs created by a [schedule](schedules-v1.md) include its `schedule_id` and
their intended `scheduled_at`. Filter the run list with `schedule_id` to read
that schedule's history, including after the schedule is deleted.

Use a node's `task_id` with `GET /v1/tasks/{task_id}` for the pinned task
contract, snapshot policy, attempt counters, resolved input and outcome.
Workflow task responses include `workflow_run_id`. A dependent task is
initially `blocked` and omits unresolved input. A resolved JSON null appears
as `"input": null`.

A task becomes executable when all its direct predecessors have succeeded.
Its input can reference the original workflow input and successful ancestor
outputs. The engine validates the resolved document against the exact task
definition it pinned at admission. A root can fail during admission and a
dependent can fail during input preparation. Both can return
`input_mapping_failed` or `invalid_task_input` with zero attempts.

A terminal failure skips every blocked descendant with status `skipped`
and error code `dependency_failed`. A skipped task has no resolved input or
attempts. Independent tasks continue. Suspended and retrying tasks keep the
workflow running and hold their successors blocked.

The run status is eventually consistent with the task statuses. Once every
task is terminal, the run has a `finished_at` timestamp and one outcome.

| Status | Outcome |
| --- | --- |
| `succeeded` | `result` contains the resolved workflow output, including JSON null if allowed. |
| `failed` with `task_failed` | At least one task failed or was skipped. Inspect the individual tasks for their outcomes. |
| `failed` with `output_mapping_failed` | All tasks succeeded, but the output mapping could not resolve or exceeded the 64 KiB limit. |
| `failed` with `invalid_workflow_output` | All tasks succeeded, but their mapped result failed the run's snapshotted output schema. |

The result and completion timestamp are immutable. Task execution retries
apply the task's snapshotted policy. Internal orchestration retries resume
the engine's own pending work and have no attempt budget.

The Go SDK exposes `SubmitWorkflow`, `GetWorkflowRun`, `ListWorkflowRuns`,
`ListWorkflowNodes` and `GetWorkflowNode`. Existing workers execute workflow
tasks using their registered capabilities. [Runnable Go example](../sdk/go/examples/workflow-runs/README.md)

## SDK submission recovery

Both public SDKs reuse the original request and consumer-supplied key during
automatic retries. Keep the same definition mode, exact version or inline
declaration, and input when reconciling an uncertain submission. A matching
replay returns the original workflow run and the replay status. A lost
response can occur after the workflow and its initial dispatch obligations
commit. [Public HTTP retry behavior](tasks-v1.md#public-sdk-retries)
