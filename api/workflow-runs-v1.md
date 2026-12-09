# Workflow run admission and inspection v1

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
the definition and 64 KiB per mapping. Resolved root inputs use the standalone
task payload limit. [Definition and mapping rules](workflow-definitions-v1.md)

## Inspect a run and its tasks

Run lists accept `after_id` and return `next_after_id`. Node lists accept
`after_key` and return `next_after_key`. Both accept `limit` from 1 to 100,
defaulting to 25. Follow the returned cursor to retrieve the next page.

Use a node's `task_id` with `GET /v1/tasks/{task_id}` for the pinned task
contract, snapshot policy, attempt counters, resolved input and outcome.
Workflow task responses include `workflow_run_id`. A dependent task is
initially `blocked` and omits unresolved input. A resolved JSON null appears
as `"input": null`.

A root may fail at admission with zero attempts. `input_mapping_failed` means
mapping evaluation could not produce a valid-sized document.
`invalid_task_input` means the resolved input failed its pinned task schema.
Other valid roots are still queued. A blocked node stays blocked even if its
predecessor fails. The run stays `running` after roots finish because Phase 5
owns dependency activation and aggregate workflow outcomes.

The Go SDK exposes `SubmitWorkflow`, `GetWorkflowRun`, `ListWorkflowRuns`,
`ListWorkflowNodes` and `GetWorkflowNode`. Existing workers execute workflow
tasks using their registered capabilities. [Runnable Go example](../examples/workflow-runs/README.md)
