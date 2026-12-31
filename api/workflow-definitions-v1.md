# Workflow definition API v1

Workflow definition versions are immutable, tenant-private DAGs. Each task node pins an
exact task definition version. The registry uses PostgreSQL and can operate
during a RabbitMQ outage.

Every route requires a tenant bearer key. Task references default to `tenant`
scope. Specify `global` explicitly for a system-owned task contract.

| Method | Path | Result |
| --- | --- | --- |
| POST | `/v1/workflow-definitions` | 201 for a new version, 200 for a replay. `Location` points to the exact version. |
| GET | `/v1/workflow-definitions` | Logical definitions ordered by name. |
| PATCH | `/v1/workflow-definitions/{name}` | Change the display name. 200 with the logical definition. |
| GET | `/v1/workflow-definitions/{name}/versions` | Summaries ordered by version. |
| GET | `/v1/workflow-definitions/{name}/versions/{version}` | Graph, schemas, mappings, and pinned task version IDs and hashes. |

POST requires `Content-Type: application/json` and one `Idempotency-Key`.
Logical definitions page with `limit` and `after_name`. Versions page with
`limit` and `after_version`. The default limit is 25 and the maximum is 100.
Pass `next_after_name` or `next_after_version` as the next exclusive cursor.
An inaccessible exact reference returns 404, and conflicting key reuse returns
409. Register the same request and key again after an interrupted response.

## Display names

A workflow definition can have an optional `display_name`. Set it in a registration or
with `PATCH /v1/workflow-definitions/{name}` and a body such as
`{"display_name": "Analyze repository"}`. `null` clears it. The rules, limits and replay
behavior are those of [task definitions](task-definitions-v1.md#display-names). Every
workflow definition belongs to one tenant, so there is no operator variant. Runs and
schedules do not include the display name.

## Graphs and mapping values

Node keys consist of up to 128 ASCII letters, digits, underscores or hyphens.
Each node has kind `task` and a required `input` mapping. The graph has a
required `output` mapping. `depends_on` defaults to an empty list.
`input_schema` and `output_schema` default to the Draft 2020-12 schema `true`.
Explicit execution policy overrides are validated against each pinned task's
defaults and preserved for run admission. Admission revalidates them against
the current engine limits. Each node can override `execution_policy.task_timeout_ms`.
The [task clock](tasks-v1.md#overall-task-timeout) starts when that node becomes
runnable, so dependency waits consume none of its budget.

Use ordinary JSON values to build objects, arrays and literals. A reference has
exactly one outer key, `$ref`, and a `source` and `pointer` inside it. The
`node_output` source also requires a `node` key. A node may reference any
transitive ancestor's output. Workflow output mappings may reference all
declared nodes. An empty pointer selects the entire source. RFC 6901 escaping
uses `~0` for a tilde and `~1` for a slash. An object containing only
`$literal` copies its value directly, including any reserved keys.

The pure resolver distinguishes explicit JSON null, missing sources, missing
paths and invalid traversal. Traversed values remain application data. Actual
path existence and mapped-payload validation occur when source documents become
available. Phase 4 resolves root mappings during admission.
[Workflow run API](workflow-runs-v1.md)

## Hashing and limits

Registration fingerprints and content hashes use SHA-256 on canonical UTF-8 JSON
tuples. The outer tuple contains name, input schema, output schema, nodes
sorted by key, and output mapping. A node tuple contains key, kind, reference,
sorted dependency keys, input mapping, and explicit policy values in the order
maximum attempts, attempt timeout, retry base, retry cap, and maximum suspensions. An explicit task timeout appends a sixth element.
Its absence preserves the original five-element tuple. Durations use the Go
duration value in nanoseconds in this internal representation. Omitted overrides
are null tuple elements. The reference tuple has scope, name and version.
Content hashing adds the pinned task content hash to each reference tuple.
Canonical JSON sorts object keys and preserves array order and numeric tokens.
A supplied display name extends only the fingerprint, which becomes the SHA-256 of the
tuple of the original fingerprint and the name, or null when it is cleared.

A registration is limited to 1 MiB, 100 nodes and 1,000 edges. Each schema and
mapping is limited to 64 KiB. Strict JSON rejects duplicate keys and limits
nesting to 64 levels. The resolver applies a byte limit and the same nesting
bound to expanded values.

The [Go SDK example](../sdk/go/examples/workflow-definitions/main.go) registers and
retrieves a four-node fan-out/fan-in graph using the installed global SHA-256
contract. Run it with `WORKFLOW_API_KEY` set to a tenant key and optionally set
`WORKFLOW_SERVICE_URL` to the engine endpoint.
