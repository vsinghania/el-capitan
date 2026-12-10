# Execute workflows with the Go SDK

Start the engine on schema 11. Create a tenant, issue a tenant API key and
provision a RabbitMQ worker user. Set `WORKFLOW_API_KEY` and `BROKER_URL` for
that tenant. Set `WORKFLOW_SERVICE_URL` if the API uses an address other than
`http://127.0.0.1:8080`. [Quickstart](../../README.md)

```sh
go run ./worker-sdk/go/examples/workflow-runs
```

The example registers a private task contract and runs a worker with two
handler slots. Each dependency transition is driven by the engine.

| Scenario | What the program verifies |
| --- | --- |
| Registered fan-out/fan-in | `prepare` fans out to `analyze-a` and `analyze-b`. `combine` consumes both outputs. The run returns its mapped result and replay returns the same completed run. |
| Anonymous branch failure | `b` fails and `d` becomes skipped with zero attempts. The program holds `e` open while it checks that the run remains running. It then releases `e` and observes the failed workflow outcome. |
| Anonymous clarification | `clarification` suspends with a checkpoint after `analyze`. The program inspects the blocked `implement` node, submits external resume input and reads the successful result after `implement` runs. |

The example imports only the public module. A separate consumer module can
copy the two Go source files and pin the workflow engine version in its
`go.mod`. [Workflow run API](../../../../api/workflow-runs-v1.md)
