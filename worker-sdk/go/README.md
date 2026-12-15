# Workflow Engine Go SDK

The Go SDK supplies the HTTP client and RabbitMQ worker for the workflow engine.
Use Go 1.27.0 or newer with this import path.

```go
import workflow "github.com/vsinghania/workflow-engine/worker-sdk/go"
```

This path replaces the former root Go SDK import. Use `NewClient` with the
engine endpoint and a tenant API key. For execution, provision a tenant broker
credential and pass it in `WorkerOptions.BrokerURL`. Pin handlers to the exact
definition name, scope and version. The worker handles claims, lease renewal,
checkpointing, suspensions and attempt reporting.

## Public HTTP retries

`NewClient` now retries transient failures of reads and durably replayable
mutations, including a response lost after the server commits. It defaults
to two retries, full-jitter backoff from 200 ms capped at 2 seconds, a
5-second HTTP attempt timeout and a 15-second operation timeout. A valid
`Retry-After` is honored within the operation budget. A caller context with an
earlier deadline takes precedence.

```go
client, err := workflow.NewClient(workflow.ClientOptions{
    Endpoint: endpoint,
    APIKey: apiKey,
    Retry: &workflow.RetryOptions{MaxRetries: 0},
    OperationTimeout: 8 * time.Second,
})
```

A nil `Retry` uses the defaults and a non-nil policy with `MaxRetries: 0`
disables SDK-managed retries. `AttemptTimeout` and `OperationTimeout` override
the defaults when supplied. Go's HTTP transport can perform its own narrowly
scoped connection retries underneath SDK-managed attempts. Worker lease,
checkpoint and reconciliation loops use their existing policy.

Supply and retain the same idempotency key and request for a logical mutation
across process restarts. `errors.As` still finds `*workflow.APIError`. It can
also find `*workflow.RequestError` for the attempt count and
`OutcomeUnknown` when a mutation may have committed.

Run the examples from the repository root.

| Example | Command |
| --- | --- |
| Global SHA-256 | `go run ./worker-sdk/go/examples/sha256-worker` |
| Private versioned sum | `go run ./worker-sdk/go/examples/sum-worker` |
| Task checkpoint, suspend and resume | `go run ./worker-sdk/go/examples/planning-worker` |
| Workflow definition registration | `go run ./worker-sdk/go/examples/workflow-definitions` |
| Workflow admission and execution | `go run ./worker-sdk/go/examples/workflow-runs` |

Set `WORKFLOW_API_KEY`, `BROKER_URL` for workers, and optionally
`WORKFLOW_SERVICE_URL` (defaults to `http://127.0.0.1:8080`). The SHA-256 and
sum workers also need `WORKER_ID`. See the [quickstart](../../README.md) for
service setup and [worker protocol](../../api/worker-v1.md) for execution semantics.

Run `GOWORK=off go test -race ./...` from this directory to verify module
independence. [Contributor commands](../../docs/sdk-development.md)

[Apache License 2.0](LICENSE)
