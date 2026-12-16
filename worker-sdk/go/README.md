# El Capitan Go SDK

The Go SDK supplies an HTTP client and a RabbitMQ worker for El Capitan.
Use a current Go 1.27 patch release and an authenticated tenant. Workers also
need tenant-restricted broker credentials.

## Install after the public release

```sh
go get github.com/vsinghania/el-capitan/worker-sdk/go@v0.1.0
```

## Install from a checkout

Run the examples from the repository root using its Go workspace. For a
separate temporary consumer module, add the SDK from your local checkout:

```sh
go mod edit -require=github.com/vsinghania/el-capitan/worker-sdk/go@v0.0.0
go mod edit -replace=github.com/vsinghania/el-capitan/worker-sdk/go=/absolute/path/to/el-capitan/worker-sdk/go
GOWORK=off go mod tidy
```

Use the replacement only in the local consumer. Release installation will
resolve the tagged nested module through the normal Go tooling.

## HTTP client

Import `github.com/vsinghania/el-capitan/worker-sdk/go` as `workflow`.
Initialize with `workflow.NewClient(workflow.ClientOptions{Endpoint: endpoint,
APIKey: apiKey})`. Use a context with a deadline for calls.

| Operation | Public API and example |
| --- | --- |
| Register a task version and submit a task | `RegisterTaskDefinition` and `SubmitTask`. See [sum client and worker](examples/sum-worker/). |
| Register a versioned DAG | `RegisterWorkflowDefinition`. Specify each node's exact task definition, dependencies, input mapping, and the workflow output mapping. See [workflow definitions](examples/workflow-definitions/). |
| Start and inspect a workflow | `SubmitWorkflow` accepts a registered version or inline definition. Poll `GetWorkflowRun` for a terminal status. See [workflow execution](examples/workflow-runs/). |
| Inspect and resume suspended work | `ListTaskSuspensions`, `GetTaskSuspension`, and `ResumeTask`. See the [planning worker example](examples/planning-worker/). |

## Worker

Provide the service URL, tenant API key, restricted tenant broker URL and a
unique worker ID to `workflow.NewWorker`. Map each exact
`workflow.DefinitionReference` to a `workflow.HandlerRegistration`. Run
`worker.Run(ctx)` with a context canceled on SIGINT or SIGTERM and wait for
it to return. The worker stops claiming and drains active handlers according
to its shutdown configuration.

Handlers return `workflow.Success(result)`, `workflow.Suspend(options)`, or
an error. Use `workflow.Permanent(err)` for a terminal error. Call
`task.Checkpoint(ctx, request)` to store progress and use the task's checkpoint
and pending resume input on resumed execution. See the
[planning worker](examples/planning-worker/) for the resume acknowledgement.

The engine fences expired attempts and can execute a handler again after
failure or lease loss. Keep external effects idempotent. The
[worker protocol](../../api/worker-v1.md) describes ownership and replay.

## Public HTTP retries

`NewClient` retries transient failures of reads and durably replayable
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
