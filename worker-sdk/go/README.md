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

## Run a task and read its result

This example registers an echo task, pins the handler to the returned version,
and waits for its result. Pass a unique worker ID and a task key that you can
reuse if submission has an uncertain outcome. Pass a context cancelled by your
process's shutdown signal.

```go
package example

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	workflow "github.com/vsinghania/workflow-engine/worker-sdk/go"
)

func runEcho(ctx context.Context, endpoint, apiKey, brokerURL, workerID, taskKey string) (result json.RawMessage, err error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	client, err := workflow.NewClient(workflow.ClientOptions{Endpoint: endpoint, APIKey: apiKey})
	if err != nil {
		return nil, err
	}
	version, _, err := client.RegisterTaskDefinition(ctx, workflow.RegisterTaskDefinitionRequest{
		IdempotencyKey: "demo-echo-definition-v1",
		Name:           "demo.echo",
		InputSchema:    json.RawMessage(`{"type":"string"}`),
		OutputSchema:   json.RawMessage(`{"type":"string"}`),
	})
	if err != nil {
		return nil, err
	}
	definition := workflow.DefinitionReference{Scope: version.Scope, Name: version.Name, Version: version.Version}
	worker, err := workflow.NewWorker(workflow.WorkerOptions{
		ServiceURL: endpoint,
		APIKey:     apiKey,
		BrokerURL:  brokerURL,
		WorkerID:   workerID,
		Handlers: map[workflow.DefinitionReference]workflow.HandlerRegistration{
			definition: {Handler: func(_ context.Context, task workflow.Task) (workflow.HandlerResult, error) {
				return workflow.Success(task.Input), nil
			}},
		},
	})
	if err != nil {
		return nil, err
	}
	workerCtx, stopWorker := context.WithCancel(ctx)
	workerDone := make(chan error, 1)
	go func() {
		defer close(workerDone)
		workerDone <- worker.Run(workerCtx)
	}()
	defer func() {
		stopWorker()
		err = errors.Join(err, <-workerDone)
	}()

	task, _, err := client.SubmitTask(ctx, workflow.SubmitTaskRequest{
		IdempotencyKey: taskKey,
		Definition:     definition,
		Input:          json.RawMessage(`"hello"`),
	})
	if err != nil {
		return nil, err
	}

	poll := time.NewTicker(200 * time.Millisecond)
	defer poll.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case workerErr := <-workerDone:
			return nil, errors.Join(errors.New("worker exited before the task finished"), workerErr)
		case <-poll.C:
			task, err = client.GetTask(ctx, task.ID)
			if err != nil {
				return nil, err
			}
			switch task.Status {
			case workflow.TaskStatusSucceeded:
				return task.Result, nil
			case workflow.TaskStatusFailed, workflow.TaskStatusSkipped:
				return nil, fmt.Errorf("task %s ended with status %s (%s)", task.ID, task.Status, task.ErrorCode)
			}
		}
	}
}
```

`Run` registers capabilities and subscribes to their RabbitMQ queues. A fixed
pool of `Concurrency` execution slots serves all registered task types. Each
slot claims through the engine before acknowledging the broker notification,
then runs the handler, renews the lease, and reports the outcome. The worker
reconnects after a broker interruption.

Cancelling the context passed to `Run` stops intake. Wait for `Run` to return
so active attempts can finish within `ShutdownDrain` (five seconds by default).
At the end of the drain the SDK cancels remaining handler contexts. Handlers
should observe cancellation and make external effects safe to repeat.

Run `GOWORK=off go test -race ./...` from this directory to verify module
independence. [Contributor commands](../../docs/sdk-development.md)

[Apache License 2.0](LICENSE)
