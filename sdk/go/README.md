# El Capitan Go SDK

The Go SDK supplies an HTTP client and a RabbitMQ worker for El Capitan.
Use a current Go 1.27 patch release and an authenticated tenant. Workers also
need tenant-restricted broker credentials.

## Install from a checkout

Run the examples from the repository root using its Go workspace. For a
separate temporary consumer module, add the SDK from your local checkout:

```sh
go mod edit -require=github.com/vsinghania/el-capitan/sdk/go@v0.0.0
go mod edit -replace=github.com/vsinghania/el-capitan/sdk/go=/absolute/path/to/el-capitan/sdk/go
GOWORK=off go mod tidy
```

Use the replacement only in the local consumer. After the 0.8.0
release is published, install the tagged nested module through normal Go tooling.

```sh
go get github.com/vsinghania/el-capitan/sdk/go@v0.8.0
```

## HTTP client

Import `github.com/vsinghania/el-capitan/sdk/go`. Its package name is `elcapitan`, so no
import alias is needed.
Initialize with `elcapitan.NewClient(elcapitan.ClientOptions{Endpoint: endpoint,
APIKey: apiKey})`. Use a context with a deadline for calls.

Use HTTPS unless the endpoint is loopback. Containers on one machine can reach the
engine by name over a private network. To use plain HTTP there, set
`InsecureHTTPOrigin` in `ClientOptions` and `WorkerOptions` to the exact origin of the
endpoint:

```go
client, err := elcapitan.NewClient(elcapitan.ClientOptions{
    Endpoint:           "http://el-capitan:8080",
    InsecureHTTPOrigin: "http://el-capitan:8080",
    APIKey:             apiKey,
})
```

The API key is then sent unencrypted, so never set it for a remote engine. Other hosts
and ports still require HTTPS, and requests to this origin ignore `HTTP_PROXY`. The
option is empty by default and does not affect the broker URL.

| Operation | Public API and example |
| --- | --- |
| Register a task version and submit a task | `RegisterTaskDefinition` and `SubmitTask`. See [sum client and worker](examples/sum-worker/). |
| Register a versioned DAG | `RegisterWorkflowDefinition`. Specify each node's exact task definition, dependencies, input mapping, and the workflow output mapping. See [workflow definitions](examples/workflow-definitions/). |
| Name a definition for people | `UpdateTaskDefinition` and `UpdateWorkflowDefinition`. See [display names](#display-names). |
| Start and inspect a workflow | `SubmitWorkflow` accepts a registered version or inline definition. Poll `GetWorkflowRun` for a terminal status. See [workflow execution](examples/workflow-runs/). |
| Inspect and resume suspended work | `ListTaskSuspensions`, `GetTaskSuspension`, and `ResumeTask`. See the [planning worker example](examples/planning-worker/). |
| Run a workflow on a schedule | `CreateSchedule`, `GetSchedule`, `ListSchedules`, `UpdateSchedule`, `PauseSchedule`, `ResumeSchedule` and `DeleteSchedule`. See [schedules](#schedules). |
| Read the tenant that owns the API key | `GetCurrentTenant`. It also works while the tenant is suspended. |
| Read the tenant's current broker credentials | `GetBrokerCredentials`. The API key needs `can_read_broker_credentials`. |

Set `TaskTimeoutMS` on `TaskDefinitionPolicyOverrides` for an overall
[task timeout](../../api/tasks-v1.md#overall-task-timeout). A nil field inherits
the definition's policy. Inspect the effective value on `TaskExecution.ExecutionPolicy`.
This feature requires an engine with schema 12 or later and an SDK with timeout support.
Starting with schema 13, durable suspension pauses the overall budget. Queueing
after resume and retry backoff count toward it.
Existing v1 workers can use the capped assignment deadline.

## Schedules

A [schedule](../../api/schedules-v1.md) starts a registered workflow on a cron
expression, on a fixed delay or once. It requires an engine with schema 14 or later,
or schema 19 for one-time schedules.

```go
schedule, created, err := client.CreateSchedule(ctx, elcapitan.CreateScheduleRequest{
    IdempotencyKey: "daily-report-schedule",
    Name:           "daily-report",
    Definition:     elcapitan.ScheduleDefinitionReference{Name: "reports.daily"},
    Type:           elcapitan.CronSchedule,
    CronExpression: "0 9 * * *",
    Timezone:       "Asia/Kolkata",
    Input:          json.RawMessage(`{}`),
})
```

A zero `Version` selects the latest workflow version for each run. `Interval`
and `InitialDelay` are duration strings in whole milliseconds, such as `"30m"`
or the result of `time.Duration.String`. A replayed key returns `created=false`
with the schedule's current state. Deleting a schedule releases its key, so the
same request then creates another schedule.

`UpdateSchedule` sends only the fields you set. Pass
`json.RawMessage("null")` as `Input` to store a JSON null.
`SetScheduleBoundary` moves `StartsAt` or `EndsAt`, and
`ClearScheduleBoundary` removes it.

```go
schedule, err = client.UpdateSchedule(ctx, schedule.ID, elcapitan.UpdateScheduleRequest{
    CronExpression: "0 10 * * *",
    EndsAt:         elcapitan.ClearScheduleBoundary(),
})
```

A one-time schedule needs either `RunAt` or `Delay`:

```go
once, _, err := client.CreateSchedule(ctx, elcapitan.CreateScheduleRequest{
    IdempotencyKey: "one-off-report-schedule",
    Name:           "one-off-report",
    Definition:     elcapitan.ScheduleDefinitionReference{Name: "reports.daily"},
    Type:           elcapitan.OnceSchedule,
    Delay:          (30 * time.Minute).String(),
    Input:          json.RawMessage(`{}`),
})
```

The engine resolves `Delay` with its own clock and returns `RunAt`, which an update can
move. The status becomes `ScheduleCompleted` when the run is created. Follow the run
itself with `LastRunID`. SDK 0.8.0 and earlier reject responses that contain a one-time
schedule, including a whole `ListSchedules` page, so upgrade those clients first.

`ListSchedules` returns summaries without the input. List a schedule's runs with
`ListWorkflowRunsOptions.ScheduleID`. Rejections are `*elcapitan.APIError` values
with a `Code` such as `schedule_expired`, `schedule_completed` or
`invalid_workflow_input`.

## Worker

Provide the service URL, tenant API key, restricted tenant broker URL and a
unique worker ID to `elcapitan.NewWorker`, with one `elcapitan.TaskHandler` for each
exact definition version. Run `worker.Run(ctx)` with a context canceled on SIGINT or SIGTERM and wait for
it to return. The broker URL can come from your configuration or from
`Client.GetBrokerCredentials`. The worker stops claiming and drains active handlers according
to its shutdown configuration.

A handler is a type with two methods. `Metadata` returns the exact definition, whose
scope defaults to the tenant, and an optional `ExpectedContentHash`. With a hash, the
worker does not start unless the registered contract matches. `Execute` runs one
attempt. Give a handler its dependencies when you construct it:

```go
type greetingHandler struct {
	greetings GreetingStore
}

func (greetingHandler) Metadata() elcapitan.HandlerMetadata {
	return elcapitan.HandlerMetadata{Definition: elcapitan.DefinitionReference{Name: "demo.greeting", Version: 1}}
}

func (handler greetingHandler) Execute(ctx context.Context, task elcapitan.Task) (elcapitan.HandlerResult, error) {
	greeting, err := handler.greetings.Find(ctx, task.Input)
	if err != nil {
		return elcapitan.HandlerResult{}, err
	}
	return elcapitan.Success(greeting), nil
}

// In WorkerOptions:
Handlers: []elcapitan.TaskHandler{greetingHandler{greetings: store}, stdlib.SHA256Handler{}},
```

`NewWorker` reads `Metadata` once and keeps the instance. The worker calls `Execute` on
that instance for every task, and calls can overlap when
`ConcurrencyPerSubscription` is above one. Protect shared state, and keep the state of a
single task in local variables. To serve two versions of a contract, register two
handlers. The [sum worker](examples/sum-worker/) does that. The worker does not
create definitions, so register them first.

`Execute` returns `elcapitan.Success(result)`, `elcapitan.Suspend(options)`, or
an error. Use `elcapitan.Permanent(err)` for a terminal error. Call
`task.Checkpoint(ctx, request)` to store progress and use the task's checkpoint
and pending resume input on resumed execution. See the
[planning worker](examples/planning-worker/) for the resume acknowledgement.

The engine fences expired attempts and can execute a handler again after
failure or lease loss. Keep external effects idempotent. The
[worker protocol](../../api/worker-v1.md) describes ownership and replay.

### Worker lifecycle

`NewWorker` validates configuration and reads each handler's metadata. `Run`
authenticates and registers the pinned definitions, then starts a fixed pool
of claim and execution slots. Each AMQP session opens a subscription per
registered definition. If a subscription ends, the worker reconnects the set
while keeping the execution pool. A claimed assignment can continue over
HTTP. Its delivery is acknowledged on the original channel after the durable
claim. An interrupted acknowledgement may cause redelivery.

The intake context owns subscription setup, reconnect and new claims. Each
assignment has an execution context with its own attempt deadline and a
heartbeat that can cancel the handler when ownership is lost. Completion
and suspension can reconcile an uncertain response by replaying the same
request under a bounded context. On normal shutdown, `Run` stops intake and
drains its slots. It signals cancellation after the configured drain period
and waits for their shutdown. Handlers must honor cancellation. An
authentication rejection cancels intake and execution immediately and
returns `ErrWorkerAuthentication`.

## Display names

A task or workflow definition can have an optional
[display name](../../api/task-definitions-v1.md#display-names). It needs an engine with
schema 18. Set `DisplayName` in a registration, or change it later without a new version:

```go
definition, err := client.UpdateWorkflowDefinition(ctx, "reports.daily", elcapitan.UpdateWorkflowDefinitionRequest{
    DisplayName: elcapitan.SetDisplayName("Daily report"),
})
```

`ClearDisplayName` removes it, and the zero value keeps the current one. `DisplayName` in
responses is the current name, also for older versions and replays, and is empty when none
is set. A tenant cannot change a global definition. Adding a display name to a
registration that was already sent with the same key is a conflict, so use an update.

## Public HTTP retries

`NewClient` and `NewWorker` use the same HTTP infrastructure. The public
client encodes its typed requests directly and checks successful responses
against generated shape validation before decoding the typed result. The
worker client retains its operation-specific wire format and replay limits.

`NewClient` retries transient failures of reads and durably replayable
mutations, including a response lost after the server commits. It defaults
to two retries, full-jitter backoff from 200 ms capped at 2 seconds, a
5-second HTTP attempt timeout and a 15-second operation timeout. A valid
`Retry-After` is honored within the operation budget. A caller context with an
earlier deadline takes precedence.

`UpdateTaskDefinition` and `UpdateWorkflowDefinition` are never retried, because a repeat
can overwrite a newer display name.

`CreateSchedule`, `UpdateSchedule`, `PauseSchedule` and `ResumeSchedule` are
never retried. A repeat can recreate a schedule that another client deleted,
restart an interval or undo a concurrent change. When `OutcomeUnknown` is set,
check the current state with `GetSchedule` or `ListSchedules`, then decide
whether to send another change. The new call is a separate operation, not a
replay of the first.

`DeleteSchedule` is retried because IDs are not reused. If the first deletion
committed, the retry returns HTTP 404 with `OutcomeUnknown` set, and the
schedule no longer exists.

```go
client, err := elcapitan.NewClient(elcapitan.ClientOptions{
    Endpoint: endpoint,
    APIKey: apiKey,
    Retry: &elcapitan.RetryOptions{MaxRetries: 0},
    OperationTimeout: 8 * time.Second,
})
```

A nil `Retry` uses the defaults and a non-nil policy with `MaxRetries: 0`
disables SDK-managed retries. `AttemptTimeout` and `OperationTimeout` override
the defaults when supplied. Go's HTTP transport can perform its own narrowly
scoped connection retries underneath SDK-managed attempts, except for
`CreateSchedule` requests that may have reached the engine. Worker lease,
checkpoint and reconciliation loops use their existing policy.

Supply and retain the same idempotency key and request for a logical mutation
across process restarts. `errors.As` still finds `*elcapitan.APIError`. It can
also find `*elcapitan.RequestError` for the attempt count and
`OutcomeUnknown` when a mutation may have committed.

Run the examples from the repository root.

| Example | Command |
| --- | --- |
| Global SHA-256 | `go run ./sdk/go/examples/sha256-worker` |
| Private versioned sum | `go run ./sdk/go/examples/sum-worker` |
| Task checkpoint, suspend and resume | `go run ./sdk/go/examples/planning-worker` |
| Workflow definition registration | `go run ./sdk/go/examples/workflow-definitions` |
| Workflow admission and execution | `go run ./sdk/go/examples/workflow-runs` |

Set `WORKFLOW_API_KEY`, `BROKER_URL` for workers, and optionally
`WORKFLOW_SERVICE_URL` (defaults to `http://127.0.0.1:8080`). The SHA-256 and
sum workers also need `WORKER_ID`. The SHA-256 worker passes
`WORKFLOW_INSECURE_HTTP_ORIGIN` on as `InsecureHTTPOrigin`. See the [quickstart](../../README.md) for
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

	"github.com/vsinghania/el-capitan/sdk/go"
)

type echoHandler struct {
	definition elcapitan.DefinitionReference
}

func (handler echoHandler) Metadata() elcapitan.HandlerMetadata {
	return elcapitan.HandlerMetadata{Definition: handler.definition}
}

func (echoHandler) Execute(_ context.Context, task elcapitan.Task) (elcapitan.HandlerResult, error) {
	return elcapitan.Success(task.Input), nil
}

func runEcho(ctx context.Context, endpoint, apiKey, brokerURL, workerID, taskKey string) (result json.RawMessage, err error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	client, err := elcapitan.NewClient(elcapitan.ClientOptions{Endpoint: endpoint, APIKey: apiKey})
	if err != nil {
		return nil, err
	}
	version, _, err := client.RegisterTaskDefinition(ctx, elcapitan.RegisterTaskDefinitionRequest{
		IdempotencyKey: "demo-echo-definition-v1",
		Name:           "demo.echo",
		InputSchema:    json.RawMessage(`{"type":"string"}`),
		OutputSchema:   json.RawMessage(`{"type":"string"}`),
	})
	if err != nil {
		return nil, err
	}
	definition := elcapitan.DefinitionReference{Scope: version.Scope, Name: version.Name, Version: version.Version}
	worker, err := elcapitan.NewWorker(elcapitan.WorkerOptions{
		ServiceURL: endpoint,
		APIKey:     apiKey,
		BrokerURL:  brokerURL,
		WorkerID:   workerID,
		Handlers:   []elcapitan.TaskHandler{echoHandler{definition: definition}},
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

	task, _, err := client.SubmitTask(ctx, elcapitan.SubmitTaskRequest{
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
			case elcapitan.TaskStatusSucceeded:
				return task.Result, nil
			case elcapitan.TaskStatusFailed, elcapitan.TaskStatusSkipped:
				return nil, fmt.Errorf("task %s ended with status %s (%s)", task.ID, task.Status, task.ErrorCode)
			}
		}
	}
}
```

`Run` registers capabilities and subscribes to their RabbitMQ queues. Each
registered definition version has `ConcurrencyPerSubscription` execution slots,
one by default. Handlers multiplied by that value cannot exceed 64, and idle
slots are not shared between definitions. A slot claims through the engine, runs
the handler, renews the lease, reports the outcome and then acknowledges the
broker notification. While every slot is busy, further notifications stay in
RabbitMQ for other workers. The worker reconnects after a broker interruption,
and claimed assignments continue meanwhile.

Raise the broker's acknowledgement timeout before running long tasks. The
RabbitMQ default is 30 minutes. [Acknowledgement timeout](../../docs/operations.md#rabbitmq-acknowledgement-timeout)

`ConcurrencyPerSubscription` replaces `Concurrency`, which was shared by all
handlers. A worker with one handler keeps the same value. With several handlers,
choose a value whose product is the total you want.

Cancelling the context passed to `Run` stops intake, returns unclaimed
notifications and keeps the broker channel open for active assignments. Wait for `Run` to return
so active attempts can finish within `ShutdownDrain` (five seconds by default).
At the end of the drain the SDK cancels remaining handler contexts. It then
allows one second to settle with the broker before closing the connection. Handlers
should observe cancellation and make external effects safe to repeat.

Run `GOWORK=off go test -race ./...` from this directory to verify module
independence. [Contributor commands](../../docs/sdk-development.md)

[Apache License 2.0](LICENSE)
