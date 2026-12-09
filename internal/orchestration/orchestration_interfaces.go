package orchestration

import (
	"context"
	"time"
)

// IEventRepository owns discovery, event transactions and durable retries.
type IEventRepository interface {
	Discover(ctx context.Context, limit int) ([]EventKey, Backlog, error)
	// Process serializes on the run, then revalidates and locks the event.
	// The callback's effects and event acknowledgement commit together.
	Process(ctx context.Context, key EventKey, apply ApplyEvent) (ProcessingResult, *int64, error)
	// RecordFailure updates only the same unprocessed retry generation.
	RecordFailure(ctx context.Context, key EventKey, generation int64, delay time.Duration, classification string) error
}

type ApplyEvent func(context.Context, IEventTransaction, Event, Run) (Changes, error)

// IEventTransaction is scoped to one locked run and event. The callback must
// use it synchronously and take any task write locks in ascending task ID order.
type IEventTransaction interface {
	Graph(ctx context.Context) ([]Node, []Edge, error)
	TaskInput(ctx context.Context, taskID string) (TaskInput, error)
	NodeOutput(ctx context.Context, nodeKey string) ([]byte, error)
	TransitionTasks(ctx context.Context, transitions []TaskTransition) error
	Finalize(ctx context.Context, outcome Outcome) error
}

type IObserver interface {
	ObserveOrchestrationDiscovery(backlog Backlog, failed bool)
	ObserveOrchestrationEvent(result ProcessingResult, duration time.Duration, failed bool)
	ObserveOrchestrationRetryWriteFailure()
}

type ValidateValue func(ctx context.Context, schema, value []byte) error
