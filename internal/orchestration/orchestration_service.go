package orchestration

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/vsinghania/workflow-engine/internal/platform/backoff"
	"github.com/vsinghania/workflow-engine/internal/task"
	"github.com/vsinghania/workflow-engine/internal/workflowdefinition"
	"github.com/vsinghania/workflow-engine/internal/workflowrun"
)

type Service struct {
	repository IEventRepository
	validate   ValidateValue
	newID      func() string
	observer   IObserver
	options    Options
}

func NewService(repository IEventRepository, validate ValidateValue, newID func() string, observer IObserver, options Options) (*Service, error) {
	if repository == nil || validate == nil || newID == nil || observer == nil {
		return nil, errors.New("orchestration requires persistence, a schema validator, an ID generator and telemetry")
	}
	if err := options.Validate(); err != nil {
		return nil, err
	}
	return &Service{
		repository: repository,
		validate:   validate,
		newID:      newID,
		observer:   observer,
		options:    options,
	}, nil
}

// Run polls until cancellation. Each delay begins after the previous batch,
// including after storage errors or workflow lock contention.
func (service *Service) Run(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			service.Poll(ctx)
			timer.Reset(service.options.PollInterval)
		}
	}
}

// Poll discovers and processes at most one bounded batch.
func (service *Service) Poll(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	discoveryCtx, cancel := context.WithTimeout(ctx, service.options.DiscoveryTimeout)
	events, backlog, err := service.repository.Discover(discoveryCtx, service.options.BatchSize)
	classification := classifyOperationError(discoveryCtx, err)
	cancel()
	if ctx.Err() != nil {
		return
	}
	service.observer.ObserveOrchestrationDiscovery(backlog, err != nil)
	if err != nil {
		slog.WarnContext(ctx, "orchestration discovery failed", "error", classification)
		return
	}
	for _, event := range events {
		if ctx.Err() != nil {
			return
		}
		service.process(ctx, event)
	}
}

func (service *Service) process(ctx context.Context, key EventKey) {
	started := time.Now()
	eventCtx, cancel := context.WithTimeout(ctx, service.options.EventTimeout)
	result, generation, err := service.repository.Process(eventCtx, key, service.applyTerminalTaskEvent)
	classification := classifyOperationError(eventCtx, err)
	cancel()
	if err != nil && ctx.Err() != nil {
		return
	}
	service.observer.ObserveOrchestrationEvent(result, time.Since(started), err != nil)
	if err == nil {
		return
	}
	fields := []any{
		"tenant_id", key.TenantID, "workflow_run_id", key.RunID, "event_id", key.ID,
		"error", classification,
	}
	if generation == nil {
		generation = &key.RetryGeneration
	}
	fields = append(fields, "retry_generation", *generation)
	var databaseError interface{ SQLState() string }
	if errors.As(err, &databaseError) {
		fields = append(fields, "sql_state", databaseError.SQLState())
	}
	slog.WarnContext(ctx, "orchestration event processing failed", fields...)
	service.recordFailure(ctx, key, *generation, classification)
}

func (service *Service) recordFailure(ctx context.Context, key EventKey, generation int64, classification string) {
	// The retry window reaches its cap well before 64 failures at supported
	// settings. Bound the conversion while preserving the durable counter.
	delay := backoff.Delay(service.options.RetryBase.Milliseconds(), service.options.RetryCap.Milliseconds(),
		int(min(generation, 63))+1, rand.Int64N)

	// The event transaction has already ended. Give the retry write its own
	// deadline while still honoring service shutdown.
	retryCtx, cancel := context.WithTimeout(ctx, service.options.RetryWriteTimeout)
	err := service.repository.RecordFailure(retryCtx, key, generation, delay, classification)
	retryError := classifyOperationError(retryCtx, err)
	cancel()
	if err != nil && ctx.Err() == nil {
		service.observer.ObserveOrchestrationRetryWriteFailure()
		slog.WarnContext(ctx, "orchestration retry recording failed",
			"tenant_id", key.TenantID, "workflow_run_id", key.RunID, "event_id", key.ID, "error", retryError)
	}
}

func classifyOperationError(ctx context.Context, err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(ctx.Err(), context.DeadlineExceeded), errors.Is(err, context.DeadlineExceeded):
		return "operation_timeout"
	case errors.Is(err, ErrInvariant):
		return "invariant_violation"
	case errors.Is(err, ErrStoredSchema):
		return "stored_schema_error"
	case errors.Is(err, ErrStorageOffline):
		return "storage_unavailable"
	default:
		return "persistence_error"
	}
}

func (service *Service) applyTerminalTaskEvent(ctx context.Context, tx IEventTransaction, event Event, run Run) (Changes, error) {
	nodes, edges, err := tx.Graph(ctx)
	if err != nil {
		return Changes{}, err
	}
	graph, err := newRuntimeGraph(nodes, edges)
	if err != nil {
		return Changes{}, err
	}
	if err := service.planTaskTransitions(ctx, tx, run, &graph, event); err != nil {
		return Changes{}, err
	}

	// Persist transitions in task lock order before resolving the workflow outcome.
	slices.SortFunc(graph.transitions, func(a, b TaskTransition) int { return strings.Compare(a.TaskID, b.TaskID) })
	if err := tx.TransitionTasks(ctx, graph.transitions); err != nil {
		return Changes{}, err
	}
	outcome, err := service.resolveWorkflowOutcome(ctx, tx, run, graph.aggregate())
	if err != nil {
		return Changes{}, err
	}
	changes := summarizeTaskTransitions(graph.transitions)
	if outcome.Status == workflowrun.Running {
		return changes, nil
	}
	if err := tx.Finalize(ctx, outcome); err != nil {
		return Changes{}, err
	}
	changes.Finished = outcome.Status
	return changes, nil
}

func (service *Service) planTaskTransitions(ctx context.Context, tx IEventTransaction, run Run, graph *runtimeGraph, event Event) error {
	source, exists := graph.nodes[event.NodeID]
	if !exists || source.TaskID != event.TaskID {
		return InvalidState("terminal event source task does not match the runtime graph")
	}
	switch source.Status {
	case task.Succeeded:
		return service.prepareSuccessors(ctx, tx, run, graph, source.ID)
	case task.Failed, task.Skipped:
		return graph.skipDescendants(source.ID)
	default:
		return InvalidState("source task %s has nonterminal status %s", source.TaskID, source.Status)
	}
}

func summarizeTaskTransitions(transitions []TaskTransition) Changes {
	var changes Changes
	for _, transition := range transitions {
		switch transition.Status {
		case task.Queued:
			changes.Activated++
		case task.Skipped:
			changes.Skipped++
		}
	}
	return changes
}

func (service *Service) prepareSuccessors(ctx context.Context, tx IEventTransaction, run Run, graph *runtimeGraph, sourceID string) error {
	for _, successorID := range graph.successors[sourceID] {
		if !graph.ready(successorID) {
			continue
		}
		transition, err := service.prepareSuccessorInput(ctx, tx, run, graph.nodes[successorID].TaskID)
		if err != nil {
			return err
		}
		graph.transition(successorID, transition)
		if transition.Status == task.Failed {
			if err := graph.skipDescendants(successorID); err != nil {
				return err
			}
		}
	}
	return nil
}

func (service *Service) prepareSuccessorInput(ctx context.Context, tx IEventTransaction, run Run, taskID string) (TaskTransition, error) {
	contract, err := tx.TaskInput(ctx, taskID)
	if err != nil {
		return TaskTransition{}, err
	}
	input, err := resolve(ctx, tx, run, contract.Mapping, task.MaxInputBytes)
	if isMappingFailure(err) {
		return TaskTransition{Status: task.Failed, ErrorCode: InputMappingFailed}, nil
	}
	if err != nil {
		return TaskTransition{}, err
	}
	if err := service.validate(ctx, contract.Schema, input); err != nil {
		if errors.Is(err, ErrInvalidValue) {
			return TaskTransition{Status: task.Failed, ErrorCode: InvalidTaskInput}, nil
		}
		return TaskTransition{}, err
	}
	return TaskTransition{Status: task.Queued, Input: input, DispatchID: service.newID()}, nil
}

func (service *Service) resolveWorkflowOutcome(ctx context.Context, tx IEventTransaction, run Run, status workflowrun.Status) (Outcome, error) {
	switch status {
	case workflowrun.Running:
		return Outcome{Status: status}, nil
	case workflowrun.Failed:
		return Outcome{Status: status, ErrorCode: TaskFailed}, nil
	}
	output, err := resolve(ctx, tx, run, run.Output, maxOutputBytes)
	if isMappingFailure(err) {
		return Outcome{Status: workflowrun.Failed, ErrorCode: OutputMappingFailed}, nil
	}
	if err != nil {
		return Outcome{}, err
	}
	if err := service.validate(ctx, run.OutputSchema, output); err != nil {
		if errors.Is(err, ErrInvalidValue) {
			return Outcome{Status: workflowrun.Failed, ErrorCode: InvalidWorkflowOutput}, nil
		}
		return Outcome{}, err
	}
	return Outcome{Status: workflowrun.Succeeded, Result: output}, nil
}

func resolve(ctx context.Context, tx IEventTransaction, run Run, mapping workflowdefinition.Mapping, limit int) ([]byte, error) {
	value, err := workflowdefinition.ResolveMappingWithOutputs(mapping, run.Input, limit, func(key string) ([]byte, error) {
		return tx.NodeOutput(ctx, key)
	})
	if errors.Is(err, workflowdefinition.ErrInvalidMapping) || errors.Is(err, workflowdefinition.ErrMissingSource) {
		return nil, fmt.Errorf("%w: stored mapping: %w", ErrInvariant, err)
	}
	return value, err
}

func isMappingFailure(err error) bool {
	return errors.Is(err, workflowdefinition.ErrMissingPath) || errors.Is(err, workflowdefinition.ErrInvalidTraversal) ||
		errors.Is(err, workflowdefinition.ErrTooLarge)
}
