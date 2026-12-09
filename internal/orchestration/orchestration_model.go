// Package orchestration processes durable terminal task events for admitted runs.
package orchestration

import (
	"errors"
	"fmt"
	"time"

	"github.com/vsinghania/workflow-engine/internal/task"
	"github.com/vsinghania/workflow-engine/internal/tenant"
	"github.com/vsinghania/workflow-engine/internal/workflowdefinition"
	"github.com/vsinghania/workflow-engine/internal/workflowrun"
)

const (
	InputMappingFailed    = "input_mapping_failed"
	InvalidTaskInput      = "invalid_task_input"
	DependencyFailed      = "dependency_failed"
	TaskFailed            = "task_failed"
	OutputMappingFailed   = "output_mapping_failed"
	InvalidWorkflowOutput = "invalid_workflow_output"
	maxOutputBytes        = 64 * 1024
)

var (
	ErrInvariant      = errors.New("orchestration invariant violated")
	ErrInvalidValue   = errors.New("mapped value does not match stored schema")
	ErrStoredSchema   = errors.New("stored schema validation failed")
	ErrStorageOffline = errors.New("orchestration storage unavailable")
)

type Options struct {
	PollInterval      time.Duration
	BatchSize         int
	RetryBase         time.Duration
	RetryCap          time.Duration
	DiscoveryTimeout  time.Duration
	EventTimeout      time.Duration
	RetryWriteTimeout time.Duration
}

func DefaultOptions() Options {
	return Options{
		PollInterval: 250 * time.Millisecond, BatchSize: 100,
		RetryBase: 250 * time.Millisecond, RetryCap: time.Minute,
		DiscoveryTimeout: 5 * time.Second, EventTimeout: 10 * time.Second,
		RetryWriteTimeout: 5 * time.Second,
	}
}

func (options Options) Validate() error {
	for _, duration := range []time.Duration{
		options.PollInterval, options.RetryBase, options.RetryCap,
		options.DiscoveryTimeout, options.EventTimeout, options.RetryWriteTimeout,
	} {
		if duration < time.Millisecond || duration > 24*time.Hour || duration%time.Millisecond != 0 {
			return errors.New("orchestration durations must be whole milliseconds between 1ms and 24h")
		}
	}
	if options.BatchSize < 1 || options.BatchSize > 1000 {
		return errors.New("orchestration batch size must be between 1 and 1000")
	}
	if options.RetryCap < options.RetryBase {
		return errors.New("orchestration retry cap must be at least the retry base")
	}
	return nil
}

type EventKey struct {
	ID              int64
	TenantID        tenant.TenantID
	RunID           string
	RetryGeneration int64
}

type Event struct {
	EventKey
	NodeID string
	TaskID string
}

type Run struct {
	Status       workflowrun.Status
	Input        []byte
	Output       workflowdefinition.Mapping
	OutputSchema []byte
}

type Node struct {
	ID     string
	TaskID string
	Status task.Status
}

type Edge struct {
	PredecessorID string
	SuccessorID   string
}

type TaskInput struct {
	Mapping workflowdefinition.Mapping
	Schema  []byte
}

type TaskTransition struct {
	TaskID     string
	Status     task.Status
	Input      []byte
	DispatchID string
	ErrorCode  string
}

type Outcome struct {
	Status    workflowrun.Status
	Result    []byte
	ErrorCode string
}

type Changes struct {
	Activated int
	Skipped   int
	Finished  workflowrun.Status
}

type ProcessingResult struct {
	Processed bool
	Contended bool
	Changes   Changes
}

type Backlog struct {
	Pending   int
	OldestAge time.Duration
}

func InvalidState(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvariant, fmt.Sprintf(format, args...))
}
