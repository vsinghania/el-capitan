// Package execution owns worker claims, attempt outcomes and history.
package execution

import (
	"errors"
	"time"
)

const (
	MaxWorkerTaskTypes = 32
	MaxResultBytes     = 64 * 1024
	HandlerFailed      = "handler_failed"
)

var (
	ErrInvalidRequest = errors.New("invalid worker request")
	ErrInvalidResult  = errors.New("invalid task result")
	ErrStaleOwner     = errors.New("stale attempt ownership")
	ErrJobNotFound    = errors.New("job not found")
)

type Registration struct {
	WorkerID           string
	SupportedTaskTypes []string
}

type Claim struct {
	WorkerID   string
	RequestID  string
	DispatchID string
	TaskID     string
	TaskType   string
}

type Assignment struct {
	JobID         string
	TaskID        string
	AttemptID     string
	TaskType      string
	Input         []byte
	CorrelationID string
	FencingToken  int64
	DeadlineAt    time.Time
}

type Completion struct {
	WorkerID     string
	TaskID       string
	AttemptID    string
	FencingToken int64
	Result       []byte
	ErrorCode    string
}

type Attempt struct {
	ID           string
	Number       int
	WorkerID     string
	FencingToken int64
	Status       string
	StartedAt    time.Time
	DeadlineAt   time.Time
	FinishedAt   *time.Time
	ErrorCode    string
}
