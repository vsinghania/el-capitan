// Package execution owns worker claims, attempt outcomes and history.
package execution

import (
	"errors"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"time"
)

const (
	MaxWorkerTaskTypes = 32
	MaxResultBytes     = 64 * 1024
	HandlerFailed      = "handler_failed"
	RetryableFailure   = "retryable_failure"
	PermanentFailure   = "permanent_failure"
	InvalidResult      = "invalid_result"
	HandlerPanicked    = "handler_panicked"
	LeaseExpired       = "lease_expired"
	TimedOut           = "timed_out"
	TaskTimeout        = "task_timeout"
	AttemptsExhausted  = "attempts_exhausted"
)

var (
	ErrInvalidRequest = errors.New("invalid worker request")
	ErrInvalidResult  = errors.New("invalid task result")
	ErrStaleOwner     = errors.New("stale attempt ownership")
)

type Registration struct {
	WorkerID     string
	Capabilities []taskdefinition.VersionReference
}

type Claim struct {
	WorkerID            string
	RequestID           string
	DispatchID          string
	TaskID              string
	DefinitionVersionID string
}

type Assignment struct {
	TaskID              string
	AttemptID           string
	DefinitionVersionID string
	Input               []byte
	CorrelationID       string
	FencingToken        int64
	LeaseTiming
	HeartbeatInterval  time.Duration
	CheckpointRevision int64
	Checkpoint         []byte
	PendingResume      *PendingResume
	SuspensionCount    int
	MaxSuspensions     int
	FailureCount       int
	MaxAttempts        int
}

// Ownership identifies a single fenced claim across heartbeat and completion.
type Ownership struct {
	WorkerID     string
	TaskID       string
	AttemptID    string
	FencingToken int64
}

type LeaseTiming struct {
	LeaseExpiresAt    time.Time
	DeadlineAt        time.Time
	LeaseRemaining    time.Duration
	DeadlineRemaining time.Duration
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
	ID              string
	Number          int
	WorkerID        string
	FencingToken    int64
	Status          string
	StartedAt       time.Time
	DeadlineAt      time.Time
	LeaseExpiresAt  time.Time
	LastHeartbeatAt *time.Time
	FinishedAt      *time.Time
	ErrorCode       string
}

type AttemptQuery struct {
	AfterNumber int
	Limit       int
}

type AttemptPage struct {
	Items           []Attempt
	NextAfterNumber int
}
