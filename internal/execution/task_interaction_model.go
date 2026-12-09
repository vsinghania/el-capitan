package execution

import (
	"errors"
	"time"
)

const (
	MaxCheckpointBytes        = 256 << 10
	MaxInteractionBytes       = 64 << 10
	MaxTerminationReasonBytes = 4 << 10
	InvalidSuspension         = "invalid_suspension"
	SuspensionBudgetExhausted = "suspension_budget_exhausted"
	SuspensionTimeout         = "suspension_timeout"
	SuspensionTerminated      = "suspension_terminated"
)

var (
	ErrInteractionUnavailable = errors.New("task interaction storage is temporarily unavailable")
	ErrInteractionConflict    = errors.New("conflicting task interaction")
	ErrInvalidCheckpoint      = errors.New("invalid checkpoint")
	ErrInvalidResumeInput     = errors.New("invalid resume input")
)

type PendingResume struct {
	SuspensionID string
	Input        []byte
}

type CheckpointOperation struct {
	Ownership
	OperationID        string
	ExpectedRevision   int64
	State              []byte
	ConsumeResumeInput bool
}

type SuspensionOperation struct {
	CheckpointOperation
	Request           []byte
	ResumeInputSchema []byte
	TimeoutMS         *int64
	InvalidPayload    bool
}

type SuspensionResult struct {
	SuspensionID string
	ErrorCode    string
}

type SuspensionTarget struct {
	TaskID       string
	SuspensionID string
}

type ResumeRequest struct {
	SuspensionTarget
	Key   string
	Input []byte
}

type TerminateRequest struct {
	SuspensionTarget
	Key    string
	Reason string
}

type SuspensionTransition struct {
	SuspensionID string
	Status       string
	DispatchID   string
}

type SuspensionSummary struct {
	ID                 string
	AttemptID          string
	Number             int
	Status             string
	CheckpointRevision int64
	SuspendedAt        time.Time
	ExpiresAt          *time.Time
	ResumedAt          *time.Time
	AcknowledgedAt     *time.Time
	ExpiredAt          *time.Time
	TerminatedAt       *time.Time
}

type SuspensionHistory struct {
	SuspensionSummary
	Checkpoint        []byte
	Request           []byte
	ResumeInputSchema []byte
	ResumeInput       []byte
	TerminationReason string
}

type SuspensionQuery struct {
	AfterNumber int
	Limit       int
}

type SuspensionPage struct {
	Items           []SuspensionSummary
	NextAfterNumber int
}
