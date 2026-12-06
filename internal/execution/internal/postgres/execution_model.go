package postgres

import (
	"time"

	"github.com/vsinghania/workflow-engine/internal/execution"
)

type attemptRecord struct {
	ID                    string
	TaskID                string
	DispatchID            string
	WorkerID              string
	RequestID             string
	Number                int
	FencingToken          int64
	Status                string
	StartedAt             time.Time
	DeadlineAt            time.Time
	FinishedAt            *time.Time
	ErrorCode             string
	CompletionFingerprint string
}

func (attemptRecord) TableName() string {
	return "attempts"
}

func (attempt attemptRecord) toDomain() execution.Attempt {
	return execution.Attempt{
		ID: attempt.ID, Number: attempt.Number, WorkerID: attempt.WorkerID,
		FencingToken: attempt.FencingToken, Status: attempt.Status, StartedAt: attempt.StartedAt,
		DeadlineAt: attempt.DeadlineAt, FinishedAt: attempt.FinishedAt, ErrorCode: attempt.ErrorCode,
	}
}

type taskSnapshot struct {
	ID               string
	JobID            string
	Type             string
	Input            []byte
	Status           string
	AttemptCount     int
	MaxAttempts      int
	AttemptTimeoutMS int64
	CorrelationID    string
}

func (lockedTask taskSnapshot) toAssignment(attempt attemptRecord) *execution.Assignment {
	return &execution.Assignment{
		JobID: lockedTask.JobID, TaskID: lockedTask.ID, AttemptID: attempt.ID, TaskType: lockedTask.Type,
		Input: lockedTask.Input, CorrelationID: lockedTask.CorrelationID, FencingToken: attempt.FencingToken,
		DeadlineAt: attempt.DeadlineAt,
	}
}
