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

func (record attemptRecord) toDomain() execution.Attempt {
	return execution.Attempt{
		ID: record.ID, Number: record.Number, WorkerID: record.WorkerID,
		FencingToken: record.FencingToken, Status: record.Status, StartedAt: record.StartedAt,
		DeadlineAt: record.DeadlineAt, FinishedAt: record.FinishedAt, ErrorCode: record.ErrorCode,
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

func (task taskSnapshot) assignment(record attemptRecord) *execution.Assignment {
	return &execution.Assignment{
		JobID: task.JobID, TaskID: task.ID, AttemptID: record.ID, Type: task.Type,
		Input: task.Input, CorrelationID: task.CorrelationID, FencingToken: record.FencingToken,
		DeadlineAt: record.DeadlineAt,
	}
}
