package jobs

import (
	"context"
	"time"

	"github.com/vsinghania/workflow-engine/internal/execution"
)

// IAttemptHistory is the job controller's read-only execution dependency.
type IAttemptHistory interface {
	ListJobAttempts(ctx context.Context, jobID string) ([]execution.Attempt, error)
}

type attemptsResponse struct {
	Attempts []attemptResponse `json:"attempts"`
}

type attemptResponse struct {
	ID              string     `json:"id"`
	Number          int        `json:"number"`
	WorkerID        string     `json:"worker_id"`
	FencingToken    int64      `json:"fencing_token"`
	Status          string     `json:"status"`
	StartedAt       time.Time  `json:"started_at"`
	DeadlineAt      time.Time  `json:"deadline_at"`
	LeaseExpiresAt  time.Time  `json:"lease_expires_at"`
	LastHeartbeatAt *time.Time `json:"last_heartbeat_at,omitempty"`
	FinishedAt      *time.Time `json:"finished_at,omitempty"`
	ErrorCode       string     `json:"error_code,omitempty"`
}

func toAttemptsResponse(attempts []execution.Attempt) attemptsResponse {
	attemptHistory := attemptsResponse{Attempts: make([]attemptResponse, 0, len(attempts))}
	for _, attempt := range attempts {
		attemptHistory.Attempts = append(attemptHistory.Attempts, attemptResponse{
			ID: attempt.ID, Number: attempt.Number, WorkerID: attempt.WorkerID,
			FencingToken: attempt.FencingToken, Status: attempt.Status, StartedAt: attempt.StartedAt,
			DeadlineAt: attempt.DeadlineAt, LeaseExpiresAt: attempt.LeaseExpiresAt,
			LastHeartbeatAt: attempt.LastHeartbeatAt, FinishedAt: attempt.FinishedAt, ErrorCode: attempt.ErrorCode,
		})
	}
	return attemptHistory
}
