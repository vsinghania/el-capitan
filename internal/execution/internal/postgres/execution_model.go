package postgres

import (
	"time"

	"github.com/vsinghania/el-capitan/internal/execution"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

type attemptRecord struct {
	ID                             string
	TaskID                         string
	TenantID                       tenant.TenantID
	DispatchID                     string
	WorkerID                       string
	RequestID                      string
	Number                         int
	FencingToken                   int64
	Status                         string
	StartedAt                      time.Time
	DeadlineAt                     time.Time
	LeaseExpiresAt                 time.Time
	LastHeartbeatAt                *time.Time
	FinishedAt                     *time.Time
	ErrorCode                      string
	CompletionFingerprint          string
	SuspensionOperationID          string
	SuspensionOperationFingerprint string
	SuspensionOutcomeID            string
}

func newClaimedAttempt(
	lockedTask taskSnapshot, claimRequest execution.Claim, attemptID string,
	leaseDuration time.Duration, now time.Time,
) attemptRecord {
	deadline := now.Add(time.Duration(lockedTask.AttemptTimeoutMS) * time.Millisecond)
	if lockedTask.TaskDeadlineAt != nil {
		deadline = minTime(deadline, *lockedTask.TaskDeadlineAt)
	}
	return attemptRecord{
		ID:             attemptID,
		TenantID:       lockedTask.TenantID,
		TaskID:         lockedTask.ID,
		DispatchID:     claimRequest.DispatchID,
		WorkerID:       claimRequest.WorkerID,
		RequestID:      claimRequest.RequestID,
		Number:         lockedTask.AttemptCount + 1,
		FencingToken:   int64(lockedTask.AttemptCount) + 1,
		Status:         "running",
		StartedAt:      now,
		DeadlineAt:     deadline,
		LeaseExpiresAt: minTime(deadline, now.Add(leaseDuration)),
	}
}

func (attemptRecord) TableName() string {
	return "attempts"
}

func (attempt attemptRecord) toDomain() execution.Attempt {
	return execution.Attempt{
		ID:              attempt.ID,
		Number:          attempt.Number,
		WorkerID:        attempt.WorkerID,
		FencingToken:    attempt.FencingToken,
		Status:          attempt.Status,
		StartedAt:       attempt.StartedAt,
		DeadlineAt:      attempt.DeadlineAt,
		LeaseExpiresAt:  attempt.LeaseExpiresAt,
		LastHeartbeatAt: attempt.LastHeartbeatAt,
		FinishedAt:      attempt.FinishedAt,
		ErrorCode:       attempt.ErrorCode,
	}
}

type taskSnapshot struct {
	ID                             string
	TenantID                       tenant.TenantID
	DefinitionVersionID            string
	Input                          []byte
	Status                         string
	AttemptCount                   int
	FailureCount                   int
	SuspensionCount                int
	MaxSuspensions                 int
	CheckpointRevision             int64
	CheckpointOperationID          string
	CheckpointOperationFingerprint string
	CheckpointAttemptID            string
	ActiveSuspensionID             string
	PendingResumeSuspensionID      string
	MaxAttempts                    int
	AttemptTimeoutMS               int64
	TaskDeadlineAt                 *time.Time
	RetryBaseMS                    int64
	RetryCapMS                     int64
	CurrentDispatchID              string
	NextEligibleAt                 *time.Time
	CorrelationID                  string
}

func (lockedTask taskSnapshot) deadlineElapsed(now time.Time) bool {
	return lockedTask.TaskDeadlineAt != nil && !now.Before(*lockedTask.TaskDeadlineAt)
}

func (lockedTask taskSnapshot) toAssignment(attempt attemptRecord, now time.Time, heartbeat time.Duration) *execution.Assignment {
	return &execution.Assignment{
		TaskID:              lockedTask.ID,
		AttemptID:           attempt.ID,
		DefinitionVersionID: lockedTask.DefinitionVersionID,
		Input:               lockedTask.Input,
		CorrelationID:       lockedTask.CorrelationID,
		FencingToken:        attempt.FencingToken,
		LeaseTiming:         attempt.timing(now),
		HeartbeatInterval:   heartbeat,
		CheckpointRevision:  lockedTask.CheckpointRevision,
		SuspensionCount:     lockedTask.SuspensionCount,
		MaxSuspensions:      lockedTask.MaxSuspensions,
		FailureCount:        lockedTask.FailureCount,
		MaxAttempts:         lockedTask.MaxAttempts,
	}
}

func (attempt attemptRecord) timing(now time.Time) execution.LeaseTiming {
	return execution.LeaseTiming{
		LeaseExpiresAt:    attempt.LeaseExpiresAt,
		DeadlineAt:        attempt.DeadlineAt,
		LeaseRemaining:    attempt.LeaseExpiresAt.Sub(now),
		DeadlineRemaining: attempt.DeadlineAt.Sub(now),
	}
}

func (attempt attemptRecord) isCurrent(lockedTask taskSnapshot) bool {
	return lockedTask.Status == "running" && attempt.Status == "running" &&
		attempt.Number == lockedTask.AttemptCount && attempt.DispatchID == lockedTask.CurrentDispatchID
}

func (attempt attemptRecord) hasValidOwnership(lockedTask taskSnapshot, now time.Time) bool {
	return attempt.isCurrent(lockedTask) && !lockedTask.deadlineElapsed(now) && attempt.expiredReason(now) == ""
}

func (attempt attemptRecord) expiredReason(now time.Time) string {
	if !now.Before(attempt.DeadlineAt) {
		return execution.TimedOut
	}
	if !now.Before(attempt.LeaseExpiresAt) {
		return execution.LeaseExpired
	}
	return ""
}
