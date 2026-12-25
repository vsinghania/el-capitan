package postgres

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/vsinghania/el-capitan/internal/execution"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"gorm.io/gorm"
)

type lifecycleRepository struct {
	database      *gorm.DB
	newDispatchID func() string
}

func NewLifecycleRepository(database *gorm.DB, newDispatchID func() string) execution.ILifecycleRepository {
	return &lifecycleRepository{database: database, newDispatchID: newDispatchID}
}

type sweepCandidate struct {
	TenantID     tenant.TenantID
	TaskID       string
	DispatchID   string
	SuspensionID string
	DueAt        time.Time
	ScannedAt    time.Time
}

type sweepOutcome struct {
	transition execution.Transition
	task       taskSnapshot
	attempt    attemptRecord
	queuedAge  time.Duration
}

func (repository *lifecycleRepository) RecoverExpired(ctx context.Context, limit int) (execution.SweepResult, error) {
	return recoverExpired(repository.database.WithContext(ctx), limit)
}

func (repository *lifecycleRepository) ActivateRetries(ctx context.Context, limit int) (execution.SweepResult, error) {
	return activateRetries(repository.database.WithContext(ctx), limit, repository.newDispatchID)
}

func (repository *lifecycleRepository) ReconcileDispatches(ctx context.Context, limit int, staleAge time.Duration) (execution.SweepResult, error) {
	return reconcileDispatches(repository.database.WithContext(ctx), limit, staleAge)
}

func (repository *lifecycleRepository) ExpireSuspensions(ctx context.Context, limit int) (execution.SweepResult, error) {
	return expireSuspensions(repository.database.WithContext(ctx), limit)
}

func processCandidates(
	database *gorm.DB,
	kind execution.SweepKind,
	candidates []sweepCandidate,
	transition func(*gorm.DB, sweepCandidate, *sweepOutcome) error,
) (execution.SweepResult, error) {
	ctx := database.Statement.Context
	var result execution.SweepResult
	var sweepErr error
	for _, candidate := range candidates {
		if ctx.Err() != nil {
			return result, errors.Join(sweepErr, ctx.Err())
		}
		result.Lag = max(result.Lag, candidate.ScannedAt.Sub(candidate.DueAt))
		outcome, err := processCandidate(database, candidate, transition)
		if err != nil {
			sweepErr = errors.Join(sweepErr, err)
			continue
		}
		if outcome.transition.Status != "" {
			result.Transitions = append(result.Transitions, outcome.transition)
			result.QueuedAge = max(result.QueuedAge, outcome.queuedAge)
			logSweepOutcome(ctx, kind, outcome)
		}
	}
	return result, sweepErr
}

func processCandidate(
	database *gorm.DB,
	candidate sweepCandidate,
	transition func(*gorm.DB, sweepCandidate, *sweepOutcome) error,
) (sweepOutcome, error) {
	var outcome sweepOutcome
	err := database.Transaction(func(tx *gorm.DB) error {
		scope := tenant.TenantContext{TenantID: candidate.TenantID}
		lockedTask, err := lockTask(tx, scope, candidate.TaskID, true)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		outcome.task = lockedTask
		return transition(tx, candidate, &outcome)
	})
	return outcome, err
}

func logSweepOutcome(ctx context.Context, kind execution.SweepKind, outcome sweepOutcome) {
	if outcome.attempt.ID != "" {
		slog.InfoContext(ctx, "task attempt recovered", "tenant_id", outcome.task.TenantID, "task_id", outcome.task.ID,
			"attempt_id", outcome.attempt.ID, "worker_id", outcome.attempt.WorkerID,
			"fencing_token", outcome.attempt.FencingToken, "correlation_id", outcome.task.CorrelationID,
			"status", outcome.transition.Status, "error_code", outcome.transition.Reason,
			"attempt_error_code", outcome.attempt.ErrorCode)
		return
	}
	slog.InfoContext(ctx, "task dispatch transitioned", "tenant_id", outcome.task.TenantID, "task_id", outcome.task.ID,
		"correlation_id", outcome.task.CorrelationID, "operation", kind, "status", outcome.transition.Status, "error_code", outcome.transition.Reason)
}
