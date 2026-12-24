package postgres

import (
	"context"
	"errors"
	"fmt"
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

func (repository *lifecycleRepository) Sweep(ctx context.Context, kind execution.SweepKind, limit int, staleAge time.Duration) (execution.SweepResult, error) {
	database := repository.database.WithContext(ctx)
	candidates, err := findCandidates(database, kind, limit, staleAge)
	var result execution.SweepResult
	if err != nil {
		return result, fmt.Errorf("scan %s: %w", kind, err)
	}
	var sweepErr error
	for _, candidate := range candidates {
		if ctx.Err() != nil {
			return result, errors.Join(sweepErr, ctx.Err())
		}
		result.Lag = max(result.Lag, candidate.ScannedAt.Sub(candidate.DueAt))
		outcome, err := repository.processCandidate(database, tenant.TenantContext{TenantID: candidate.TenantID}, kind, candidate, staleAge)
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
	if kind == execution.ReconcileDispatches {
		// A capped depth measurement keeps an outage from turning telemetry into
		// a full scan of the unpublished backlog.
		err := database.Raw(`
			SELECT count(*) FROM (SELECT id FROM outbox WHERE published_at IS NULL AND cancelled_at IS NULL LIMIT 1000) AS pending
		`).Scan(&result.PendingPublications).Error
		sweepErr = errors.Join(sweepErr, err)
	}
	return result, sweepErr
}

func findCandidates(database *gorm.DB, kind execution.SweepKind, limit int, staleAge time.Duration) ([]sweepCandidate, error) {
	var candidates []sweepCandidate
	var result *gorm.DB
	switch kind {
	case execution.RecoverExpired:
		result = database.Raw(`
			SELECT due.*, statement_timestamp() AS scanned_at
			FROM (
				SELECT tenant_id, task_id, dispatch_id, lease_expires_at AS due_at
				FROM attempts
				WHERE status = 'running' AND lease_expires_at <= statement_timestamp()
				UNION ALL
				SELECT tenant_id, id, current_dispatch_id, task_deadline_at
				FROM tasks
				WHERE status IN ('queued', 'retry_wait', 'suspended')
				  AND task_deadline_at <= statement_timestamp()
			) AS due
			ORDER BY due_at, task_id LIMIT ?
		`, limit).Scan(&candidates)
	case execution.ActivateRetries:
		result = database.Raw(`
			SELECT tenant_id, id AS task_id, current_dispatch_id AS dispatch_id, next_eligible_at AS due_at, statement_timestamp() AS scanned_at
			FROM tasks
			WHERE status = 'retry_wait' AND next_eligible_at <= statement_timestamp()
			ORDER BY next_eligible_at, id LIMIT ?
		`, limit).Scan(&candidates)
	case execution.ExpireSuspensions:
		result = database.Raw(`
			SELECT tenant_id, task_id, id AS suspension_id, expires_at AS due_at, statement_timestamp() AS scanned_at
			FROM task_suspensions
			WHERE status = 'waiting' AND expires_at <= statement_timestamp()
			ORDER BY expires_at, id LIMIT ?
		`, limit).Scan(&candidates)
	case execution.ReconcileDispatches:
		result = database.Raw(`
			SELECT tenant_id, task_id, id AS dispatch_id, GREATEST(published_at, reconciliation_anchor) + (? * interval '1 millisecond') AS due_at,
			       statement_timestamp() AS scanned_at
			FROM outbox
			WHERE published_at IS NOT NULL AND claimed_at IS NULL AND cancelled_at IS NULL
			  AND GREATEST(published_at, reconciliation_anchor) <= statement_timestamp() - (? * interval '1 millisecond')
			ORDER BY GREATEST(published_at, reconciliation_anchor), id LIMIT ?
		`, staleAge.Milliseconds(), staleAge.Milliseconds(), limit).Scan(&candidates)
	default:
		return nil, fmt.Errorf("unknown execution scan %q", kind)
	}
	return candidates, result.Error
}

func (repository *lifecycleRepository) processCandidate(database *gorm.DB, scope tenant.TenantContext, kind execution.SweepKind, candidate sweepCandidate, staleAge time.Duration) (sweepOutcome, error) {
	var outcome sweepOutcome
	err := database.Transaction(func(transaction *gorm.DB) error {
		lockedTask, err := lockTask(transaction, scope, candidate.TaskID, true)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		if err != nil || kind != execution.ExpireSuspensions && lockedTask.CurrentDispatchID != candidate.DispatchID {
			return err
		}
		outcome.task = lockedTask
		switch kind {
		case execution.RecoverExpired:
			if lockedTask.Status == "running" {
				outcome.transition, outcome.attempt, err = recoverAttempt(transaction, lockedTask)
			} else {
				now, clockErr := databaseTime(transaction)
				if clockErr != nil {
					return clockErr
				}
				outcome.transition, err = expireTask(transaction, lockedTask, now)
			}
		case execution.ActivateRetries:
			outcome.transition, err = activateRetry(transaction, lockedTask, repository.newDispatchID)
		case execution.ExpireSuspensions:
			outcome.transition, err = expireSuspension(transaction, lockedTask, candidate.SuspensionID)
		case execution.ReconcileDispatches:
			outcome.transition, outcome.queuedAge, err = reconcileDispatch(transaction, lockedTask, staleAge)
		}
		return err
	})
	return outcome, err
}

func recoverAttempt(transaction *gorm.DB, lockedTask taskSnapshot) (execution.Transition, attemptRecord, error) {
	var attempt attemptRecord
	err := transaction.Where("tenant_id = ? AND task_id = ? AND dispatch_id = ?", lockedTask.TenantID, lockedTask.ID, lockedTask.CurrentDispatchID).Take(&attempt).Error
	if err != nil {
		return execution.Transition{}, attempt, err
	}
	now, err := databaseTime(transaction)
	if err != nil {
		return execution.Transition{}, attempt, err
	}
	transition, err := recoverExpiredAttempt(transaction, lockedTask, attempt, now)
	attempt.ErrorCode = transition.AttemptReason
	return transition, attempt, err
}

func recoverExpiredAttempt(tx *gorm.DB, lockedTask taskSnapshot, attempt attemptRecord, now time.Time) (execution.Transition, error) {
	reason := attempt.expiredReason(now)
	if !attempt.isCurrent(lockedTask) || reason == "" {
		return execution.Transition{}, nil
	}
	return persistAttemptOutcome(tx, lockedTask, attempt, attemptOutcome{
		status:    reason,
		reason:    reason,
		retryable: true,
	}, now)
}

// expireTask runs under the task lock. A waiting suspension may have
// an earlier deadline of its own, even when both are due at scan time.
func expireTask(tx *gorm.DB, lockedTask taskSnapshot, now time.Time) (execution.Transition, error) {
	if !lockedTask.deadlineElapsed(now) {
		return execution.Transition{}, nil
	}
	switch lockedTask.Status {
	case "suspended":
		return expireSuspension(tx, lockedTask, lockedTask.ActiveSuspensionID)
	case "queued":
		// A claim may have staged its marker before reading the clock.
		// No attempt exists for this queued dispatch.
		if err := tx.Exec(`
			UPDATE outbox SET cancelled_at = ?, claimed_at = NULL, reservation_id = NULL, reserved_until = NULL
			WHERE tenant_id = ? AND task_id = ? AND id = ?
		`, now, lockedTask.TenantID, lockedTask.ID, lockedTask.CurrentDispatchID).Error; err != nil {
			return execution.Transition{}, err
		}
	case "retry_wait":
	default:
		return execution.Transition{}, nil
	}
	err := updateTaskStatus(tx, lockedTask, "failed", now, map[string]any{
		"error_code":       execution.TaskTimeout,
		"next_eligible_at": nil,
	})
	return execution.Transition{Status: "failed", Reason: execution.TaskTimeout}, err
}

func activateRetry(transaction *gorm.DB, lockedTask taskSnapshot, newDispatchID func() string) (execution.Transition, error) {
	if lockedTask.Status != "retry_wait" || lockedTask.NextEligibleAt == nil {
		return execution.Transition{}, nil
	}
	now, err := databaseTime(transaction)
	if err != nil || lockedTask.NextEligibleAt.After(now) {
		return execution.Transition{}, err
	}
	if lockedTask.deadlineElapsed(now) {
		return expireTask(transaction, lockedTask, now)
	}
	dispatchID := newDispatchID()
	if err := insertDispatch(transaction, lockedTask, dispatchID, now); err != nil {
		return execution.Transition{}, err
	}
	err = updateTaskStatus(transaction, lockedTask, "queued", now, map[string]any{
		"current_dispatch_id": dispatchID, "next_eligible_at": nil,
	})
	return execution.Transition{Status: "queued"}, err
}

type reconciliationRecord struct {
	PublishedAt          *time.Time
	ReconciliationAnchor *time.Time
	ReplayCount          int64
	CreatedAt            time.Time
}

func (dispatch reconciliationRecord) replayEligible(now time.Time, staleAge time.Duration) bool {
	anchor := *dispatch.PublishedAt
	if dispatch.ReconciliationAnchor != nil && dispatch.ReconciliationAnchor.After(anchor) {
		anchor = *dispatch.ReconciliationAnchor
	}
	return !anchor.Add(staleAge).After(now)
}

func (dispatch reconciliationRecord) nextReconciliationAnchor(now time.Time, staleAge time.Duration) time.Time {
	// The next scan waits one stale window after confirmation and at least a
	// growing cooldown from this reset. The first replay doubles the cooldown.
	const maxCooldownExponent = 3
	extraWindows := (1 << min(dispatch.ReplayCount+1, maxCooldownExponent)) - 1
	staleWindow := time.Duration(staleAge.Milliseconds()) * time.Millisecond
	return now.Add(time.Duration(extraWindows) * staleWindow)
}

func reconcileDispatch(transaction *gorm.DB, lockedTask taskSnapshot, staleAge time.Duration) (execution.Transition, time.Duration, error) {
	if lockedTask.Status != "queued" {
		return execution.Transition{}, 0, nil
	}
	var dispatch reconciliationRecord
	// Lock outbox after task. A publisher may hold only the outbox row.
	row := transaction.Raw(`
		SELECT published_at, reconciliation_anchor, replay_count, created_at
		FROM outbox
		WHERE tenant_id = ? AND id = ? AND task_id = ? AND claimed_at IS NULL AND cancelled_at IS NULL AND reserved_until IS NULL AND published_at IS NOT NULL
		  AND NOT EXISTS (SELECT 1 FROM attempts WHERE attempts.dispatch_id = outbox.id)
		FOR UPDATE SKIP LOCKED
	`, lockedTask.TenantID, lockedTask.CurrentDispatchID, lockedTask.ID).Scan(&dispatch)
	if row.Error != nil || row.RowsAffected == 0 {
		return execution.Transition{}, 0, row.Error
	}
	now, err := databaseTime(transaction)
	if err != nil {
		return execution.Transition{}, 0, err
	}
	if lockedTask.deadlineElapsed(now) || !dispatch.replayEligible(now, staleAge) {
		return execution.Transition{}, 0, nil
	}

	nextAnchor := dispatch.nextReconciliationAnchor(now, staleAge)
	err = transaction.Exec(`
		UPDATE outbox SET published_at = NULL, last_confirmed_at = published_at,
		                  replay_count = replay_count + 1, reconciliation_anchor = ?
		WHERE tenant_id = ? AND id = ?
	`, nextAnchor, lockedTask.TenantID, lockedTask.CurrentDispatchID).Error
	return execution.Transition{Status: "reconciled"}, now.Sub(dispatch.CreatedAt), err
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

func expireSuspension(tx *gorm.DB, lockedTask taskSnapshot, suspensionID string) (execution.Transition, error) {
	if lockedTask.Status != "suspended" || lockedTask.ActiveSuspensionID != suspensionID {
		return execution.Transition{}, nil
	}
	suspension, err := findSuspension(tx, lockedTask.TenantID, execution.SuspensionTarget{TaskID: lockedTask.ID, SuspensionID: suspensionID})
	if err != nil {
		return execution.Transition{}, err
	}
	now, err := databaseTime(tx)
	if err != nil || suspension.Status != "waiting" {
		return execution.Transition{}, err
	}
	reason := execution.SuspensionTimeout
	if lockedTask.deadlineElapsed(now) && (suspension.ExpiresAt == nil || !suspension.ExpiresAt.Before(*lockedTask.TaskDeadlineAt)) {
		reason = execution.TaskTimeout
	} else if suspension.ExpiresAt == nil || now.Before(*suspension.ExpiresAt) {
		return execution.Transition{}, nil
	}
	err = endSuspension(tx, lockedTask, suspension, "expired", reason, now, map[string]any{"expired_at": now})
	return execution.Transition{Status: "failed", Reason: reason}, err
}
