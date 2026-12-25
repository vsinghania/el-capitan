package postgres

import (
	"fmt"
	"time"

	"github.com/vsinghania/el-capitan/internal/execution"
	"gorm.io/gorm"
)

func recoverExpired(database *gorm.DB, limit int) (execution.SweepResult, error) {
	candidates, err := findRecoveryCandidates(database, limit)
	if err != nil {
		return execution.SweepResult{}, fmt.Errorf("scan %s: %w", execution.RecoverExpired, err)
	}
	return processCandidates(database, execution.RecoverExpired, candidates, recoverCandidate)
}

func findRecoveryCandidates(database *gorm.DB, limit int) ([]sweepCandidate, error) {
	var candidates []sweepCandidate
	err := database.Raw(`
			SELECT due.*, statement_timestamp() AS scanned_at
			FROM (
				SELECT tenant_id, task_id, dispatch_id, lease_expires_at AS due_at
				FROM attempts
				WHERE status = 'running' AND lease_expires_at <= statement_timestamp()
				UNION ALL
				SELECT tenant_id, id, current_dispatch_id, task_deadline_at
				FROM tasks
				WHERE status IN ('queued', 'retry_wait')
				  AND task_deadline_at <= statement_timestamp()
			) AS due
			ORDER BY due_at, task_id LIMIT ?
		`, limit).Scan(&candidates).Error
	return candidates, err
}

func recoverCandidate(tx *gorm.DB, candidate sweepCandidate, outcome *sweepOutcome) error {
	if outcome.task.CurrentDispatchID != candidate.DispatchID {
		return nil
	}
	if outcome.task.Status == "running" {
		transition, attempt, err := recoverAttempt(tx, outcome.task)
		outcome.transition = transition
		outcome.attempt = attempt
		return err
	}
	now, err := databaseTime(tx)
	if err != nil {
		return err
	}
	outcome.transition, err = expireTask(tx, outcome.task, now)
	return err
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

// Recheck the state under the task lock. A candidate selected before a
// suspension can still reference the same dispatch while the budget is paused.
func expireTask(tx *gorm.DB, lockedTask taskSnapshot, now time.Time) (execution.Transition, error) {
	if !lockedTask.deadlineElapsed(now) {
		return execution.Transition{}, nil
	}
	switch lockedTask.Status {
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
