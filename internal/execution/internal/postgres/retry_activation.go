package postgres

import (
	"fmt"

	"github.com/vsinghania/el-capitan/internal/execution"
	"gorm.io/gorm"
)

func activateRetries(database *gorm.DB, limit int, newDispatchID func() string) (execution.SweepResult, error) {
	candidates, err := findRetryActivationCandidates(database, limit)
	if err != nil {
		return execution.SweepResult{}, fmt.Errorf("scan %s: %w", execution.ActivateRetries, err)
	}
	return processCandidates(database, execution.ActivateRetries, candidates, func(tx *gorm.DB, candidate sweepCandidate, outcome *sweepOutcome) error {
		if outcome.task.CurrentDispatchID != candidate.DispatchID {
			return nil
		}
		transition, err := activateRetry(tx, outcome.task, newDispatchID)
		outcome.transition = transition
		return err
	})
}

func findRetryActivationCandidates(database *gorm.DB, limit int) ([]sweepCandidate, error) {
	var candidates []sweepCandidate
	err := database.Raw(`
			SELECT tenant_id, id AS task_id, current_dispatch_id AS dispatch_id, next_eligible_at AS due_at, statement_timestamp() AS scanned_at
			FROM tasks
			WHERE status = 'retry_wait' AND next_eligible_at <= statement_timestamp()
			ORDER BY next_eligible_at, id LIMIT ?
		`, limit).Scan(&candidates).Error
	return candidates, err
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
