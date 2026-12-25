package postgres

import (
	"fmt"

	"github.com/vsinghania/el-capitan/internal/execution"
	"gorm.io/gorm"
)

func expireSuspensions(database *gorm.DB, limit int) (execution.SweepResult, error) {
	candidates, err := findSuspensionExpiryCandidates(database, limit)
	if err != nil {
		return execution.SweepResult{}, fmt.Errorf("scan %s: %w", execution.ExpireSuspensions, err)
	}
	return processCandidates(database, execution.ExpireSuspensions, candidates, func(tx *gorm.DB, candidate sweepCandidate, outcome *sweepOutcome) error {
		transition, err := expireSuspension(tx, outcome.task, candidate.SuspensionID)
		outcome.transition = transition
		return err
	})
}

func findSuspensionExpiryCandidates(database *gorm.DB, limit int) ([]sweepCandidate, error) {
	var candidates []sweepCandidate
	err := database.Raw(`
			SELECT tenant_id, task_id, id AS suspension_id, expires_at AS due_at, statement_timestamp() AS scanned_at
			FROM task_suspensions
			WHERE status = 'waiting' AND expires_at <= statement_timestamp()
			ORDER BY expires_at, id LIMIT ?
		`, limit).Scan(&candidates).Error
	return candidates, err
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
	if suspension.ExpiresAt == nil || now.Before(*suspension.ExpiresAt) {
		return execution.Transition{}, nil
	}
	err = endSuspension(tx, lockedTask, suspension, "expired", execution.SuspensionTimeout, now, map[string]any{"expired_at": now})
	return execution.Transition{Status: "failed", Reason: execution.SuspensionTimeout}, err
}
