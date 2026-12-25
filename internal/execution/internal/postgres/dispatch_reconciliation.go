package postgres

import (
	"errors"
	"fmt"
	"time"

	"github.com/vsinghania/el-capitan/internal/execution"
	"gorm.io/gorm"
)

func reconcileDispatches(database *gorm.DB, limit int, staleAge time.Duration) (execution.SweepResult, error) {
	candidates, err := findDispatchReconciliationCandidates(database, limit, staleAge)
	if err != nil {
		return execution.SweepResult{}, fmt.Errorf("scan %s: %w", execution.ReconcileDispatches, err)
	}
	result, err := processCandidates(database, execution.ReconcileDispatches, candidates, func(tx *gorm.DB, candidate sweepCandidate, outcome *sweepOutcome) error {
		if outcome.task.CurrentDispatchID != candidate.DispatchID {
			return nil
		}
		transition, queuedAge, err := reconcileDispatch(tx, outcome.task, staleAge)
		outcome.transition = transition
		outcome.queuedAge = queuedAge
		return err
	})
	if ctxErr := database.Statement.Context.Err(); ctxErr != nil {
		return result, errors.Join(err, ctxErr)
	}

	// Cap the depth measurement to avoid scanning the entire unpublished backlog.
	depthErr := database.Raw(`
        SELECT count(*) FROM (SELECT id FROM outbox WHERE published_at IS NULL AND cancelled_at IS NULL LIMIT 1000) AS pending
    `).Scan(&result.PendingPublications).Error
	return result, errors.Join(err, depthErr)
}

func findDispatchReconciliationCandidates(database *gorm.DB, limit int, staleAge time.Duration) ([]sweepCandidate, error) {
	var candidates []sweepCandidate
	err := database.Raw(`
			SELECT tenant_id, task_id, id AS dispatch_id, GREATEST(published_at, reconciliation_anchor) + (? * interval '1 millisecond') AS due_at,
			       statement_timestamp() AS scanned_at
			FROM outbox
			WHERE published_at IS NOT NULL AND claimed_at IS NULL AND cancelled_at IS NULL
			  AND GREATEST(published_at, reconciliation_anchor) <= statement_timestamp() - (? * interval '1 millisecond')
			ORDER BY GREATEST(published_at, reconciliation_anchor), id LIMIT ?
		`, staleAge.Milliseconds(), staleAge.Milliseconds(), limit).Scan(&candidates).Error
	return candidates, err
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
