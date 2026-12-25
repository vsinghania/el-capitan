package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/vsinghania/el-capitan/internal/schedule"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
	"gorm.io/gorm"
)

// NewRunWriter joins ordinary run admission to a schedule transaction.
type NewRunWriter func(*gorm.DB) workflowrun.IAdmissionWriter

// transaction is valid only while its schedule row is locked.
type transaction struct {
	database *gorm.DB
	runs     workflowrun.IAdmissionWriter
	current  schedule.Schedule
}

func (transaction *transaction) HasActiveRun(ctx context.Context) (bool, error) {
	var active bool
	err := transaction.database.WithContext(ctx).Raw(`
		SELECT EXISTS (
		    SELECT 1 FROM workflow_runs
		    WHERE tenant_id = ? AND schedule_id = ? AND status = 'running'
		)
	`, transaction.current.TenantID, transaction.current.ID).Row().Scan(&active)
	return active, err
}

func (transaction *transaction) LastRunFinishedAt(ctx context.Context) (*time.Time, error) {
	var finishedAt *time.Time
	err := transaction.database.WithContext(ctx).Raw(`
		SELECT CASE WHEN status <> 'running' THEN finished_at END
		FROM workflow_runs
		WHERE tenant_id = ? AND id = ?
	`, transaction.current.TenantID, transaction.current.LastRunID).Row().Scan(&finishedAt)
	if err != nil {
		// The foreign key makes a missing run an integrity failure, not a completion.
		return nil, fmt.Errorf("read last scheduled run: %w", err)
	}
	return utc(finishedAt), nil
}

func (transaction *transaction) AdmitRun(ctx context.Context, admission workflowrun.Admission) (string, bool, error) {
	origin := admission.Run.Schedule
	if origin == nil || origin.ScheduleID != transaction.current.ID {
		return "", false, errors.New("scheduled run does not originate from the locked schedule")
	}
	owner := tenant.TenantContext{TenantID: transaction.current.TenantID}
	run, created, err := transaction.runs.Admit(ctx, owner, admission)
	if err != nil || created {
		return run.ID, created, err
	}
	var existingID string
	err = transaction.database.WithContext(ctx).Raw(`
		SELECT id FROM workflow_runs
		WHERE tenant_id = ? AND schedule_id = ? AND scheduled_at = ?
	`, owner.TenantID, origin.ScheduleID, origin.ScheduledAt).Row().Scan(&existingID)
	if err != nil {
		return "", false, fmt.Errorf("find admitted occurrence: %w", err)
	}
	return existingID, false, nil
}
