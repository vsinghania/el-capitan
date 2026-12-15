package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/vsinghania/workflow-engine/internal/orchestration"
	platformpostgres "github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/workflowrun"
	"gorm.io/gorm"
)

type eventRepository struct {
	database *gorm.DB
}

func NewEventRepository(database *gorm.DB) orchestration.IEventRepository {
	return &eventRepository{database: database}
}

func (repository *eventRepository) Discover(ctx context.Context, limit int) ([]orchestration.EventKey, orchestration.Backlog, error) {
	database := repository.database.WithContext(ctx)
	var events []orchestration.EventKey
	if err := database.Raw(`
		SELECT id, tenant_id, workflow_run_id AS run_id, processing_attempt_count AS retry_generation
		FROM workflow_events
		WHERE processed_at IS NULL AND next_eligible_at <= statement_timestamp()
		ORDER BY next_eligible_at, id
		LIMIT ?
	`, limit).Scan(&events).Error; err != nil {
		return nil, orchestration.Backlog{}, persistenceError("discover workflow events", err)
	}

	var sample struct {
		Pending          int
		OldestAgeSeconds float64
	}
	err := database.Raw(`
		SELECT count(*) AS pending,
		    COALESCE(GREATEST(EXTRACT(EPOCH FROM statement_timestamp() - min(created_at)), 0), 0)
		        AS oldest_age_seconds
		FROM (
		    SELECT created_at
		    FROM workflow_events
		    WHERE processed_at IS NULL
		    ORDER BY created_at, id
		    LIMIT 1000
		) pending_events
	`).Scan(&sample).Error
	if err != nil {
		return nil, orchestration.Backlog{}, persistenceError("sample workflow event backlog", err)
	}
	return events, orchestration.Backlog{
		Pending: sample.Pending, OldestAge: time.Duration(sample.OldestAgeSeconds * float64(time.Second)),
	}, nil
}

type lockedEvent struct {
	ProcessingAttemptCount int64
	ProcessedAt            *time.Time
	NextEligibleAt         time.Time
	NodeID                 string
	TaskID                 string
}

func (repository *eventRepository) Process(ctx context.Context, key orchestration.EventKey, apply orchestration.ApplyEvent) (orchestration.ProcessingResult, *int64, error) {
	var result orchestration.ProcessingResult
	var generation *int64
	err := repository.database.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var err error
		result, generation, err = processLockedEvent(ctx, tx, key, apply)
		return err
	})
	if err != nil {
		return orchestration.ProcessingResult{}, generation, persistenceError("process workflow event", err)
	}
	return result, nil, nil
}

func processLockedEvent(ctx context.Context, tx *gorm.DB, key orchestration.EventKey, apply orchestration.ApplyEvent) (orchestration.ProcessingResult, *int64, error) {
	var result orchestration.ProcessingResult
	status, runLocked, err := lockEventRun(tx, key)
	if err != nil {
		return result, nil, err
	}
	if !runLocked {
		result.Contended = true
		return result, nil, nil
	}
	event, eligible, err := lockEvent(tx, key)
	if err != nil || !eligible {
		return result, nil, err
	}
	generation := event.ProcessingAttemptCount

	switch status {
	case workflowrun.Running:
		result.Changes, err = applyToRun(ctx, tx, apply, key, event)
		if err != nil {
			return result, &generation, err
		}
	case workflowrun.Succeeded, workflowrun.Failed:
		// Another terminal event established the authoritative outcome.
	default:
		return result, &generation, orchestration.InvalidState("run has invalid status %s", status)
	}

	if err := acknowledgeEvent(tx, key); err != nil {
		return result, &generation, err
	}
	result.Processed = true
	return result, &generation, nil
}

func lockEventRun(tx *gorm.DB, key orchestration.EventKey) (workflowrun.Status, bool, error) {
	var run orchestration.Run
	locked := tx.Raw(`
		SELECT status FROM workflow_runs
		WHERE tenant_id = ? AND id = ?
		FOR NO KEY UPDATE SKIP LOCKED
	`, key.TenantID, key.RunID).Scan(&run)
	return run.Status, locked.RowsAffected != 0, locked.Error
}

func acknowledgeEvent(tx *gorm.DB, key orchestration.EventKey) error {
	acknowledged := tx.Exec(`
		UPDATE workflow_events
		SET processed_at = statement_timestamp()
		WHERE id = ? AND tenant_id = ? AND workflow_run_id = ? AND processed_at IS NULL
	`, key.ID, key.TenantID, key.RunID)
	return expectOne(acknowledged, "acknowledge workflow event")
}

func lockEvent(tx *gorm.DB, key orchestration.EventKey) (lockedEvent, bool, error) {
	var event lockedEvent
	locked := tx.Raw(`
		SELECT runtime_node_id AS node_id, task_id, processed_at, processing_attempt_count, next_eligible_at
		FROM workflow_events
		WHERE id = ? AND tenant_id = ? AND workflow_run_id = ?
		FOR NO KEY UPDATE
	`, key.ID, key.TenantID, key.RunID).Scan(&event)
	if locked.Error != nil || locked.RowsAffected == 0 || event.ProcessedAt != nil {
		return event, false, locked.Error
	}
	var now time.Time
	err := tx.Raw("SELECT statement_timestamp()").Scan(&now).Error
	return event, !event.NextEligibleAt.After(now), err
}

func applyToRun(ctx context.Context, tx *gorm.DB, apply orchestration.ApplyEvent, key orchestration.EventKey, event lockedEvent) (orchestration.Changes, error) {
	var run orchestration.Run
	err := expectOne(tx.Raw(`
		SELECT status, input, output_mapping AS output, output_schema
		FROM workflow_runs
		WHERE tenant_id = ? AND id = ?
	`, key.TenantID, key.RunID).Scan(&run), "read locked run")
	if err != nil {
		return orchestration.Changes{}, err
	}
	eventTx := &eventTransaction{database: tx, key: key}
	return apply(ctx, eventTx, orchestration.Event{EventKey: key, NodeID: event.NodeID, TaskID: event.TaskID}, run)
}

func (repository *eventRepository) RecordFailure(ctx context.Context, key orchestration.EventKey, generation int64, delay time.Duration, classification string) error {
	// A single statement is a separate transaction. It may wait for an active
	// event lock, then rechecks acknowledgement and generation under that lock.
	err := repository.database.WithContext(ctx).Exec(`
		UPDATE workflow_events
		SET processing_attempt_count = processing_attempt_count + 1,
		    next_eligible_at = clock_timestamp() + (? * interval '1 millisecond'),
		    last_processing_error = ?
		WHERE id = ? AND tenant_id = ? AND workflow_run_id = ?
		    AND processed_at IS NULL AND processing_attempt_count = ?
	`, delay.Milliseconds(), classification, key.ID, key.TenantID, key.RunID, generation).Error
	return persistenceError("record workflow event failure", err)
}

func expectOne(result *gorm.DB, operation string) error {
	if result.Error != nil {
		return fmt.Errorf("%s: %w", operation, result.Error)
	}
	if result.RowsAffected != 1 {
		return orchestration.InvalidState("%s affected %d rows", operation, result.RowsAffected)
	}
	return nil
}

func persistenceError(operation string, err error) error {
	if err == nil {
		return nil
	}
	if platformpostgres.IsUnavailable(err) {
		err = errors.Join(orchestration.ErrStorageOffline, err)
	}
	return fmt.Errorf("%s: %w", operation, err)
}
