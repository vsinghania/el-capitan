package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/vsinghania/workflow-engine/internal/execution"
	"gorm.io/gorm"
)

type repository struct {
	database *gorm.DB
	lease    execution.LeasePolicy
}

func NewRepository(database *gorm.DB, lease execution.LeasePolicy) execution.IExecutionRepository {
	return &repository{database: database, lease: lease}
}

func (repository *repository) CountRegisteredTaskTypes(ctx context.Context, taskTypes []string) (int, error) {
	var registeredTaskTypeCount int64
	err := repository.database.WithContext(ctx).Table("legacy_task_definitions").
		Where("type IN ?", taskTypes).Count(&registeredTaskTypeCount).Error
	return int(registeredTaskTypeCount), err
}

func (repository *repository) ClaimDispatch(ctx context.Context, claimRequest execution.Claim, attemptID string) (*execution.Assignment, error) {
	var assignment *execution.Assignment
	var attemptCreated bool
	err := repository.database.WithContext(ctx).Transaction(func(transaction *gorm.DB) error {
		var err error
		assignment, attemptCreated, err = claimDispatch(transaction, claimRequest, attemptID, repository.lease)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("claim dispatch: %w", err)
	}
	if attemptCreated {
		slog.InfoContext(ctx, "task claimed", "job_id", assignment.JobID, "task_id", assignment.TaskID,
			"attempt_id", assignment.AttemptID, "worker_id", claimRequest.WorkerID,
			"fencing_token", assignment.FencingToken, "correlation_id", assignment.CorrelationID)
	}
	return assignment, nil
}

func claimDispatch(transaction *gorm.DB, claimRequest execution.Claim, attemptID string, lease execution.LeasePolicy) (*execution.Assignment, bool, error) {
	lockedTask, err := lockTask(transaction, claimRequest.TaskID, false)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, false, nil
	}
	if err != nil || lockedTask.Type != claimRequest.TaskType || lockedTask.CurrentDispatchID != claimRequest.DispatchID {
		return nil, false, err
	}
	if lockedTask.Status == "running" {
		assigned, err := replayClaim(transaction, lockedTask, claimRequest, lease.Heartbeat)
		return assigned, false, err
	}
	if lockedTask.Status != "queued" || lockedTask.AttemptCount >= lockedTask.MaxAttempts {
		return nil, false, nil
	}

	// Claim and reconciliation both take task then outbox. Publication never
	// takes the task lock. A committed claim can predate the publication marker.
	marker := transaction.Exec(`
		UPDATE outbox SET claimed_at = clock_timestamp()
		WHERE task_id = ? AND id = ? AND task_type = ? AND claimed_at IS NULL
	`, lockedTask.ID, claimRequest.DispatchID, lockedTask.Type)
	if marker.Error != nil || marker.RowsAffected == 0 {
		return nil, false, marker.Error
	}
	now, err := databaseTime(transaction)
	if err != nil {
		return nil, false, err
	}
	deadline := now.Add(time.Duration(lockedTask.AttemptTimeoutMS) * time.Millisecond)
	newAttempt := attemptRecord{
		ID: attemptID, TaskID: lockedTask.ID, DispatchID: claimRequest.DispatchID, WorkerID: claimRequest.WorkerID,
		RequestID: claimRequest.RequestID, Number: lockedTask.AttemptCount + 1, FencingToken: int64(lockedTask.AttemptCount) + 1,
		Status: "running", StartedAt: now, DeadlineAt: deadline, LeaseExpiresAt: minTime(deadline, now.Add(lease.Duration)),
	}
	if err := transaction.Omit("FinishedAt", "ErrorCode", "CompletionFingerprint").Create(&newAttempt).Error; err != nil {
		return nil, false, err
	}
	if err := updateTaskAndJobStatus(transaction, lockedTask, "running", now, map[string]any{"attempt_count": newAttempt.Number}); err != nil {
		return nil, false, err
	}
	return lockedTask.toAssignment(newAttempt, now, lease.Heartbeat), true, nil
}

func replayClaim(transaction *gorm.DB, lockedTask taskSnapshot, claimRequest execution.Claim, heartbeat time.Duration) (*execution.Assignment, error) {
	var attempt attemptRecord
	err := transaction.Where("dispatch_id = ? AND task_id = ?", claimRequest.DispatchID, lockedTask.ID).Take(&attempt).Error
	if err != nil {
		return nil, err
	}
	now, err := databaseTime(transaction)
	if err != nil || attempt.WorkerID != claimRequest.WorkerID || attempt.RequestID != claimRequest.RequestID ||
		!attempt.isCurrent(lockedTask) || attempt.expiredReason(now) != "" {
		return nil, err
	}
	return lockedTask.toAssignment(attempt, now, heartbeat), nil
}

// The task row is the serialization point. Sweepers skip busy rows and
// revalidate mutable state with a fresh database clock after locking.
func lockTask(transaction *gorm.DB, taskID string, skipLocked bool) (taskSnapshot, error) {
	query := `
		SELECT tasks.id, tasks.job_id, tasks.type, tasks.input, tasks.status,
		       tasks.attempt_count, tasks.max_attempts, tasks.attempt_timeout_ms,
		       tasks.current_dispatch_id, tasks.next_eligible_at, tasks.retry_base_ms,
		       tasks.retry_cap_ms, jobs.correlation_id
		FROM tasks
		JOIN jobs ON jobs.id = tasks.job_id
		WHERE tasks.id = ?
		FOR UPDATE OF tasks
	`
	if skipLocked {
		query += " SKIP LOCKED"
	}
	var lockedTask taskSnapshot
	taskQuery := transaction.Raw(query, taskID).Scan(&lockedTask)
	if taskQuery.Error == nil && taskQuery.RowsAffected == 0 {
		return lockedTask, gorm.ErrRecordNotFound
	}
	return lockedTask, taskQuery.Error
}

func databaseTime(transaction *gorm.DB) (time.Time, error) {
	var now time.Time
	err := transaction.Raw("SELECT clock_timestamp()").Scan(&now).Error
	return now, err
}

func minTime(first, second time.Time) time.Time {
	if first.Before(second) {
		return first
	}
	return second
}

func (repository *repository) CheckAttemptOwnership(ctx context.Context, owner execution.Ownership) error {
	return repository.database.WithContext(ctx).Transaction(func(transaction *gorm.DB) error {
		_, _, err := activeAttempt(transaction, owner)
		return err
	})
}

func activeAttempt(transaction *gorm.DB, owner execution.Ownership) (attemptRecord, time.Time, error) {
	task, attempt, err := lockOwnedAttempt(transaction, owner)
	if err != nil {
		return attempt, time.Time{}, err
	}
	now, err := databaseTime(transaction)
	if err == nil && (!attempt.isCurrent(task) || attempt.expiredReason(now) != "") {
		err = execution.ErrStaleOwner
	}
	return attempt, now, err
}

func (repository *repository) RenewLease(ctx context.Context, owner execution.Ownership) (execution.LeaseTiming, error) {
	var timing execution.LeaseTiming
	err := repository.database.WithContext(ctx).Transaction(func(transaction *gorm.DB) error {
		ownedAttempt, now, err := activeAttempt(transaction, owner)
		if err != nil {
			return err
		}
		renewedExpiry := minTime(ownedAttempt.DeadlineAt, now.Add(repository.lease.Duration))
		if renewedExpiry.After(ownedAttempt.LeaseExpiresAt) {
			ownedAttempt.LeaseExpiresAt = renewedExpiry
		}
		timing = ownedAttempt.timing(now)
		return transaction.Model(&ownedAttempt).Updates(map[string]any{
			"lease_expires_at": ownedAttempt.LeaseExpiresAt, "last_heartbeat_at": now,
		}).Error
	})
	if err != nil {
		return execution.LeaseTiming{}, fmt.Errorf("renew attempt lease: %w", err)
	}
	return timing, nil
}

func lockOwnedAttempt(transaction *gorm.DB, owner execution.Ownership) (taskSnapshot, attemptRecord, error) {
	var ownedAttempt attemptRecord
	lockedTask, err := lockTask(transaction, owner.TaskID, false)
	if err == nil {
		err = transaction.Where("id = ? AND task_id = ? AND worker_id = ? AND fencing_token = ?",
			owner.AttemptID, owner.TaskID, owner.WorkerID, owner.FencingToken).Take(&ownedAttempt).Error
	}
	if errors.Is(err, gorm.ErrRecordNotFound) {
		err = execution.ErrStaleOwner
	}
	return lockedTask, ownedAttempt, err
}

func (repository *repository) GetTaskOutputSchema(ctx context.Context, taskID string) ([]byte, error) {
	var storedDefinition struct{ OutputSchema []byte }
	err := repository.database.WithContext(ctx).Table("legacy_task_definitions").
		Select("legacy_task_definitions.output_schema").
		Joins("JOIN tasks ON tasks.type = legacy_task_definitions.type").
		Where("tasks.id = ?", taskID).Take(&storedDefinition).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, execution.ErrStaleOwner
	}
	return storedDefinition.OutputSchema, err
}

func (repository *repository) FinalizeAttempt(ctx context.Context, completion execution.Completion, fingerprint string) (execution.Transition, error) {
	var lockedTask taskSnapshot
	var transition execution.Transition
	err := repository.database.WithContext(ctx).Transaction(func(transaction *gorm.DB) error {
		var err error
		lockedTask, transition, err = finalizeAttempt(transaction, completion, fingerprint)
		return err
	})
	if errors.Is(err, execution.ErrStaleOwner) {
		slog.InfoContext(ctx, "task completion rejected", "task_id", completion.TaskID, "attempt_id", completion.AttemptID,
			"worker_id", completion.WorkerID, "fencing_token", completion.FencingToken)
	}
	if err != nil {
		var databaseError *pgconn.PgError
		if len(completion.Result) > 0 && errors.As(err, &databaseError) {
			switch databaseError.Code {
			case "22003", "22P02", "22P05":
				return execution.Transition{}, fmt.Errorf("store task result: %w: %w", execution.ErrInvalidResult, err)
			}
		}
		return execution.Transition{}, fmt.Errorf("resolve attempt: %w", err)
	}
	if transition.Status != "" {
		slog.InfoContext(ctx, "task attempt completed", "job_id", lockedTask.JobID, "task_id", completion.TaskID,
			"attempt_id", completion.AttemptID, "worker_id", completion.WorkerID,
			"fencing_token", completion.FencingToken, "correlation_id", lockedTask.CorrelationID,
			"status", transition.Status, "error_code", transition.Reason, "attempt_error_code", completion.ErrorCode)
	}
	return transition, nil
}

func finalizeAttempt(transaction *gorm.DB, completion execution.Completion, fingerprint string) (taskSnapshot, execution.Transition, error) {
	owner := execution.Ownership{
		TaskID: completion.TaskID, AttemptID: completion.AttemptID, WorkerID: completion.WorkerID, FencingToken: completion.FencingToken,
	}
	lockedTask, ownedAttempt, err := lockOwnedAttempt(transaction, owner)
	if err != nil || ownedAttempt.CompletionFingerprint == fingerprint {
		return lockedTask, execution.Transition{}, err
	}
	now, err := databaseTime(transaction)
	if err != nil {
		return lockedTask, execution.Transition{}, err
	}
	if !ownedAttempt.isCurrent(lockedTask) || ownedAttempt.expiredReason(now) != "" {
		return lockedTask, execution.Transition{}, execution.ErrStaleOwner
	}

	outcome := attemptOutcome{status: "succeeded", fingerprint: fingerprint, result: completion.Result}
	if completion.ErrorCode != "" {
		outcome.status = "failed"
		outcome.reason = completion.ErrorCode
		outcome.retryable = completion.ErrorCode == execution.RetryableFailure
	}
	transition, err := persistAttemptOutcome(transaction, lockedTask, ownedAttempt, outcome, now)
	return lockedTask, transition, err
}

type attemptOutcome struct {
	status      string
	fingerprint string
	result      []byte
	reason      string
	retryable   bool
}

// Both completion and expiry end the attempt and commit the same task/job
// policy decision under the task lock. Only worker completions carry a fingerprint.
func persistAttemptOutcome(transaction *gorm.DB, lockedTask taskSnapshot, attempt attemptRecord, outcome attemptOutcome, now time.Time) (execution.Transition, error) {
	attemptChanges := map[string]any{"status": outcome.status, "finished_at": now}
	transition := execution.Transition{Status: "succeeded"}
	taskChanges := map[string]any{"result": nil, "error_code": nil, "next_eligible_at": nil}
	if outcome.fingerprint != "" {
		attemptChanges["completion_fingerprint"] = outcome.fingerprint
	}
	if outcome.reason != "" {
		attemptChanges["error_code"] = outcome.reason
		transition = applyFailure(lockedTask, attempt, outcome, now, taskChanges)
	} else {
		taskChanges["result"] = gorm.Expr("CAST(? AS json)", string(outcome.result))
	}
	if err := transaction.Model(&attempt).Updates(attemptChanges).Error; err != nil {
		return execution.Transition{}, err
	}
	return transition, updateTaskAndJobStatus(transaction, lockedTask, transition.Status, now, taskChanges)
}

func applyFailure(lockedTask taskSnapshot, attempt attemptRecord, outcome attemptOutcome, now time.Time, changes map[string]any) execution.Transition {
	if outcome.retryable && lockedTask.AttemptCount < lockedTask.MaxAttempts {
		delay := execution.RetryDelay(lockedTask.RetryBaseMS, lockedTask.RetryCapMS, attempt.Number, rand.Int64N)
		changes["next_eligible_at"] = now.Add(delay)
		return execution.Transition{Status: "retry_wait", Reason: outcome.reason, AttemptReason: outcome.reason}
	}
	reason := outcome.reason
	if outcome.retryable {
		reason = execution.AttemptsExhausted
	}
	changes["error_code"] = reason
	return execution.Transition{Status: "failed", Reason: reason, AttemptReason: outcome.reason}
}

func updateTaskAndJobStatus(transaction *gorm.DB, lockedTask taskSnapshot, nextStatus string, databaseTime time.Time, taskChanges map[string]any) error {
	taskChanges["status"] = nextStatus
	if err := transaction.Table("tasks").Where("id = ?", lockedTask.ID).Updates(taskChanges).Error; err != nil {
		return err
	}
	return transaction.Table("jobs").Where("id = ?", lockedTask.JobID).Updates(map[string]any{
		"status": nextStatus, "updated_at": databaseTime,
	}).Error
}

func (repository *repository) ListJobAttempts(ctx context.Context, jobID string) ([]execution.Attempt, error) {
	database := repository.database.WithContext(ctx)
	var jobExists bool
	if err := database.Raw("SELECT EXISTS (SELECT 1 FROM jobs WHERE id = ?)", jobID).Scan(&jobExists).Error; err != nil {
		return nil, fmt.Errorf("find job for attempt history: %w", err)
	}
	if !jobExists {
		return nil, execution.ErrJobNotFound
	}

	var attemptRecords []attemptRecord
	err := database.Joins("JOIN tasks ON tasks.id = attempts.task_id").
		Where("tasks.job_id = ?", jobID).Order("attempts.number").Find(&attemptRecords).Error
	if err != nil {
		return nil, fmt.Errorf("read attempt history: %w", err)
	}
	attempts := make([]execution.Attempt, 0, len(attemptRecords))
	for _, storedAttempt := range attemptRecords {
		attempts = append(attempts, storedAttempt.toDomain())
	}
	return attempts, nil
}
