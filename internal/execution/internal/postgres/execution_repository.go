package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/vsinghania/workflow-engine/internal/execution"
	"gorm.io/gorm"
)

type repository struct {
	database *gorm.DB
}

func NewRepository(database *gorm.DB) execution.IExecutionRepository {
	return &repository{database: database}
}

func (repository *repository) CountRegisteredTaskTypes(ctx context.Context, taskTypes []string) (int, error) {
	var registeredTaskTypeCount int64
	err := repository.database.WithContext(ctx).Table("task_definitions").
		Where("type IN ?", taskTypes).Count(&registeredTaskTypeCount).Error
	return int(registeredTaskTypeCount), err
}

func (repository *repository) ClaimDispatch(ctx context.Context, claimRequest execution.Claim, attemptID string) (*execution.Assignment, error) {
	var assignment *execution.Assignment
	var attemptCreated bool
	err := repository.database.WithContext(ctx).Transaction(func(transaction *gorm.DB) error {
		var err error
		assignment, attemptCreated, err = claimDispatch(transaction, claimRequest, attemptID)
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

func claimDispatch(transaction *gorm.DB, claimRequest execution.Claim, attemptID string) (*execution.Assignment, bool, error) {
	lockedTask, err := lockTask(transaction, claimRequest.TaskID)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, false, nil
	}
	if err != nil || lockedTask.Type != claimRequest.TaskType {
		return nil, false, err
	}
	var databaseTime time.Time
	if err := transaction.Raw("SELECT clock_timestamp()").Scan(&databaseTime).Error; err != nil {
		return nil, false, err
	}
	var existingAttempt attemptRecord
	err = transaction.Where("dispatch_id = ? AND task_id = ?", claimRequest.DispatchID, lockedTask.ID).Take(&existingAttempt).Error
	if err == nil {
		if existingAttempt.WorkerID == claimRequest.WorkerID && existingAttempt.RequestID == claimRequest.RequestID &&
			existingAttempt.Status == "running" && lockedTask.Status == "running" &&
			existingAttempt.Number == lockedTask.AttemptCount && databaseTime.Before(existingAttempt.DeadlineAt) {
			return lockedTask.toAssignment(existingAttempt), false, nil
		}
		return nil, false, nil
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, false, err
	}
	if lockedTask.Status != "queued" || lockedTask.AttemptCount >= lockedTask.MaxAttempts {
		return nil, false, nil
	}
	var matchingDispatchCount int64
	err = transaction.Table("outbox").Where("id = ? AND task_id = ? AND task_type = ?",
		claimRequest.DispatchID, lockedTask.ID, lockedTask.Type).Count(&matchingDispatchCount).Error
	if err != nil || matchingDispatchCount == 0 {
		return nil, false, err
	}

	newAttempt := attemptRecord{
		ID: attemptID, TaskID: lockedTask.ID, DispatchID: claimRequest.DispatchID, WorkerID: claimRequest.WorkerID,
		RequestID: claimRequest.RequestID, Number: lockedTask.AttemptCount + 1, FencingToken: int64(lockedTask.AttemptCount) + 1,
		Status: "running", StartedAt: databaseTime, DeadlineAt: databaseTime.Add(time.Duration(lockedTask.AttemptTimeoutMS) * time.Millisecond),
	}
	if err := transaction.Omit("FinishedAt", "ErrorCode", "CompletionFingerprint").Create(&newAttempt).Error; err != nil {
		return nil, false, err
	}
	if err := updateTaskAndJobStatus(transaction, lockedTask, "running", databaseTime, map[string]any{"attempt_count": newAttempt.Number}); err != nil {
		return nil, false, err
	}
	return lockedTask.toAssignment(newAttempt), true, nil
}

// The task row is the serialization point for both claim and completion.
// PostgreSQL time must be sampled only after waiting for this lock.
func lockTask(transaction *gorm.DB, taskID string) (taskSnapshot, error) {
	var lockedTask taskSnapshot
	taskQuery := transaction.Raw(`
		SELECT tasks.id, tasks.job_id, tasks.type, tasks.input, tasks.status,
		       tasks.attempt_count, tasks.max_attempts, tasks.attempt_timeout_ms,
		       jobs.correlation_id
		FROM tasks
		JOIN jobs ON jobs.id = tasks.job_id
		WHERE tasks.id = ?
		FOR UPDATE OF tasks
	`, taskID).Scan(&lockedTask)
	if taskQuery.Error == nil && taskQuery.RowsAffected == 0 {
		return lockedTask, gorm.ErrRecordNotFound
	}
	return lockedTask, taskQuery.Error
}

func (repository *repository) GetTaskOutputSchema(ctx context.Context, taskID string) ([]byte, error) {
	var storedDefinition struct{ OutputSchema []byte }
	err := repository.database.WithContext(ctx).Table("task_definitions").
		Select("task_definitions.output_schema").
		Joins("JOIN tasks ON tasks.type = task_definitions.type").
		Where("tasks.id = ?", taskID).Take(&storedDefinition).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, execution.ErrStaleOwner
	}
	return storedDefinition.OutputSchema, err
}

func (repository *repository) FinalizeAttempt(ctx context.Context, completion execution.Completion, completionFingerprint string) error {
	var lockedTask taskSnapshot
	var attemptFinalized bool
	err := repository.database.WithContext(ctx).Transaction(func(transaction *gorm.DB) error {
		var err error
		lockedTask, attemptFinalized, err = finalizeAttempt(transaction, completion, completionFingerprint)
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
				return fmt.Errorf("store task result: %w: %w", execution.ErrInvalidResult, err)
			}
		}
		return fmt.Errorf("resolve attempt: %w", err)
	}
	if attemptFinalized {
		slog.InfoContext(ctx, "task completed", "job_id", lockedTask.JobID, "task_id", completion.TaskID,
			"attempt_id", completion.AttemptID, "worker_id", completion.WorkerID,
			"fencing_token", completion.FencingToken, "correlation_id", lockedTask.CorrelationID,
			"error_code", completion.ErrorCode)
	}
	return nil
}

func finalizeAttempt(transaction *gorm.DB, completion execution.Completion, completionFingerprint string) (taskSnapshot, bool, error) {
	lockedTask, err := lockTask(transaction, completion.TaskID)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return lockedTask, false, execution.ErrStaleOwner
	}
	if err != nil {
		return lockedTask, false, err
	}
	var ownedAttempt attemptRecord
	err = transaction.Where("id = ? AND task_id = ? AND worker_id = ? AND fencing_token = ?",
		completion.AttemptID, completion.TaskID, completion.WorkerID, completion.FencingToken).Take(&ownedAttempt).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return lockedTask, false, execution.ErrStaleOwner
	}
	if err != nil {
		return lockedTask, false, err
	}
	if ownedAttempt.CompletionFingerprint == completionFingerprint {
		return lockedTask, false, nil
	}
	var databaseTime time.Time
	if err := transaction.Raw("SELECT clock_timestamp()").Scan(&databaseTime).Error; err != nil {
		return lockedTask, false, err
	}
	if ownedAttempt.Status != "running" || lockedTask.Status != "running" ||
		ownedAttempt.Number != lockedTask.AttemptCount || !databaseTime.Before(ownedAttempt.DeadlineAt) {
		return lockedTask, false, execution.ErrStaleOwner
	}

	return lockedTask, true, persistAttemptOutcome(transaction, lockedTask, ownedAttempt, completion, completionFingerprint, databaseTime)
}

func persistAttemptOutcome(transaction *gorm.DB, lockedTask taskSnapshot, ownedAttempt attemptRecord, completion execution.Completion, completionFingerprint string, databaseTime time.Time) error {
	terminalStatus := "succeeded"
	attemptChanges := map[string]any{"finished_at": databaseTime, "completion_fingerprint": completionFingerprint}
	taskChanges := make(map[string]any)
	if completion.ErrorCode != "" {
		terminalStatus = "failed"
		attemptChanges["error_code"] = completion.ErrorCode
		taskChanges["error_code"] = completion.ErrorCode
	} else {
		taskChanges["result"] = gorm.Expr("CAST(? AS json)", string(completion.Result))
	}
	attemptChanges["status"] = terminalStatus
	if err := transaction.Model(&ownedAttempt).Updates(attemptChanges).Error; err != nil {
		return err
	}
	return updateTaskAndJobStatus(transaction, lockedTask, terminalStatus, databaseTime, taskChanges)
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
