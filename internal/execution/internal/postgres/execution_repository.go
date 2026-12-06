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

func (repository *repository) RegisteredTypes(ctx context.Context, types []string) (int, error) {
	var count int64
	err := repository.database.WithContext(ctx).Table("task_definitions").
		Where("type IN ?", types).Count(&count).Error
	return int(count), err
}

func (repository *repository) Claim(ctx context.Context, request execution.Claim, attemptID string) (*execution.Assignment, error) {
	var assignment *execution.Assignment
	var created bool
	err := repository.database.WithContext(ctx).Transaction(func(transaction *gorm.DB) error {
		var err error
		assignment, created, err = claimDispatch(transaction, request, attemptID)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("claim dispatch: %w", err)
	}
	if created {
		slog.InfoContext(ctx, "task claimed", "job_id", assignment.JobID, "task_id", assignment.TaskID,
			"attempt_id", assignment.AttemptID, "worker_id", request.WorkerID,
			"fencing_token", assignment.FencingToken, "correlation_id", assignment.CorrelationID)
	}
	return assignment, nil
}

func claimDispatch(transaction *gorm.DB, request execution.Claim, attemptID string) (*execution.Assignment, bool, error) {
	task, err := lockTask(transaction, request.TaskID)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, false, nil
	}
	if err != nil || task.Type != request.Type {
		return nil, false, err
	}
	var now time.Time
	if err := transaction.Raw("SELECT clock_timestamp()").Scan(&now).Error; err != nil {
		return nil, false, err
	}
	var previous attemptRecord
	err = transaction.Where("dispatch_id = ? AND task_id = ?", request.DispatchID, task.ID).Take(&previous).Error
	if err == nil {
		if previous.WorkerID == request.WorkerID && previous.RequestID == request.RequestID &&
			previous.Status == "running" && task.Status == "running" &&
			previous.Number == task.AttemptCount && now.Before(previous.DeadlineAt) {
			return task.assignment(previous), false, nil
		}
		return nil, false, nil
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, false, err
	}
	if task.Status != "queued" || task.AttemptCount >= task.MaxAttempts {
		return nil, false, nil
	}
	var matches int64
	err = transaction.Table("outbox").Where("id = ? AND task_id = ? AND task_type = ?",
		request.DispatchID, task.ID, task.Type).Count(&matches).Error
	if err != nil || matches == 0 {
		return nil, false, err
	}

	attempt := attemptRecord{
		ID: attemptID, TaskID: task.ID, DispatchID: request.DispatchID, WorkerID: request.WorkerID,
		RequestID: request.RequestID, Number: task.AttemptCount + 1, FencingToken: int64(task.AttemptCount) + 1,
		Status: "running", StartedAt: now, DeadlineAt: now.Add(time.Duration(task.AttemptTimeoutMS) * time.Millisecond),
	}
	if err := transaction.Omit("FinishedAt", "ErrorCode", "CompletionFingerprint").Create(&attempt).Error; err != nil {
		return nil, false, err
	}
	if err := updateStates(transaction, task, "running", now, map[string]any{"attempt_count": attempt.Number}); err != nil {
		return nil, false, err
	}
	return task.assignment(attempt), true, nil
}

// The task row is the serialization point for both claim and completion.
// PostgreSQL time must be sampled only after waiting for this lock.
func lockTask(transaction *gorm.DB, taskID string) (taskSnapshot, error) {
	var task taskSnapshot
	result := transaction.Raw(`
		SELECT tasks.id, tasks.job_id, tasks.type, tasks.input, tasks.status,
		       tasks.attempt_count, tasks.max_attempts, tasks.attempt_timeout_ms,
		       jobs.correlation_id
		FROM tasks
		JOIN jobs ON jobs.id = tasks.job_id
		WHERE tasks.id = ?
		FOR UPDATE OF tasks
	`, taskID).Scan(&task)
	if result.Error == nil && result.RowsAffected == 0 {
		return task, gorm.ErrRecordNotFound
	}
	return task, result.Error
}

func (repository *repository) OutputSchema(ctx context.Context, taskID string) ([]byte, error) {
	var schema struct{ OutputSchema []byte }
	err := repository.database.WithContext(ctx).Table("task_definitions").
		Select("task_definitions.output_schema").
		Joins("JOIN tasks ON tasks.type = task_definitions.type").
		Where("tasks.id = ?", taskID).Take(&schema).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, execution.ErrStaleOwner
	}
	return schema.OutputSchema, err
}

func (repository *repository) Resolve(ctx context.Context, request execution.Completion, fingerprint string) error {
	var task taskSnapshot
	var changed bool
	err := repository.database.WithContext(ctx).Transaction(func(transaction *gorm.DB) error {
		var err error
		task, changed, err = resolveAttempt(transaction, request, fingerprint)
		return err
	})
	if errors.Is(err, execution.ErrStaleOwner) {
		slog.InfoContext(ctx, "task completion rejected", "task_id", request.TaskID, "attempt_id", request.AttemptID,
			"worker_id", request.WorkerID, "fencing_token", request.FencingToken)
	}
	if err != nil {
		var databaseError *pgconn.PgError
		if len(request.Result) > 0 && errors.As(err, &databaseError) {
			switch databaseError.Code {
			case "22003", "22P02", "22P05":
				return fmt.Errorf("store task result: %w: %w", execution.ErrInvalidResult, err)
			}
		}
		return fmt.Errorf("resolve attempt: %w", err)
	}
	if changed {
		slog.InfoContext(ctx, "task completed", "job_id", task.JobID, "task_id", request.TaskID,
			"attempt_id", request.AttemptID, "worker_id", request.WorkerID,
			"fencing_token", request.FencingToken, "correlation_id", task.CorrelationID,
			"error_code", request.ErrorCode)
	}
	return nil
}

func resolveAttempt(transaction *gorm.DB, request execution.Completion, fingerprint string) (taskSnapshot, bool, error) {
	task, err := lockTask(transaction, request.TaskID)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return task, false, execution.ErrStaleOwner
	}
	if err != nil {
		return task, false, err
	}
	var attempt attemptRecord
	err = transaction.Where("id = ? AND task_id = ? AND worker_id = ? AND fencing_token = ?",
		request.AttemptID, request.TaskID, request.WorkerID, request.FencingToken).Take(&attempt).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return task, false, execution.ErrStaleOwner
	}
	if err != nil {
		return task, false, err
	}
	if attempt.CompletionFingerprint == fingerprint {
		return task, false, nil
	}
	var now time.Time
	if err := transaction.Raw("SELECT clock_timestamp()").Scan(&now).Error; err != nil {
		return task, false, err
	}
	if attempt.Status != "running" || task.Status != "running" ||
		attempt.Number != task.AttemptCount || !now.Before(attempt.DeadlineAt) {
		return task, false, execution.ErrStaleOwner
	}

	return task, true, finishAttempt(transaction, task, attempt, request, fingerprint, now)
}

func finishAttempt(transaction *gorm.DB, task taskSnapshot, attempt attemptRecord, request execution.Completion, fingerprint string, now time.Time) error {
	status := "succeeded"
	attemptChanges := map[string]any{"finished_at": now, "completion_fingerprint": fingerprint}
	taskChanges := make(map[string]any)
	if request.ErrorCode != "" {
		status = "failed"
		attemptChanges["error_code"] = request.ErrorCode
		taskChanges["error_code"] = request.ErrorCode
	} else {
		taskChanges["result"] = gorm.Expr("CAST(? AS json)", string(request.Result))
	}
	attemptChanges["status"] = status
	if err := transaction.Model(&attempt).Updates(attemptChanges).Error; err != nil {
		return err
	}
	return updateStates(transaction, task, status, now, taskChanges)
}

func updateStates(transaction *gorm.DB, task taskSnapshot, status string, now time.Time, changes map[string]any) error {
	changes["status"] = status
	if err := transaction.Table("tasks").Where("id = ?", task.ID).Updates(changes).Error; err != nil {
		return err
	}
	return transaction.Table("jobs").Where("id = ?", task.JobID).Updates(map[string]any{
		"status": status, "updated_at": now,
	}).Error
}

func (repository *repository) ListAttempts(ctx context.Context, jobID string) ([]execution.Attempt, error) {
	database := repository.database.WithContext(ctx)
	var exists bool
	if err := database.Raw("SELECT EXISTS (SELECT 1 FROM jobs WHERE id = ?)", jobID).Scan(&exists).Error; err != nil {
		return nil, fmt.Errorf("find job for attempt history: %w", err)
	}
	if !exists {
		return nil, execution.ErrJobNotFound
	}

	var records []attemptRecord
	err := database.Joins("JOIN tasks ON tasks.id = attempts.task_id").
		Where("tasks.job_id = ?", jobID).Order("attempts.number").Find(&records).Error
	if err != nil {
		return nil, fmt.Errorf("read attempt history: %w", err)
	}
	attempts := make([]execution.Attempt, 0, len(records))
	for _, record := range records {
		attempts = append(attempts, record.toDomain())
	}
	return attempts, nil
}
