package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/vsinghania/el-capitan/internal/execution"
	platformpostgres "github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/task"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/tenant/admission"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type repository struct {
	database *gorm.DB
	lease    execution.LeasePolicy
}

func NewRepository(database *gorm.DB, lease execution.LeasePolicy) execution.IExecutionRepository {
	return &repository{database: database, lease: lease}
}

func (repository *repository) ClaimDispatch(ctx context.Context, scope tenant.TenantContext, claimRequest execution.Claim, attemptID string) (*execution.Assignment, error) {
	var assignment *execution.Assignment
	var attemptCreated bool
	err := repository.database.WithContext(ctx).Transaction(func(transaction *gorm.DB) error {
		var err error
		assignment, attemptCreated, err = claimDispatch(transaction, scope, claimRequest, attemptID, repository.lease)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("claim dispatch: %w", err)
	}
	if attemptCreated {
		slog.InfoContext(ctx, "task claimed", "tenant_id", scope.TenantID, "task_id", assignment.TaskID,
			"attempt_id", assignment.AttemptID, "worker_id", claimRequest.WorkerID,
			"fencing_token", assignment.FencingToken, "correlation_id", assignment.CorrelationID)
	}
	return assignment, nil
}

func claimDispatch(transaction *gorm.DB, scope tenant.TenantContext, claimRequest execution.Claim, attemptID string, lease execution.LeasePolicy) (*execution.Assignment, bool, error) {
	lockedTask, err := lockTask(transaction, scope, claimRequest.TaskID, false)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, false, nil
	}
	if err != nil || !matchesDispatch(lockedTask, claimRequest) {
		return nil, false, err
	}
	if lockedTask.Status == "running" {
		assigned, err := replayClaim(transaction, lockedTask, claimRequest, lease.Heartbeat)
		return assigned, false, err
	}
	if lockedTask.Status != "queued" || lockedTask.FailureCount >= lockedTask.MaxAttempts {
		return nil, false, nil
	}

	marked, err := markDispatchClaimed(transaction, lockedTask, claimRequest.DispatchID)
	if err != nil || !marked {
		return nil, false, err
	}
	now, err := databaseTime(transaction)
	if err != nil {
		return nil, false, err
	}
	if lockedTask.deadlineElapsed(now) {
		_, err := expireTask(transaction, lockedTask, now)
		return nil, false, err
	}
	newAttempt := newClaimedAttempt(lockedTask, claimRequest, attemptID, lease.Duration, now)
	if err := insertClaimedAttempt(transaction, &newAttempt); err != nil {
		return nil, false, err
	}
	if err := updateTaskStatus(transaction, lockedTask, "running", now, map[string]any{"attempt_count": newAttempt.Number}); err != nil {
		return nil, false, err
	}
	assignment, err := assignmentWithResume(transaction, lockedTask, newAttempt, now, lease.Heartbeat)
	return assignment, true, err
}

func matchesDispatch(lockedTask taskSnapshot, claimRequest execution.Claim) bool {
	return lockedTask.DefinitionVersionID == claimRequest.DefinitionVersionID &&
		lockedTask.CurrentDispatchID == claimRequest.DispatchID
}

func markDispatchClaimed(transaction *gorm.DB, lockedTask taskSnapshot, dispatchID string) (bool, error) {
	// Claim and reconciliation both take task then outbox. Publication never
	// takes the task lock. A committed claim can predate the publication marker.
	marked := transaction.Exec(`
		UPDATE outbox SET claimed_at = clock_timestamp()
		WHERE tenant_id = ? AND task_id = ? AND id = ? AND definition_version_id = ? AND claimed_at IS NULL AND cancelled_at IS NULL
	`, lockedTask.TenantID, lockedTask.ID, dispatchID, lockedTask.DefinitionVersionID)
	return marked.RowsAffected != 0, marked.Error
}

func insertClaimedAttempt(transaction *gorm.DB, attempt *attemptRecord) error {
	return transaction.Omit(
		"FinishedAt", "ErrorCode", "CompletionFingerprint", "SuspensionOperationID",
		"SuspensionOperationFingerprint", "SuspensionOutcomeID",
	).Create(attempt).Error
}

func replayClaim(transaction *gorm.DB, lockedTask taskSnapshot, claimRequest execution.Claim, heartbeat time.Duration) (*execution.Assignment, error) {
	var attempt attemptRecord
	err := transaction.Where("tenant_id = ? AND dispatch_id = ? AND task_id = ?", lockedTask.TenantID, claimRequest.DispatchID, lockedTask.ID).Take(&attempt).Error
	if err != nil {
		return nil, err
	}
	now, err := databaseTime(transaction)
	if err != nil {
		return nil, err
	}
	if lockedTask.deadlineElapsed(now) {
		_, err := recoverExpiredAttempt(transaction, lockedTask, attempt, now)
		return nil, err
	}
	if attempt.WorkerID != claimRequest.WorkerID || attempt.RequestID != claimRequest.RequestID ||
		!attempt.hasValidOwnership(lockedTask, now) {
		return nil, nil
	}
	return assignmentWithResume(transaction, lockedTask, attempt, now, heartbeat)
}

// The task row is the serialization point. Sweepers skip busy rows and
// revalidate mutable state with a fresh database clock after locking.
func lockTask(transaction *gorm.DB, scope tenant.TenantContext, taskID string, skipLocked bool) (taskSnapshot, error) {
	query := `
		SELECT tasks.id, tasks.tenant_id, tasks.definition_version_id, tasks.input, tasks.status,
		       tasks.attempt_count, tasks.max_attempts, tasks.attempt_timeout_ms, tasks.task_deadline_at,
		       tasks.current_dispatch_id, tasks.next_eligible_at, tasks.retry_base_ms,
		       tasks.retry_cap_ms, tasks.correlation_id, tasks.failure_count, tasks.suspension_count,
		       tasks.max_suspensions, tasks.checkpoint_revision,
		       tasks.active_suspension_id, tasks.pending_resume_suspension_id, tasks.checkpoint_operation_id,
		       tasks.checkpoint_operation_fingerprint, tasks.checkpoint_attempt_id
		FROM tasks
		WHERE tasks.tenant_id = ? AND tasks.id = ?
		FOR UPDATE OF tasks
	`
	if skipLocked {
		query += " SKIP LOCKED"
	}
	var lockedTask taskSnapshot
	taskQuery := transaction.Raw(query, scope.TenantID, taskID).Scan(&lockedTask)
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

func (repository *repository) CheckAttemptOwnership(ctx context.Context, scope tenant.TenantContext, owner execution.Ownership) error {
	return repository.database.WithContext(ctx).Transaction(func(transaction *gorm.DB) error {
		_, _, err := activeAttempt(transaction, scope, owner)
		return err
	})
}

func activeAttempt(transaction *gorm.DB, scope tenant.TenantContext, owner execution.Ownership) (attemptRecord, time.Time, error) {
	task, attempt, err := lockOwnedAttempt(transaction, scope, owner)
	if err != nil {
		return attempt, time.Time{}, err
	}
	now, err := validateCurrentAttempt(transaction, task, attempt)
	return attempt, now, err
}

// validateCurrentAttempt samples database time while the caller holds the task lock.
func validateCurrentAttempt(transaction *gorm.DB, lockedTask taskSnapshot, attempt attemptRecord) (time.Time, error) {
	now, err := databaseTime(transaction)
	if err != nil {
		return now, err
	}
	if !attempt.hasValidOwnership(lockedTask, now) {
		return now, execution.ErrStaleOwner
	}
	return now, nil
}

func (repository *repository) RenewLease(ctx context.Context, scope tenant.TenantContext, owner execution.Ownership) (execution.LeaseTiming, error) {
	var timing execution.LeaseTiming
	err := repository.database.WithContext(ctx).Transaction(func(transaction *gorm.DB) error {
		var err error
		timing, err = renewAttemptLease(transaction, scope, owner, repository.lease.Duration)
		return err
	})
	if err != nil {
		return execution.LeaseTiming{}, fmt.Errorf("renew attempt lease: %w", err)
	}
	return timing, nil
}

func renewAttemptLease(transaction *gorm.DB, scope tenant.TenantContext, owner execution.Ownership, leaseDuration time.Duration) (execution.LeaseTiming, error) {
	ownedAttempt, now, err := activeAttempt(transaction, scope, owner)
	if err != nil {
		return execution.LeaseTiming{}, err
	}
	renewedExpiry := minTime(ownedAttempt.DeadlineAt, now.Add(leaseDuration))
	if renewedExpiry.After(ownedAttempt.LeaseExpiresAt) {
		ownedAttempt.LeaseExpiresAt = renewedExpiry
	}
	timing := ownedAttempt.timing(now)
	err = transaction.Model(&ownedAttempt).Where("tenant_id = ?", scope.TenantID).Updates(map[string]any{
		"lease_expires_at": ownedAttempt.LeaseExpiresAt, "last_heartbeat_at": now,
	}).Error
	return timing, err
}

func lockOwnedAttempt(transaction *gorm.DB, scope tenant.TenantContext, owner execution.Ownership) (taskSnapshot, attemptRecord, error) {
	var ownedAttempt attemptRecord
	lockedTask, err := lockTask(transaction, scope, owner.TaskID, false)
	if err == nil {
		err = transaction.Where("tenant_id = ? AND id = ? AND task_id = ? AND worker_id = ? AND fencing_token = ?",
			scope.TenantID, owner.AttemptID, owner.TaskID, owner.WorkerID, owner.FencingToken).Take(&ownedAttempt).Error
	}
	if errors.Is(err, gorm.ErrRecordNotFound) {
		err = execution.ErrStaleOwner
	}
	return lockedTask, ownedAttempt, err
}

func (repository *repository) GetTaskOutputSchema(ctx context.Context, scope tenant.TenantContext, taskID string) ([]byte, error) {
	var storedDefinition struct{ OutputSchema []byte }
	err := repository.database.WithContext(ctx).Table("tasks").
		Select("v.output_schema").
		Joins("JOIN task_definition_versions v ON (v.tenant_id, v.id) = (tasks.definition_owner_id, tasks.definition_version_id)").
		Where("tasks.tenant_id = ? AND tasks.id = ?", scope.TenantID, taskID).Take(&storedDefinition).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, execution.ErrStaleOwner
	}
	return storedDefinition.OutputSchema, err
}

func (repository *repository) FinalizeAttempt(ctx context.Context, scope tenant.TenantContext, completion execution.Completion, fingerprint string) (execution.Transition, error) {
	var lockedTask taskSnapshot
	var transition execution.Transition
	err := repository.database.WithContext(ctx).Transaction(func(transaction *gorm.DB) error {
		var err error
		lockedTask, transition, err = finalizeAttempt(transaction, scope, completion, fingerprint)
		return err
	})
	if errors.Is(err, execution.ErrStaleOwner) {
		slog.InfoContext(ctx, "task completion rejected", "tenant_id", scope.TenantID, "task_id", completion.TaskID, "attempt_id", completion.AttemptID,
			"worker_id", completion.WorkerID, "fencing_token", completion.FencingToken)
	}
	if err != nil {
		return execution.Transition{}, completionStoreError(completion, err)
	}
	if transition.Status != "" {
		slog.InfoContext(ctx, "task attempt completed", "tenant_id", scope.TenantID, "task_id", completion.TaskID,
			"attempt_id", completion.AttemptID, "worker_id", completion.WorkerID,
			"fencing_token", completion.FencingToken, "correlation_id", lockedTask.CorrelationID,
			"status", transition.Status, "error_code", transition.Reason, "attempt_error_code", completion.ErrorCode)
	}
	return transition, nil
}

func completionStoreError(completion execution.Completion, err error) error {
	var databaseError *pgconn.PgError
	if len(completion.Result) > 0 && errors.As(err, &databaseError) {
		switch databaseError.Code {
		case "22003", "22P02", "22P05":
			return fmt.Errorf("store task result: %w: %w", execution.ErrInvalidResult, err)
		}
	}
	return fmt.Errorf("resolve attempt: %w", err)
}

func finalizeAttempt(transaction *gorm.DB, scope tenant.TenantContext, completion execution.Completion, fingerprint string) (taskSnapshot, execution.Transition, error) {
	owner := execution.Ownership{
		TaskID:       completion.TaskID,
		AttemptID:    completion.AttemptID,
		WorkerID:     completion.WorkerID,
		FencingToken: completion.FencingToken,
	}
	lockedTask, ownedAttempt, err := lockOwnedAttempt(transaction, scope, owner)
	if err != nil || ownedAttempt.CompletionFingerprint == fingerprint {
		return lockedTask, execution.Transition{}, err
	}
	now, err := validateCurrentAttempt(transaction, lockedTask, ownedAttempt)
	if err != nil {
		return lockedTask, execution.Transition{}, err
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

// Both completion and expiry end the attempt and commit the same task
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
		transition = applyFailure(lockedTask, outcome, now, taskChanges)
	} else {
		taskChanges["result"] = gorm.Expr("CAST(? AS json)", string(outcome.result))
	}
	if err := transaction.Model(&attempt).Where("tenant_id = ?", lockedTask.TenantID).Updates(attemptChanges).Error; err != nil {
		return execution.Transition{}, err
	}
	return transition, updateTaskStatus(transaction, lockedTask, transition.Status, now, taskChanges)
}

func applyFailure(lockedTask taskSnapshot, outcome attemptOutcome, now time.Time, changes map[string]any) execution.Transition {
	if outcome.retryable {
		failureCount := lockedTask.FailureCount + 1
		changes["failure_count"] = failureCount
		if lockedTask.deadlineElapsed(now) {
			changes["error_code"] = execution.TaskTimeout
			return execution.Transition{Status: "failed", Reason: execution.TaskTimeout, AttemptReason: outcome.reason}
		}
		if failureCount < lockedTask.MaxAttempts {
			delay := execution.RetryDelay(lockedTask.RetryBaseMS, lockedTask.RetryCapMS, failureCount, rand.Int64N)
			changes["next_eligible_at"] = now.Add(delay)
			return execution.Transition{Status: "retry_wait", Reason: outcome.reason, AttemptReason: outcome.reason}
		}
	}
	reason := outcome.reason
	if outcome.retryable {
		reason = execution.AttemptsExhausted
	}
	changes["error_code"] = reason
	return execution.Transition{Status: "failed", Reason: reason, AttemptReason: outcome.reason}
}

func updateTaskStatus(transaction *gorm.DB, lockedTask taskSnapshot, nextStatus string, databaseTime time.Time, taskChanges map[string]any) error {
	taskChanges["status"] = nextStatus
	taskChanges["updated_at"] = databaseTime
	return transaction.Table("tasks").Where("tenant_id = ? AND id = ?", lockedTask.TenantID, lockedTask.ID).Updates(taskChanges).Error
}

func (repository *repository) ListTaskAttempts(ctx context.Context, scope tenant.TenantContext, taskID string, query execution.AttemptQuery) ([]execution.Attempt, error) {
	database := repository.database.WithContext(ctx)
	if err := requireTask(database, scope, taskID); err != nil {
		return nil, fmt.Errorf("find task for attempt history: %w", err)
	}

	var records []attemptRecord
	err := database.Where("tenant_id = ? AND task_id = ? AND number > ?", scope.TenantID, taskID, query.AfterNumber).
		Order("number").Limit(query.Limit).Find(&records).Error
	if err != nil {
		return nil, fmt.Errorf("read attempt history: %w", err)
	}
	attempts := make([]execution.Attempt, 0, len(records))
	for _, record := range records {
		attempts = append(attempts, record.toDomain())
	}
	return attempts, nil
}

func (repository *repository) GetInteractionSchemas(ctx context.Context, owner tenant.TenantContext, taskID string) (taskdefinition.InteractionSchemas, error) {
	var schemas taskdefinition.InteractionSchemas
	err := repository.database.WithContext(ctx).Table("tasks").
		Select("v.checkpoint_schema, v.suspension_request_schema, v.resume_input_schema").
		Joins("JOIN task_definition_versions v ON (v.tenant_id, v.id) = (tasks.definition_owner_id, tasks.definition_version_id)").
		Where("tasks.tenant_id = ? AND tasks.id = ?", owner.TenantID, taskID).Take(&schemas).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return schemas, execution.ErrStaleOwner
	}
	return schemas, interactionStoreError(err)
}

func (repository *repository) Checkpoint(ctx context.Context, scope tenant.TenantContext, request execution.CheckpointOperation, fingerprint string, validPayload bool) (int64, error) {
	var revision int64
	err := repository.database.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var err error
		revision, err = persistCheckpoint(tx, scope, request, fingerprint, validPayload)
		return err
	})
	return revision, interactionStoreError(err)
}

func persistCheckpoint(tx *gorm.DB, scope tenant.TenantContext, request execution.CheckpointOperation, fingerprint string, validPayload bool) (int64, error) {
	lockedTask, attempt, err := lockOwnedAttempt(tx, scope, request.Ownership)
	if err != nil {
		return 0, err
	}
	// A matching committed write remains replayable after the lease ends.
	if lockedTask.CheckpointOperationID == request.OperationID {
		if lockedTask.CheckpointAttemptID != attempt.ID || lockedTask.CheckpointOperationFingerprint != fingerprint {
			return 0, execution.ErrInteractionConflict
		}
		return lockedTask.CheckpointRevision, nil
	}
	now, err := validateCurrentAttempt(tx, lockedTask, attempt)
	if err != nil {
		return 0, err
	}
	if lockedTask.CheckpointRevision != request.ExpectedRevision {
		return 0, execution.ErrInteractionConflict
	}
	if !validPayload || request.ConsumeResumeInput && lockedTask.PendingResumeSuspensionID == "" {
		return 0, execution.ErrInvalidCheckpoint
	}
	if err := rejectUsedSuspensionOperation(tx, lockedTask, request.OperationID); err != nil {
		return 0, err
	}
	changes, err := stageCheckpoint(tx, lockedTask, request, fingerprint, now)
	if err != nil {
		return 0, err
	}
	revision := lockedTask.CheckpointRevision + 1
	return revision, updateTaskStatus(tx, lockedTask, lockedTask.Status, now, changes)
}

func (repository *repository) Suspend(ctx context.Context, scope tenant.TenantContext, request execution.SuspensionOperation, fingerprint, suspensionID string) (execution.SuspensionResult, bool, error) {
	var result execution.SuspensionResult
	var committed bool
	err := repository.database.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var err error
		result, committed, err = persistSuspension(tx, scope, request, fingerprint, suspensionID)
		return err
	})
	return result, committed && err == nil, interactionStoreError(err)
}

func persistSuspension(tx *gorm.DB, scope tenant.TenantContext, request execution.SuspensionOperation, fingerprint, suspensionID string) (execution.SuspensionResult, bool, error) {
	lockedTask, attempt, err := lockOwnedAttempt(tx, scope, request.Ownership)
	if err != nil {
		return execution.SuspensionResult{}, false, err
	}
	if attempt.SuspensionOperationID != "" {
		result, err := replaySuspension(attempt, request.OperationID, fingerprint)
		return result, false, err
	}
	now, err := validateCurrentAttempt(tx, lockedTask, attempt)
	if err != nil {
		return execution.SuspensionResult{}, false, err
	}
	if lockedTask.CheckpointRevision != request.ExpectedRevision || lockedTask.CheckpointOperationID == request.OperationID {
		return execution.SuspensionResult{}, false, execution.ErrInteractionConflict
	}
	if err := rejectUsedSuspensionOperation(tx, lockedTask, request.OperationID); err != nil {
		return execution.SuspensionResult{}, false, err
	}

	persistence := suspensionPersistence{
		lockedTask:  lockedTask,
		attempt:     attempt,
		operation:   request,
		fingerprint: fingerprint,
		resolvedAt:  now,
	}
	if code := suspensionError(lockedTask, request); code != "" {
		err := persistence.persistFailedSuspension(tx, code)
		return execution.SuspensionResult{ErrorCode: code}, true, err
	}
	result, err := persistence.persistSuccessfulSuspension(tx, suspensionID)
	return result, true, err
}

func replaySuspension(attempt attemptRecord, operationID, fingerprint string) (execution.SuspensionResult, error) {
	if attempt.SuspensionOperationID != operationID || attempt.SuspensionOperationFingerprint != fingerprint {
		return execution.SuspensionResult{}, execution.ErrInteractionConflict
	}
	return execution.SuspensionResult{SuspensionID: attempt.SuspensionOutcomeID, ErrorCode: attempt.ErrorCode}, nil
}

// suspensionPersistence holds an owned operation and the locked records
// for its writes within the caller's transaction.
type suspensionPersistence struct {
	lockedTask  taskSnapshot
	attempt     attemptRecord
	operation   execution.SuspensionOperation
	fingerprint string
	resolvedAt  time.Time
}

func (suspension suspensionPersistence) attemptChanges() map[string]any {
	return map[string]any{
		"finished_at":                      suspension.resolvedAt,
		"suspension_operation_id":          suspension.operation.OperationID,
		"suspension_operation_fingerprint": suspension.fingerprint,
	}
}

func (suspension suspensionPersistence) persistFailedSuspension(tx *gorm.DB, code string) error {
	attemptChanges := suspension.attemptChanges()
	attemptChanges["status"] = "failed"
	attemptChanges["error_code"] = code
	if err := tx.Model(&suspension.attempt).Where("tenant_id = ?", suspension.lockedTask.TenantID).Updates(attemptChanges).Error; err != nil {
		return err
	}
	return updateTaskStatus(tx, suspension.lockedTask, "failed", suspension.resolvedAt, map[string]any{"error_code": code})
}

func (suspension suspensionPersistence) persistSuccessfulSuspension(tx *gorm.DB, suspensionID string) (execution.SuspensionResult, error) {
	if err := insertSuspension(tx, suspension.lockedTask, suspension.operation, suspensionID, suspension.resolvedAt); err != nil {
		return execution.SuspensionResult{}, err
	}
	attemptChanges := suspension.attemptChanges()
	attemptChanges["status"] = "suspended"
	attemptChanges["suspension_outcome_id"] = suspensionID
	if err := tx.Model(&suspension.attempt).Where("tenant_id = ?", suspension.lockedTask.TenantID).Updates(attemptChanges).Error; err != nil {
		return execution.SuspensionResult{}, err
	}
	changes, err := stageCheckpoint(
		tx, suspension.lockedTask, suspension.operation.CheckpointOperation, suspension.fingerprint, suspension.resolvedAt,
	)
	if err != nil {
		return execution.SuspensionResult{}, err
	}
	changes["active_suspension_id"] = suspensionID
	changes["suspension_count"] = suspension.lockedTask.SuspensionCount + 1
	result := execution.SuspensionResult{SuspensionID: suspensionID}
	return result, updateTaskStatus(tx, suspension.lockedTask, "suspended", suspension.resolvedAt, changes)
}

func suspensionError(lockedTask taskSnapshot, request execution.SuspensionOperation) string {
	if lockedTask.SuspensionCount >= lockedTask.MaxSuspensions {
		return execution.SuspensionBudgetExhausted
	}
	if request.InvalidPayload || request.ConsumeResumeInput != (lockedTask.PendingResumeSuspensionID != "") {
		return execution.InvalidSuspension
	}
	return ""
}

func stageCheckpoint(tx *gorm.DB, task taskSnapshot, request execution.CheckpointOperation, fingerprint string, now time.Time) (map[string]any, error) {
	changes := map[string]any{
		"checkpoint_revision":              task.CheckpointRevision + 1,
		"checkpoint_state":                 jsonValue(request.State),
		"checkpoint_operation_id":          request.OperationID,
		"checkpoint_operation_fingerprint": fingerprint,
		"checkpoint_attempt_id":            request.AttemptID,
		"checkpoint_updated_at":            now,
	}
	if request.ConsumeResumeInput {
		if err := acknowledgeResume(tx, task, now, changes); err != nil {
			return nil, err
		}
	}
	return changes, nil
}

func acknowledgeResume(tx *gorm.DB, task taskSnapshot, now time.Time, changes map[string]any) error {
	result := tx.Table("task_suspensions").
		Where("tenant_id = ? AND task_id = ? AND id = ? AND status = 'resumed' AND resume_input_acknowledged_at IS NULL",
			task.TenantID, task.ID, task.PendingResumeSuspensionID).
		Update("resume_input_acknowledged_at", now)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return errors.New("pending resume input is missing from suspension history")
	}
	changes["pending_resume_suspension_id"] = nil
	return nil
}

func insertSuspension(tx *gorm.DB, task taskSnapshot, request execution.SuspensionOperation, suspensionID string, now time.Time) error {
	var expiresAt *time.Time
	if request.TimeoutMS != nil {
		expiresAt = new(now.Add(time.Duration(*request.TimeoutMS) * time.Millisecond))
	}
	var resumeSchema any
	if len(request.ResumeInputSchema) != 0 {
		resumeSchema = string(request.ResumeInputSchema)
	}
	return tx.Exec(`
		INSERT INTO task_suspensions (
			id, tenant_id, task_id, attempt_id, suspension_number, checkpoint_revision, checkpoint_snapshot,
			request, resume_input_schema, suspended_at, expires_at, status
		)
		VALUES (?, ?, ?, ?, ?, ?, CAST(? AS json), CAST(? AS json), CAST(? AS json), ?, ?, 'waiting')
	`, suspensionID, task.TenantID, task.ID, request.AttemptID, task.SuspensionCount+1, task.CheckpointRevision+1,
		string(request.State), string(request.Request), resumeSchema, now, expiresAt).Error
}

func rejectUsedSuspensionOperation(tx *gorm.DB, task taskSnapshot, operationID string) error {
	var exists bool
	err := tx.Raw(`
		SELECT EXISTS (
			SELECT 1 FROM attempts WHERE tenant_id = ? AND task_id = ? AND suspension_operation_id = ?
		)
	`, task.TenantID, task.ID, operationID).Scan(&exists).Error
	if err == nil && exists {
		return execution.ErrInteractionConflict
	}
	return err
}

func jsonValue(raw []byte) clause.Expr {
	return gorm.Expr("CAST(? AS json)", string(raw))
}

func (repository *repository) GetSuspension(ctx context.Context, scope tenant.TenantContext, target execution.SuspensionTarget) (execution.SuspensionHistory, error) {
	record, err := findSuspension(repository.database.WithContext(ctx), scope.TenantID, target)
	return record.history(), interactionStoreError(err)
}

func findSuspension(database *gorm.DB, owner tenant.TenantID, target execution.SuspensionTarget) (suspensionRecord, error) {
	var record suspensionRecord
	err := database.Where("tenant_id = ? AND task_id = ? AND id = ?", owner, target.TaskID, target.SuspensionID).Take(&record).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		err = task.ErrNotFound
	}
	return record, err
}

func (repository *repository) ListSuspensions(ctx context.Context, scope tenant.TenantContext, taskID string, query execution.SuspensionQuery) ([]execution.SuspensionSummary, error) {
	database := repository.database.WithContext(ctx)
	if err := requireTask(database, scope, taskID); err != nil {
		return nil, interactionStoreError(err)
	}
	var records []suspensionRecord
	err := database.Select(`
		id, attempt_id, suspension_number, checkpoint_revision, status, suspended_at, expires_at,
		resumed_at, resume_input_acknowledged_at, terminated_at, expired_at
	`).Where("tenant_id = ? AND task_id = ? AND suspension_number > ?", scope.TenantID, taskID, query.AfterNumber).
		Order("suspension_number").Limit(query.Limit).Find(&records).Error
	if err != nil {
		return nil, interactionStoreError(err)
	}
	items := make([]execution.SuspensionSummary, 0, len(records))
	for _, record := range records {
		items = append(items, record.summary())
	}
	return items, nil
}

func requireTask(database *gorm.DB, scope tenant.TenantContext, taskID string) error {
	var exists bool
	err := database.Raw("SELECT EXISTS (SELECT 1 FROM tasks WHERE tenant_id = ? AND id = ?)", scope.TenantID, taskID).Scan(&exists).Error
	if err == nil && !exists {
		return task.ErrNotFound
	}
	return err
}

func (repository *repository) Resume(ctx context.Context, scope tenant.TenantContext, request execution.ResumeRequest, fingerprint, dispatchID string, validPayload bool) (execution.SuspensionTransition, bool, error) {
	resolution := suspensionResolution{
		target:       request.SuspensionTarget,
		status:       "resumed",
		key:          request.Key,
		fingerprint:  fingerprint,
		input:        request.Input,
		dispatchID:   dispatchID,
		validPayload: validPayload,
	}
	return repository.resolveSuspension(ctx, scope, resolution)
}

func (repository *repository) Terminate(ctx context.Context, scope tenant.TenantContext, request execution.TerminateRequest, fingerprint string) (execution.SuspensionTransition, bool, error) {
	resolution := suspensionResolution{
		target:       request.SuspensionTarget,
		status:       "terminated",
		key:          request.Key,
		fingerprint:  fingerprint,
		reason:       request.Reason,
		validPayload: true,
	}
	return repository.resolveSuspension(ctx, scope, resolution)
}

type suspensionResolution struct {
	target       execution.SuspensionTarget
	status       string
	key          string
	fingerprint  string
	input        []byte
	dispatchID   string
	reason       string
	validPayload bool
}

func (resolution suspensionResolution) matchesHistory(record suspensionRecord) bool {
	if record.Status != resolution.status {
		return false
	}
	switch resolution.status {
	case "resumed":
		return record.ResumeOperationKey == resolution.key && record.ResumeOperationFingerprint == resolution.fingerprint
	case "terminated":
		return record.TerminationOperationKey == resolution.key && record.TerminationOperationFingerprint == resolution.fingerprint
	default:
		return false
	}
}

func (repository *repository) resolveSuspension(ctx context.Context, scope tenant.TenantContext, resolution suspensionResolution) (execution.SuspensionTransition, bool, error) {
	var result execution.SuspensionTransition
	committed := false
	err := repository.database.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := admission.RequireActive(tx, scope.TenantID); err != nil {
			return err
		}
		var err error
		result, committed, err = persistSuspensionResolution(tx, scope, resolution)
		return err
	})
	return result, committed && err == nil, interactionStoreError(err)
}

func persistSuspensionResolution(tx *gorm.DB, scope tenant.TenantContext, resolution suspensionResolution) (execution.SuspensionTransition, bool, error) {
	lockedTask, err := lockTask(tx, scope, resolution.target.TaskID, false)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return execution.SuspensionTransition{}, false, task.ErrNotFound
	}
	if err != nil {
		return execution.SuspensionTransition{}, false, err
	}
	suspension, err := findSuspension(tx, scope.TenantID, resolution.target)
	if err != nil {
		return execution.SuspensionTransition{}, false, err
	}
	if resolution.matchesHistory(suspension) {
		return execution.SuspensionTransition{
			SuspensionID: suspension.ID,
			Status:       suspension.Status,
			DispatchID:   suspension.ResumeDispatchID,
		}, false, nil
	}
	now, err := databaseTime(tx)
	if err != nil {
		return execution.SuspensionTransition{}, false, err
	}
	if !suspension.canTransition(lockedTask, now) {
		return execution.SuspensionTransition{}, false, execution.ErrInteractionConflict
	}
	if !resolution.validPayload {
		return execution.SuspensionTransition{}, false, execution.ErrInvalidResumeInput
	}

	result := execution.SuspensionTransition{SuspensionID: suspension.ID, Status: resolution.status, DispatchID: resolution.dispatchID}
	if resolution.status == "resumed" {
		return result, true, commitResume(tx, lockedTask, suspension, resolution, now)
	}
	err = endSuspension(tx, lockedTask, suspension, resolution.status, execution.SuspensionTerminated, now, map[string]any{
		"terminated_at":                     now,
		"termination_reason":                resolution.reason,
		"termination_operation_key":         resolution.key,
		"termination_operation_fingerprint": resolution.fingerprint,
	})
	return result, true, err
}

func commitResume(tx *gorm.DB, task taskSnapshot, suspension suspensionRecord, resolution suspensionResolution, now time.Time) error {
	changes := map[string]any{
		"current_dispatch_id":          resolution.dispatchID,
		"active_suspension_id":         nil,
		"pending_resume_suspension_id": suspension.ID,
	}
	if task.TaskDeadlineAt != nil {
		// Carry the budget left at suspension forward to the locked resume time.
		// This also avoids representing an unbounded wait as a time.Duration.
		remaining := task.TaskDeadlineAt.Sub(suspension.SuspendedAt)
		if remaining <= 0 {
			return execution.ErrInteractionConflict
		}
		changes["task_deadline_at"] = now.Add(remaining)
	}
	if err := insertDispatch(tx, task, resolution.dispatchID, now); err != nil {
		return err
	}
	if err := updateSuspension(tx, suspension, "resumed", map[string]any{
		"resume_input":                 jsonValue(resolution.input),
		"resumed_at":                   now,
		"resume_dispatch_id":           resolution.dispatchID,
		"resume_operation_key":         resolution.key,
		"resume_operation_fingerprint": resolution.fingerprint,
	}); err != nil {
		return err
	}
	return updateTaskStatus(tx, task, "queued", now, changes)
}

func endSuspension(tx *gorm.DB, task taskSnapshot, suspension suspensionRecord, status, code string, now time.Time, changes map[string]any) error {
	if err := updateSuspension(tx, suspension, status, changes); err != nil {
		return err
	}
	return updateTaskStatus(tx, task, "failed", now, map[string]any{"active_suspension_id": nil, "error_code": code})
}

func updateSuspension(tx *gorm.DB, suspension suspensionRecord, status string, changes map[string]any) error {
	changes["status"] = status
	return tx.Model(&suspensionRecord{}).Where("tenant_id = ? AND task_id = ? AND id = ?", suspension.TenantID, suspension.TaskID, suspension.ID).
		Updates(changes).Error
}

func insertDispatch(tx *gorm.DB, task taskSnapshot, dispatchID string, now time.Time) error {
	return tx.Exec(`
		INSERT INTO outbox (id, tenant_id, task_id, definition_version_id, created_at) VALUES (?, ?, ?, ?, ?)
	`, dispatchID, task.TenantID, task.ID, task.DefinitionVersionID, now).Error
}

func assignmentWithResume(tx *gorm.DB, task taskSnapshot, attempt attemptRecord, now time.Time, heartbeat time.Duration) (*execution.Assignment, error) {
	assignment := task.toAssignment(attempt, now, heartbeat)
	if task.CheckpointRevision == 0 {
		return assignment, nil
	}
	// This read runs only on claims. Heartbeats and sweeps lock metadata
	// without transferring checkpoint blobs.
	var stored struct {
		CheckpointState []byte
		ResumeInput     []byte
	}
	err := tx.Raw(`
		SELECT t.checkpoint_state, s.resume_input
		FROM tasks t
		LEFT JOIN task_suspensions s ON (s.tenant_id, s.task_id, s.id) = (t.tenant_id, t.id, t.pending_resume_suspension_id)
			AND s.status = 'resumed' AND s.resume_input_acknowledged_at IS NULL
		WHERE t.tenant_id = ? AND t.id = ?
	`, task.TenantID, task.ID).Scan(&stored).Error
	if err != nil {
		return nil, err
	}
	assignment.Checkpoint = stored.CheckpointState
	if task.PendingResumeSuspensionID != "" {
		if len(stored.ResumeInput) == 0 {
			return nil, errors.New("pending resume input is missing from suspension history")
		}
		assignment.PendingResume = &execution.PendingResume{SuspensionID: task.PendingResumeSuspensionID, Input: stored.ResumeInput}
	}
	return assignment, nil
}

func interactionStoreError(err error) error {
	if platformpostgres.IsUnavailable(err) {
		return fmt.Errorf("%w: %w", execution.ErrInteractionUnavailable, err)
	}
	return err
}
