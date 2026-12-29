package postgres

import (
	"context"
	"errors"
	"fmt"

	platformpostgres "github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/task"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/tenant/admission"
	"gorm.io/gorm"
)

type repository struct {
	database *gorm.DB
}

func NewRepository(database *gorm.DB) task.ITaskRepository {
	return &repository{database: database}
}

func (repository *repository) Create(ctx context.Context, scope tenant.TenantContext, submission task.Submission) (bool, error) {
	accepted := submission.Task
	var created bool
	err := repository.database.WithContext(ctx).Transaction(func(transaction *gorm.DB) error {
		if err := admission.RequireActive(transaction, scope.TenantID); err != nil {
			return err
		}
		result := transaction.Exec(`
			INSERT INTO tasks (id, tenant_id, definition_owner_id, definition_version_id, submission_key,
				submission_fingerprint, correlation_id, input, status, max_attempts, max_suspensions, attempt_timeout_ms, task_timeout_ms,
				retry_base_ms, retry_cap_ms, current_dispatch_id, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, CAST(? AS json), 'queued', ?, ?, ?, ?, ?, ?, ?, statement_timestamp(), statement_timestamp())
			ON CONFLICT (tenant_id, submission_key) DO NOTHING
		`, accepted.ID, scope.TenantID, submission.DefinitionOwnerID, accepted.DefinitionVersionID, submission.Key,
			submission.Fingerprint, accepted.CorrelationID, string(accepted.Input), accepted.Policy.MaxAttempts, accepted.Policy.MaxSuspensions,
			accepted.Policy.AttemptTimeout.Milliseconds(), accepted.Policy.TaskTimeoutMilliseconds(), accepted.Policy.RetryBase.Milliseconds(),
			accepted.Policy.RetryCap.Milliseconds(), submission.DispatchID)
		if result.Error != nil || result.RowsAffected == 0 {
			return result.Error
		}
		created = true
		return transaction.Exec(`
			INSERT INTO outbox (id, tenant_id, task_id, definition_version_id, created_at)
			VALUES (?, ?, ?, ?, statement_timestamp())
		`, submission.DispatchID, scope.TenantID, accepted.ID, accepted.DefinitionVersionID).Error
	})
	if err != nil {
		return false, persistenceError("persist task and dispatch", err)
	}
	return created, nil
}

func (repository *repository) FindSubmission(ctx context.Context, scope tenant.TenantContext, key string) (task.Task, string, bool, error) {
	var record taskRecord
	err := repository.query(ctx, scope).Select(exactTaskColumns).
		Where("tasks.submission_key = ?", key).Take(&record).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return task.Task{}, "", false, nil
	}
	if err != nil {
		return task.Task{}, "", false, persistenceError("find submission", err)
	}
	return record.toDomain(), record.SubmissionFingerprint, true, nil
}

func (repository *repository) GetTask(ctx context.Context, scope tenant.TenantContext, id string) (task.Task, error) {
	var record taskRecord
	err := repository.query(ctx, scope).Select(exactTaskColumns).
		Where("tasks.id = ?", id).Take(&record).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return task.Task{}, task.ErrNotFound
	}
	if err != nil {
		return task.Task{}, persistenceError("get task", err)
	}
	return record.toDomain(), nil
}

func (repository *repository) ListTasks(ctx context.Context, scope tenant.TenantContext, query task.Query) ([]task.Task, error) {
	var records []taskRecord
	selection := repository.query(ctx, scope).Select(`
		tasks.id, tasks.tenant_id, tasks.workflow_run_id, tasks.definition_owner_id, tasks.definition_version_id,
		tasks.correlation_id, tasks.status, tasks.attempt_count, tasks.max_attempts, tasks.max_suspensions, tasks.attempt_timeout_ms, tasks.task_timeout_ms,
		tasks.retry_base_ms, tasks.retry_cap_ms, tasks.next_eligible_at, tasks.error_code, tasks.created_at, tasks.updated_at,
		tasks.failure_count, tasks.suspension_count, tasks.checkpoint_revision, tasks.checkpoint_updated_at,
		tasks.pending_resume_suspension_id, tasks.active_suspension_id, s.suspended_at, s.expires_at AS suspension_expires_at,
		d.name AS definition_name, v.version AS definition_version
	`).Where("tasks.id > ?", query.AfterID)
	if query.Status != "" {
		selection = selection.Where("tasks.status = ?", query.Status)
	}
	err := selection.Order("tasks.id").Limit(query.Limit).Find(&records).Error
	if err != nil {
		return nil, persistenceError("list tasks", err)
	}
	items := make([]task.Task, 0, len(records))
	for _, record := range records {
		items = append(items, record.toDomain())
	}
	return items, nil
}

const exactTaskColumns = `
	tasks.id, tasks.tenant_id, tasks.workflow_run_id, tasks.definition_owner_id, tasks.definition_version_id, tasks.submission_fingerprint,
	tasks.correlation_id, tasks.input, tasks.status, tasks.attempt_count, tasks.max_attempts, tasks.max_suspensions,
	tasks.attempt_timeout_ms, tasks.task_timeout_ms, tasks.retry_base_ms, tasks.retry_cap_ms, tasks.next_eligible_at, tasks.result, tasks.error_code,
	tasks.created_at, tasks.updated_at, tasks.failure_count, tasks.suspension_count, tasks.checkpoint_revision, tasks.checkpoint_updated_at,
	tasks.pending_resume_suspension_id, tasks.active_suspension_id, d.name AS definition_name, v.version AS definition_version,
	s.request AS suspension_request, s.suspended_at, s.expires_at AS suspension_expires_at
`

func (repository *repository) query(ctx context.Context, scope tenant.TenantContext) *gorm.DB {
	return repository.database.WithContext(ctx).Table("tasks").
		Joins("JOIN task_definition_versions v ON (v.tenant_id, v.id) = (tasks.definition_owner_id, tasks.definition_version_id)").
		Joins("JOIN task_definitions d ON (d.tenant_id, d.id) = (v.tenant_id, v.task_definition_id)").
		Joins("LEFT JOIN task_suspensions s ON (s.tenant_id, s.task_id, s.id) = (tasks.tenant_id, tasks.id, tasks.active_suspension_id)").
		Where("tasks.tenant_id = ?", scope.TenantID)
}

func persistenceError(operation string, err error) error {
	if platformpostgres.IsUnavailable(err) {
		return fmt.Errorf("%s: %w: %w", operation, task.ErrUnavailable, err)
	}
	return fmt.Errorf("%s: %w", operation, err)
}
