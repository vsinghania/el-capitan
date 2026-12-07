// Package postgres implements the job service's persistence contracts using GORM.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/vsinghania/workflow-engine/internal/job"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type repository struct {
	database *gorm.DB
}

var (
	_ job.ISubmissionRepository = (*repository)(nil)
	_ job.IInspectionRepository = (*repository)(nil)
)

// NewRepository constructs the job persistence adapter for application wiring.
// The caller owns the shared connection. Business callers use job.IService.
func NewRepository(database *gorm.DB) *repository {
	return &repository{database: database}
}

func (repository *repository) FindSubmission(
	ctx context.Context,
	key string,
) (job.ExistingSubmission, bool, error) {
	return findSubmission(repository.database.WithContext(ctx), key)
}

func (repository *repository) GetJob(ctx context.Context, id string) (job.Job, error) {
	var view jobView
	database := repository.database.WithContext(ctx)
	if err := jobQuery(database).Where("jobs.id = ?", id).Take(&view).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return job.Job{}, job.ErrNotFound
		}
		return job.Job{}, persistenceError("read job", err)
	}

	return view.toDomain(), nil
}

func (repository *repository) Accept(ctx context.Context, submission job.Submission) (job.Job, bool, error) {
	var accepted job.Job
	var created bool
	err := repository.database.WithContext(ctx).Transaction(func(transaction *gorm.DB) error {
		var err error
		accepted, created, err = acceptSubmission(transaction, submission)
		return err
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return job.Job{}, false, persistenceError("accept job", err)
	}
	return accepted, created, nil
}

func findSubmission(database *gorm.DB, key string) (job.ExistingSubmission, bool, error) {
	var view jobView
	result := jobQuery(database).Where("jobs.submission_key = ?", key).Take(&view)
	if errors.Is(result.Error, gorm.ErrRecordNotFound) {
		return job.ExistingSubmission{}, false, nil
	}
	if result.Error != nil {
		return job.ExistingSubmission{}, false, persistenceError("find submission", result.Error)
	}

	return job.ExistingSubmission{
		Job:         view.toDomain(),
		Fingerprint: view.Fingerprint,
	}, true, nil
}

func jobQuery(database *gorm.DB) *gorm.DB {
	return database.Table("jobs").Select(`
        jobs.id,
        tasks.id AS task_id,
        tasks.type,
        jobs.status,
        tasks.attempt_count,
        tasks.next_eligible_at,
        tasks.result,
        tasks.error_code,
        tasks.max_attempts,
        tasks.attempt_timeout_ms,
        tasks.retry_base_ms,
        tasks.retry_cap_ms,
        jobs.fingerprint,
        jobs.correlation_id,
        jobs.created_at,
        jobs.updated_at
    `).Joins("JOIN tasks ON tasks.job_id = jobs.id")
}

func acceptSubmission(transaction *gorm.DB, submission job.Submission) (job.Job, bool, error) {
	// Acceptance timestamps come from the authoritative store, not process time.
	var now time.Time
	if err := transaction.Raw("SELECT clock_timestamp()").Scan(&now).Error; err != nil {
		return job.Job{}, false, err
	}
	record := submissionToJobRecord(submission, now)
	result := transaction.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "submission_key"}},
		DoNothing: true,
	}).Create(&record)
	if result.Error != nil {
		return job.Job{}, false, result.Error
	}
	if result.RowsAffected == 0 {
		return existingAcceptance(transaction, submission)
	}
	acceptedTask, err := createTaskAndDispatch(transaction, submission, now)
	if err != nil {
		return job.Job{}, false, err
	}
	return recordsToJob(record, acceptedTask), true, nil
}

func existingAcceptance(transaction *gorm.DB, submission job.Submission) (job.Job, bool, error) {
	existing, found, err := findSubmission(transaction, submission.Key)
	if err != nil {
		return job.Job{}, false, err
	}
	if !found || existing.Fingerprint != submission.Fingerprint {
		return job.Job{}, false, job.ErrSubmissionConflict
	}
	return existing.Job, false, nil
}

// Both writes use the acceptance transaction. Neither may commit independently
// of the job insert or a failed outbox write would leave undispatchable work.
func createTaskAndDispatch(transaction *gorm.DB, submission job.Submission, now time.Time) (taskRecord, error) {
	acceptedTask := taskToRecord(submission)
	if err := transaction.Create(&acceptedTask).Error; err != nil {
		return taskRecord{}, err
	}
	dispatch := outboxRecord{
		ID:        submission.DispatchID,
		TaskID:    submission.TaskID,
		TaskType:  submission.Type,
		CreatedAt: now,
	}
	if err := transaction.Create(&dispatch).Error; err != nil {
		return taskRecord{}, err
	}
	return acceptedTask, nil
}
