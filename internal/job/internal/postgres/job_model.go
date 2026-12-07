package postgres

import (
	"time"

	"github.com/vsinghania/workflow-engine/internal/job"
	"github.com/vsinghania/workflow-engine/internal/task"
)

type jobRecord struct {
	ID            string    `gorm:"column:id;primaryKey"`
	SubmissionKey string    `gorm:"column:submission_key"`
	Fingerprint   string    `gorm:"column:fingerprint"`
	CorrelationID string    `gorm:"column:correlation_id"`
	Status        string    `gorm:"column:status"`
	CreatedAt     time.Time `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt     time.Time `gorm:"column:updated_at;autoUpdateTime:false"`
}

func (jobRecord) TableName() string {
	return "jobs"
}

type taskRecord struct {
	ID                string `gorm:"column:id;primaryKey"`
	JobID             string `gorm:"column:job_id"`
	Type              string `gorm:"column:type"`
	Input             []byte `gorm:"column:input;type:jsonb"`
	Result            []byte `gorm:"column:result;type:json;->"`
	ErrorCode         string `gorm:"column:error_code;->"`
	Status            string `gorm:"column:status"`
	CurrentDispatchID string
	NextEligibleAt    *time.Time `gorm:"->"`
	AttemptCount      int        `gorm:"column:attempt_count"`
	MaxAttempts       int        `gorm:"column:max_attempts"`
	AttemptTimeoutMS  int64      `gorm:"column:attempt_timeout_ms"`
	RetryBaseMS       int64      `gorm:"column:retry_base_ms"`
	RetryCapMS        int64      `gorm:"column:retry_cap_ms"`
}

func (taskRecord) TableName() string {
	return "tasks"
}

type outboxRecord struct {
	ID        string    `gorm:"column:id;primaryKey"`
	TaskID    string    `gorm:"column:task_id"`
	TaskType  string    `gorm:"column:task_type"`
	CreatedAt time.Time `gorm:"column:created_at;autoCreateTime:false"`
}

func (outboxRecord) TableName() string {
	return "outbox"
}

func taskToRecord(submission job.Submission) taskRecord {
	return taskRecord{
		ID:                submission.TaskID,
		JobID:             submission.JobID,
		Type:              submission.Type,
		Input:             submission.Input,
		Status:            string(job.Queued),
		CurrentDispatchID: submission.DispatchID,
		MaxAttempts:       submission.Policy.MaxAttempts,
		AttemptTimeoutMS:  submission.Policy.AttemptTimeout.Milliseconds(),
		RetryBaseMS:       submission.Policy.RetryBase.Milliseconds(),
		RetryCapMS:        submission.Policy.RetryCap.Milliseconds(),
	}
}

func recordsToJob(record jobRecord, taskRow taskRecord) job.Job {
	return job.Job{
		ID:             record.ID,
		TaskID:         taskRow.ID,
		Type:           taskRow.Type,
		Status:         job.Status(record.Status),
		AttemptCount:   taskRow.AttemptCount,
		NextEligibleAt: taskRow.NextEligibleAt,
		Result:         string(taskRow.Result),
		ErrorCode:      taskRow.ErrorCode,
		Policy: task.Policy{
			MaxAttempts:    taskRow.MaxAttempts,
			AttemptTimeout: time.Duration(taskRow.AttemptTimeoutMS) * time.Millisecond,
			RetryBase:      time.Duration(taskRow.RetryBaseMS) * time.Millisecond,
			RetryCap:       time.Duration(taskRow.RetryCapMS) * time.Millisecond,
		},
		CorrelationID: record.CorrelationID,
		CreatedAt:     record.CreatedAt,
		UpdatedAt:     record.UpdatedAt,
	}
}

func submissionToJobRecord(submission job.Submission, now time.Time) jobRecord {
	return jobRecord{
		ID:            submission.JobID,
		SubmissionKey: submission.Key,
		Fingerprint:   submission.Fingerprint,
		CorrelationID: submission.CorrelationID,
		Status:        string(job.Queued),
		CreatedAt:     now,
		UpdatedAt:     now,
	}
}
