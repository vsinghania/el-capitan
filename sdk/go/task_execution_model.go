package elcapitan

import (
	"encoding/json"
	"time"
)

const tasksPath = "/v1/tasks"

const (
	TaskStatusBlocked   = "blocked"
	TaskStatusQueued    = "queued"
	TaskStatusRunning   = "running"
	TaskStatusRetryWait = "retry_wait"
	TaskStatusSuspended = "suspended"
	TaskStatusSucceeded = "succeeded"
	TaskStatusFailed    = "failed"
	TaskStatusSkipped   = "skipped"
)

type DefinitionReference struct {
	Scope   DefinitionScope `json:"scope,omitempty"`
	Name    string          `json:"name"`
	Version int64           `json:"version"`
}

type SubmitTaskRequest struct {
	IdempotencyKey  string                         `json:"-"`
	CorrelationID   string                         `json:"-"`
	Definition      DefinitionReference            `json:"definition"`
	Input           json.RawMessage                `json:"input"`
	ExecutionPolicy *TaskDefinitionPolicyOverrides `json:"execution_policy,omitempty"`
}

type TaskExecution struct {
	ID                  string                `json:"id"`
	WorkflowRunID       string                `json:"workflow_run_id,omitempty"`
	Definition          DefinitionReference   `json:"definition"`
	DefinitionVersionID string                `json:"definition_version_id"`
	CorrelationID       string                `json:"correlation_id"`
	Input               json.RawMessage       `json:"input"`
	Status              string                `json:"status"`
	AttemptCount        int                   `json:"attempt_count"`
	FailureCount        int                   `json:"failure_count"`
	SuspensionCount     int                   `json:"suspension_count"`
	CheckpointRevision  int64                 `json:"checkpoint_revision"`
	CheckpointUpdatedAt *time.Time            `json:"checkpoint_updated_at"`
	ActiveSuspension    *ActiveTaskSuspension `json:"suspension"`
	HasPendingResume    bool                  `json:"has_pending_resume"`
	ExecutionPolicy     TaskDefinitionPolicy  `json:"execution_policy"`
	NextEligibleAt      *time.Time            `json:"next_eligible_at"`
	Result              json.RawMessage       `json:"result"`
	ErrorCode           string                `json:"error_code"`
	CreatedAt           time.Time             `json:"created_at"`
	UpdatedAt           time.Time             `json:"updated_at"`
}

type ListTasksOptions struct {
	Status  string
	Limit   int
	AfterID string
}

type TaskPage struct {
	Items       []TaskExecution `json:"items"`
	NextAfterID string          `json:"next_after_id"`
}

type ListTaskAttemptsOptions struct {
	Limit       int
	AfterNumber int
}

type TaskAttempt struct {
	ID              string     `json:"id"`
	Number          int        `json:"number"`
	WorkerID        string     `json:"worker_id"`
	FencingToken    int64      `json:"fencing_token"`
	Status          string     `json:"status"`
	StartedAt       time.Time  `json:"started_at"`
	DeadlineAt      time.Time  `json:"deadline_at"`
	LeaseExpiresAt  time.Time  `json:"lease_expires_at"`
	LastHeartbeatAt *time.Time `json:"last_heartbeat_at"`
	FinishedAt      *time.Time `json:"finished_at"`
	ErrorCode       string     `json:"error_code"`
}

type TaskAttemptPage struct {
	Items           []TaskAttempt `json:"items"`
	NextAfterNumber int           `json:"next_after_number"`
}

type ActiveTaskSuspension struct {
	ID          string          `json:"id"`
	Request     json.RawMessage `json:"request,omitempty"`
	SuspendedAt time.Time       `json:"suspended_at"`
	ExpiresAt   *time.Time      `json:"expires_at"`
}

type TaskSuspensionSummary struct {
	ID                        string     `json:"id"`
	AttemptID                 string     `json:"attempt_id"`
	Number                    int        `json:"number"`
	Status                    string     `json:"status"`
	CheckpointRevision        int64      `json:"checkpoint_revision"`
	SuspendedAt               time.Time  `json:"suspended_at"`
	ExpiresAt                 *time.Time `json:"expires_at"`
	ResumedAt                 *time.Time `json:"resumed_at"`
	ResumeInputAcknowledgedAt *time.Time `json:"resume_input_acknowledged_at"`
	ExpiredAt                 *time.Time `json:"expired_at"`
	TerminatedAt              *time.Time `json:"terminated_at"`
}

type TaskSuspension struct {
	TaskSuspensionSummary
	Checkpoint        json.RawMessage `json:"checkpoint"`
	Request           json.RawMessage `json:"request"`
	ResumeInputSchema json.RawMessage `json:"resume_input_schema,omitempty"`
	ResumeInput       json.RawMessage `json:"resume_input,omitempty"`
	TerminationReason string          `json:"termination_reason,omitempty"`
}

type ListTaskSuspensionsOptions struct {
	Limit       int
	AfterNumber int
}

type TaskSuspensionPage struct {
	Items           []TaskSuspensionSummary `json:"items"`
	NextAfterNumber int                     `json:"next_after_number"`
}

type ResumeTaskRequest struct {
	IdempotencyKey string          `json:"-"`
	Input          json.RawMessage `json:"input"`
}

type TerminateTaskSuspensionRequest struct {
	IdempotencyKey string `json:"-"`
	Reason         string `json:"reason"`
}

type TaskSuspensionTransition struct {
	SuspensionID string `json:"suspension_id"`
	Status       string `json:"status"`
	DispatchID   string `json:"dispatch_id,omitempty"`
}
