package workflow

import (
	"encoding/json"
	"time"
)

const tasksPath = "/v1/tasks"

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
	ID                  string               `json:"id"`
	Definition          DefinitionReference  `json:"definition"`
	DefinitionVersionID string               `json:"definition_version_id"`
	CorrelationID       string               `json:"correlation_id"`
	Input               json.RawMessage      `json:"input"`
	Status              string               `json:"status"`
	AttemptCount        int                  `json:"attempt_count"`
	ExecutionPolicy     TaskDefinitionPolicy `json:"execution_policy"`
	NextEligibleAt      *time.Time           `json:"next_eligible_at"`
	Result              json.RawMessage      `json:"result"`
	ErrorCode           string               `json:"error_code"`
	CreatedAt           time.Time            `json:"created_at"`
	UpdatedAt           time.Time            `json:"updated_at"`
}

type ListTasksOptions struct {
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
