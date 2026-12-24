package tasks

import (
	"encoding/json"
	"time"

	"github.com/vsinghania/el-capitan/internal/execution"
	"github.com/vsinghania/el-capitan/internal/task"
)

type taskResponse struct {
	ID                  string                    `json:"id"`
	WorkflowRunID       string                    `json:"workflow_run_id,omitempty"`
	Definition          definitionReference       `json:"definition"`
	DefinitionVersionID string                    `json:"definition_version_id"`
	CorrelationID       string                    `json:"correlation_id"`
	Input               json.RawMessage           `json:"input,omitempty"`
	Status              task.Status               `json:"status"`
	AttemptCount        int                       `json:"attempt_count"`
	FailureCount        int                       `json:"failure_count"`
	SuspensionCount     int                       `json:"suspension_count"`
	CheckpointRevision  int64                     `json:"checkpoint_revision"`
	CheckpointUpdatedAt *time.Time                `json:"checkpoint_updated_at,omitempty"`
	ActiveSuspension    *activeSuspensionResponse `json:"suspension,omitempty"`
	HasPendingResume    bool                      `json:"has_pending_resume"`
	Policy              policyResponse            `json:"execution_policy"`
	NextEligibleAt      *time.Time                `json:"next_eligible_at,omitempty"`
	Result              json.RawMessage           `json:"result,omitempty"`
	ErrorCode           string                    `json:"error_code,omitempty"`
	CreatedAt           time.Time                 `json:"created_at"`
	UpdatedAt           time.Time                 `json:"updated_at"`
}

type policyResponse struct {
	MaxSuspensions   int    `json:"max_suspensions"`
	MaxAttempts      int    `json:"max_attempts"`
	AttemptTimeoutMS int64  `json:"attempt_timeout_ms"`
	TaskTimeoutMS    *int64 `json:"task_timeout_ms,omitempty"`
	RetryBaseMS      int64  `json:"retry_base_ms"`
	RetryCapMS       int64  `json:"retry_cap_ms"`
}

type taskPageResponse struct {
	Items       []taskResponse `json:"items"`
	NextAfterID string         `json:"next_after_id,omitempty"`
}

type attemptResponse struct {
	ID              string     `json:"id"`
	Number          int        `json:"number"`
	WorkerID        string     `json:"worker_id"`
	FencingToken    int64      `json:"fencing_token"`
	Status          string     `json:"status"`
	StartedAt       time.Time  `json:"started_at"`
	DeadlineAt      time.Time  `json:"deadline_at"`
	LeaseExpiresAt  time.Time  `json:"lease_expires_at"`
	LastHeartbeatAt *time.Time `json:"last_heartbeat_at,omitempty"`
	FinishedAt      *time.Time `json:"finished_at,omitempty"`
	ErrorCode       string     `json:"error_code,omitempty"`
}

type attemptPageResponse struct {
	Items           []attemptResponse `json:"items"`
	NextAfterNumber int               `json:"next_after_number,omitempty"`
}

func toTaskResponse(item task.Task) taskResponse {
	var suspension *activeSuspensionResponse
	if item.ActiveSuspension != nil {
		active := item.ActiveSuspension
		suspension = &activeSuspensionResponse{ID: active.ID, Request: active.Request, SuspendedAt: active.SuspendedAt, ExpiresAt: active.ExpiresAt}
	}
	return taskResponse{
		ID: item.ID, WorkflowRunID: item.WorkflowRunID, DefinitionVersionID: item.DefinitionVersionID,
		Definition:    definitionReference{Scope: item.Definition.Scope, Name: item.Definition.Name, Version: item.Definition.Version},
		CorrelationID: item.CorrelationID, Input: item.Input, Status: item.Status, AttemptCount: item.AttemptCount,
		FailureCount: item.FailureCount, SuspensionCount: item.SuspensionCount, CheckpointRevision: item.CheckpointRevision,
		CheckpointUpdatedAt: item.CheckpointUpdatedAt, ActiveSuspension: suspension, HasPendingResume: item.HasPendingResume,
		Policy: policyResponse{
			MaxAttempts: item.Policy.MaxAttempts, MaxSuspensions: item.Policy.MaxSuspensions, AttemptTimeoutMS: item.Policy.AttemptTimeout.Milliseconds(),
			TaskTimeoutMS: item.Policy.TaskTimeoutMilliseconds(),
			RetryBaseMS:   item.Policy.RetryBase.Milliseconds(), RetryCapMS: item.Policy.RetryCap.Milliseconds(),
		},
		NextEligibleAt: item.NextEligibleAt, Result: item.Result, ErrorCode: item.ErrorCode,
		CreatedAt: item.CreatedAt, UpdatedAt: item.UpdatedAt,
	}
}

func toAttemptResponse(item execution.Attempt) attemptResponse {
	return attemptResponse{
		ID: item.ID, Number: item.Number, WorkerID: item.WorkerID, FencingToken: item.FencingToken, Status: item.Status,
		StartedAt: item.StartedAt, DeadlineAt: item.DeadlineAt, LeaseExpiresAt: item.LeaseExpiresAt,
		LastHeartbeatAt: item.LastHeartbeatAt, FinishedAt: item.FinishedAt, ErrorCode: item.ErrorCode,
	}
}

type activeSuspensionResponse struct {
	ID          string          `json:"id"`
	Request     json.RawMessage `json:"request,omitempty"`
	SuspendedAt time.Time       `json:"suspended_at"`
	ExpiresAt   *time.Time      `json:"expires_at"`
}

type suspensionSummaryResponse struct {
	ID                 string     `json:"id"`
	AttemptID          string     `json:"attempt_id"`
	Number             int        `json:"number"`
	Status             string     `json:"status"`
	CheckpointRevision int64      `json:"checkpoint_revision"`
	SuspendedAt        time.Time  `json:"suspended_at"`
	ExpiresAt          *time.Time `json:"expires_at"`
	ResumedAt          *time.Time `json:"resumed_at,omitempty"`
	AcknowledgedAt     *time.Time `json:"resume_input_acknowledged_at,omitempty"`
	ExpiredAt          *time.Time `json:"expired_at,omitempty"`
	TerminatedAt       *time.Time `json:"terminated_at,omitempty"`
}

func toSuspensionSummary(item execution.SuspensionSummary) suspensionSummaryResponse {
	return suspensionSummaryResponse(item)
}

type suspensionHistoryResponse struct {
	suspensionSummaryResponse
	Checkpoint        json.RawMessage `json:"checkpoint"`
	Request           json.RawMessage `json:"request"`
	ResumeInputSchema json.RawMessage `json:"resume_input_schema,omitempty"`
	ResumeInput       json.RawMessage `json:"resume_input,omitempty"`
	TerminationReason string          `json:"termination_reason,omitempty"`
}

type suspensionPageResponse struct {
	Items           []suspensionSummaryResponse `json:"items"`
	NextAfterNumber int                         `json:"next_after_number,omitempty"`
}

type suspensionTransitionResponse struct {
	SuspensionID string `json:"suspension_id"`
	Status       string `json:"status"`
	DispatchID   string `json:"dispatch_id,omitempty"`
}
