package tasks

import (
	"encoding/json"
	"time"

	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/task"
)

type taskResponse struct {
	ID                  string              `json:"id"`
	Definition          definitionReference `json:"definition"`
	DefinitionVersionID string              `json:"definition_version_id"`
	CorrelationID       string              `json:"correlation_id"`
	Input               json.RawMessage     `json:"input,omitempty"`
	Status              task.Status         `json:"status"`
	AttemptCount        int                 `json:"attempt_count"`
	Policy              policyResponse      `json:"execution_policy"`
	NextEligibleAt      *time.Time          `json:"next_eligible_at,omitempty"`
	Result              json.RawMessage     `json:"result,omitempty"`
	ErrorCode           string              `json:"error_code,omitempty"`
	CreatedAt           time.Time           `json:"created_at"`
	UpdatedAt           time.Time           `json:"updated_at"`
}

type policyResponse struct {
	MaxAttempts      int   `json:"max_attempts"`
	AttemptTimeoutMS int64 `json:"attempt_timeout_ms"`
	RetryBaseMS      int64 `json:"retry_base_ms"`
	RetryCapMS       int64 `json:"retry_cap_ms"`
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
	return taskResponse{
		ID: item.ID, DefinitionVersionID: item.DefinitionVersionID,
		Definition:    definitionReference{Scope: item.Definition.Scope, Name: item.Definition.Name, Version: item.Definition.Version},
		CorrelationID: item.CorrelationID, Input: item.Input, Status: item.Status, AttemptCount: item.AttemptCount,
		Policy: policyResponse{
			MaxAttempts: item.Policy.MaxAttempts, AttemptTimeoutMS: item.Policy.AttemptTimeout.Milliseconds(),
			RetryBaseMS: item.Policy.RetryBase.Milliseconds(), RetryCapMS: item.Policy.RetryCap.Milliseconds(),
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
