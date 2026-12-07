package jobs

import (
	"encoding/json"
	"time"

	"github.com/vsinghania/workflow-engine/internal/job"
)

type policyResponse struct {
	MaxAttempts      int   `json:"max_attempts"`
	AttemptTimeoutMS int64 `json:"attempt_timeout_ms"`
	RetryBaseMS      int64 `json:"retry_base_ms"`
	RetryCapMS       int64 `json:"retry_cap_ms"`
}

type jobResponse struct {
	ID             string          `json:"id"`
	TaskID         string          `json:"task_id"`
	Type           string          `json:"type"`
	Status         job.Status      `json:"status"`
	AttemptCount   int             `json:"attempt_count"`
	NextEligibleAt *time.Time      `json:"next_eligible_at,omitempty"`
	Result         json.RawMessage `json:"result,omitempty"`
	ErrorCode      string          `json:"error_code,omitempty"`
	Policy         policyResponse  `json:"policy"`
	CorrelationID  string          `json:"correlation_id"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
}

func toJobResponse(jobSnapshot job.Job) jobResponse {
	return jobResponse{
		ID:             jobSnapshot.ID,
		TaskID:         jobSnapshot.TaskID,
		Type:           jobSnapshot.Type,
		Status:         jobSnapshot.Status,
		AttemptCount:   jobSnapshot.AttemptCount,
		NextEligibleAt: jobSnapshot.NextEligibleAt,
		Result:         json.RawMessage(jobSnapshot.Result),
		ErrorCode:      jobSnapshot.ErrorCode,
		Policy: policyResponse{
			MaxAttempts:      jobSnapshot.Policy.MaxAttempts,
			AttemptTimeoutMS: jobSnapshot.Policy.AttemptTimeout.Milliseconds(),
			RetryBaseMS:      jobSnapshot.Policy.RetryBase.Milliseconds(),
			RetryCapMS:       jobSnapshot.Policy.RetryCap.Milliseconds(),
		},
		CorrelationID: jobSnapshot.CorrelationID,
		CreatedAt:     jobSnapshot.CreatedAt,
		UpdatedAt:     jobSnapshot.UpdatedAt,
	}
}

type errorBody struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}
