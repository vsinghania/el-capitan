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
	ID            string          `json:"id"`
	TaskID        string          `json:"task_id"`
	Type          string          `json:"type"`
	Status        job.Status      `json:"status"`
	AttemptCount  int             `json:"attempt_count"`
	Result        json.RawMessage `json:"result,omitempty"`
	ErrorCode     string          `json:"error_code,omitempty"`
	Policy        policyResponse  `json:"policy"`
	CorrelationID string          `json:"correlation_id"`
	CreatedAt     time.Time       `json:"created_at"`
	UpdatedAt     time.Time       `json:"updated_at"`
}

func toJobResponse(accepted job.Job) jobResponse {
	return jobResponse{
		ID:           accepted.ID,
		TaskID:       accepted.TaskID,
		Type:         accepted.Type,
		Status:       accepted.Status,
		AttemptCount: accepted.AttemptCount,
		Result:       json.RawMessage(accepted.Result),
		ErrorCode:    accepted.ErrorCode,
		Policy: policyResponse{
			MaxAttempts:      accepted.Policy.MaxAttempts,
			AttemptTimeoutMS: accepted.Policy.AttemptTimeout.Milliseconds(),
			RetryBaseMS:      accepted.Policy.RetryBase.Milliseconds(),
			RetryCapMS:       accepted.Policy.RetryCap.Milliseconds(),
		},
		CorrelationID: accepted.CorrelationID,
		CreatedAt:     accepted.CreatedAt,
		UpdatedAt:     accepted.UpdatedAt,
	}
}

type errorBody struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}
