// Package workerwire defines the v1 transport representations shared by the
// HTTP worker adapter, AMQP publisher and Go SDK.
package workerwire

import (
	"encoding/json"
	"time"
)

const (
	RegisterPath          = "/v1/workers/register"
	ClaimPath             = "/v1/workers/claim"
	HeartbeatPath         = "/v1/workers/heartbeat"
	CompletePath          = "/v1/workers/complete"
	MaxWorkerTaskTypes    = 32
	MaxResultBytes        = 64 * 1024
	MaxWorkerRequestBytes = 96 * 1024
	RetryableFailure      = "retryable_failure"
	PermanentFailure      = "permanent_failure"
	InvalidResult         = "invalid_result"
	HandlerPanicked       = "handler_panicked"
)

type Notification struct {
	Version    int    `json:"version"`
	DispatchID string `json:"dispatch_id"`
	TaskID     string `json:"task_id"`
	Type       string `json:"type"`
}

type Registration struct {
	WorkerID string   `json:"worker_id"`
	Types    []string `json:"types"`
}

type Claim struct {
	WorkerID   string `json:"worker_id"`
	RequestID  string `json:"request_id"`
	DispatchID string `json:"dispatch_id"`
	TaskID     string `json:"task_id"`
	Type       string `json:"type"`
}

type Assignment struct {
	JobID         string          `json:"job_id"`
	TaskID        string          `json:"task_id"`
	AttemptID     string          `json:"attempt_id"`
	Type          string          `json:"type"`
	Input         json.RawMessage `json:"input"`
	CorrelationID string          `json:"correlation_id"`
	FencingToken  int64           `json:"fencing_token"`
	LeaseTiming
	HeartbeatIntervalMS int64 `json:"heartbeat_interval_ms"`
}

type Heartbeat struct {
	WorkerID     string `json:"worker_id"`
	TaskID       string `json:"task_id"`
	AttemptID    string `json:"attempt_id"`
	FencingToken int64  `json:"fencing_token"`
}

type LeaseTiming struct {
	LeaseExpiresAt      time.Time `json:"lease_expires_at"`
	DeadlineAt          time.Time `json:"deadline_at"`
	LeaseRemainingMS    int64     `json:"lease_remaining_ms"`
	DeadlineRemainingMS int64     `json:"deadline_remaining_ms"`
}

type Completion struct {
	WorkerID     string          `json:"worker_id"`
	TaskID       string          `json:"task_id"`
	AttemptID    string          `json:"attempt_id"`
	FencingToken int64           `json:"fencing_token"`
	Result       json.RawMessage `json:"result,omitempty"`
	ErrorCode    string          `json:"error_code,omitempty"`
}
