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
	CompletePath          = "/v1/workers/complete"
	MaxWorkerTaskTypes    = 32
	MaxResultBytes        = 64 * 1024
	MaxWorkerRequestBytes = 96 * 1024
	HandlerFailed         = "handler_failed"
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
	DeadlineAt    time.Time       `json:"deadline_at"`
}

type Completion struct {
	WorkerID     string          `json:"worker_id"`
	TaskID       string          `json:"task_id"`
	AttemptID    string          `json:"attempt_id"`
	FencingToken int64           `json:"fencing_token"`
	Result       json.RawMessage `json:"result,omitempty"`
	ErrorCode    string          `json:"error_code,omitempty"`
}
