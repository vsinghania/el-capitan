// Package workerwire defines the v1 transport representations shared by the
// HTTP worker adapter, AMQP publisher and Go SDK.
package workerwire

import (
	"encoding/json"
	"time"
)

const (
	RegisterPath            = "/v1/workers/register"
	ClaimPath               = "/v1/workers/claim"
	HeartbeatPath           = "/v1/workers/heartbeat"
	CheckpointPath          = "/v1/workers/checkpoint"
	SuspendPath             = "/v1/workers/suspend"
	CheckpointBodyLimit     = 256<<10 + 4<<10
	SuspensionBodyLimit     = 384<<10 + 4<<10
	AssignmentResponseLimit = 384<<10 + 8<<10
	CompletePath            = "/v1/workers/complete"
	MaxWorkerTaskTypes      = 32
	MaxResultBytes          = 64 * 1024
	MaxWorkerRequestBytes   = 96 * 1024
	RetryableFailure        = "retryable_failure"
	PermanentFailure        = "permanent_failure"
	InvalidResult           = "invalid_result"
	HandlerPanicked         = "handler_panicked"
)

type Notification struct {
	Version             int    `json:"version"`
	DispatchID          string `json:"dispatch_id"`
	TaskID              string `json:"task_id"`
	TenantID            string `json:"tenant_id"`
	DefinitionVersionID string `json:"definition_version_id"`
}

type Registration struct {
	WorkerID     string                `json:"worker_id"`
	Capabilities []DefinitionReference `json:"capabilities"`
}

type Claim struct {
	WorkerID            string `json:"worker_id"`
	RequestID           string `json:"request_id"`
	DispatchID          string `json:"dispatch_id"`
	TaskID              string `json:"task_id"`
	DefinitionVersionID string `json:"definition_version_id"`
}

type Assignment struct {
	TaskID              string          `json:"task_id"`
	AttemptID           string          `json:"attempt_id"`
	DefinitionVersionID string          `json:"definition_version_id"`
	Input               json.RawMessage `json:"input"`
	CorrelationID       string          `json:"correlation_id"`
	FencingToken        int64           `json:"fencing_token"`
	LeaseTiming
	HeartbeatIntervalMS int64           `json:"heartbeat_interval_ms"`
	CheckpointRevision  int64           `json:"checkpoint_revision"`
	Checkpoint          json.RawMessage `json:"checkpoint,omitempty"`
	PendingResume       *PendingResume  `json:"pending_resume,omitempty"`
	SuspensionCount     int             `json:"suspension_count"`
	MaxSuspensions      int             `json:"max_suspensions"`
	FailureCount        int             `json:"failure_count"`
	MaxAttempts         int             `json:"max_attempts"`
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

type DefinitionReference struct {
	Scope   string `json:"scope,omitempty"`
	Name    string `json:"name"`
	Version int64  `json:"version"`
}

type Subscription struct {
	Definition          DefinitionReference `json:"definition"`
	DefinitionVersionID string              `json:"definition_version_id"`
	ContentHash         string              `json:"content_hash"`
	Queue               string              `json:"queue"`
}

type RegistrationResult struct {
	TenantID      string         `json:"tenant_id"`
	Subscriptions []Subscription `json:"subscriptions"`
}

type PendingResume struct {
	SuspensionID string          `json:"suspension_id"`
	Input        json.RawMessage `json:"input"`
}

type Checkpoint struct {
	Heartbeat
	OperationID        string          `json:"operation_id"`
	ExpectedRevision   *int64          `json:"expected_checkpoint_revision"`
	State              json.RawMessage `json:"state"`
	ConsumeResumeInput bool            `json:"consume_resume_input"`
}

type CheckpointResult struct {
	Revision int64 `json:"checkpoint_revision"`
}

type Suspension struct {
	Heartbeat
	OperationID        string          `json:"operation_id"`
	ExpectedRevision   *int64          `json:"expected_checkpoint_revision"`
	Checkpoint         json.RawMessage `json:"checkpoint"`
	Request            json.RawMessage `json:"request"`
	ResumeInputSchema  json.RawMessage `json:"resume_input_schema,omitempty"`
	TimeoutMS          *int64          `json:"timeout_ms,omitempty"`
	ConsumeResumeInput bool            `json:"consume_resume_input"`
	InvalidPayload     bool            `json:"invalid_payload,omitempty"`
}

type SuspensionResult struct {
	SuspensionID string `json:"suspension_id,omitempty"`
	ErrorCode    string `json:"error_code,omitempty"`
}
