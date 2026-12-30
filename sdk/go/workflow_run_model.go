package elcapitan

import (
	"encoding/json"
	"time"
)

type WorkflowRunStatus string

const (
	WorkflowRunRunning   WorkflowRunStatus = "running"
	WorkflowRunSucceeded WorkflowRunStatus = "succeeded"
	WorkflowRunFailed    WorkflowRunStatus = "failed"
)

// WorkflowDefinitionReference pins a named workflow to an exact tenant version.
type WorkflowDefinitionReference struct {
	Name    string `json:"name"`
	Version int64  `json:"version"`
}

// InlineWorkflowDefinition declares a workflow scoped to a single run.
type InlineWorkflowDefinition struct {
	InputSchema  json.RawMessage `json:"input_schema,omitempty"`
	OutputSchema json.RawMessage `json:"output_schema,omitempty"`
	Nodes        []WorkflowNode  `json:"nodes"`
	Output       json.RawMessage `json:"output"`
}

// SubmitWorkflowRequest requires exactly one definition mode. Input may be
// any JSON value, including explicit null when allowed by the input schema.
type SubmitWorkflowRequest struct {
	IdempotencyKey   string                       `json:"-"`
	CorrelationID    string                       `json:"-"`
	Definition       *WorkflowDefinitionReference `json:"definition,omitempty"`
	InlineDefinition *InlineWorkflowDefinition    `json:"inline_definition,omitempty"`
	Input            json.RawMessage              `json:"input"`
}

// WorkflowRunSummary carries ScheduleID and ScheduledAt only for runs created
// by a schedule. ScheduledAt is the intended occurrence.
type WorkflowRunSummary struct {
	ID                    string                       `json:"id"`
	Definition            *WorkflowDefinitionReference `json:"definition,omitempty"`
	DefinitionVersionID   string                       `json:"definition_version_id,omitempty"`
	DefinitionContentHash string                       `json:"definition_content_hash"`
	Status                WorkflowRunStatus            `json:"status"`
	CorrelationID         string                       `json:"correlation_id"`
	ErrorCode             string                       `json:"error_code,omitempty"`
	CreatedAt             time.Time                    `json:"created_at"`
	UpdatedAt             time.Time                    `json:"updated_at"`
	FinishedAt            *time.Time                   `json:"finished_at,omitempty"`
	ScheduleID            string                       `json:"schedule_id,omitempty"`
	ScheduledAt           *time.Time                   `json:"scheduled_at,omitempty"`
}

// WorkflowRun includes the immutable workflow-level execution snapshot.
type WorkflowRun struct {
	WorkflowRunSummary
	Input        json.RawMessage `json:"input"`
	InputSchema  json.RawMessage `json:"input_schema"`
	OutputSchema json.RawMessage `json:"output_schema"`
	Output       json.RawMessage `json:"output"`
	Result       json.RawMessage `json:"result,omitempty"`
}

// WorkflowRunNode exposes the current task status and direct predecessor
// keys. The input mapping is returned by GetWorkflowNode.
type WorkflowRunNode struct {
	ID        string           `json:"id"`
	Key       string           `json:"key"`
	Kind      WorkflowNodeKind `json:"kind"`
	TaskID    string           `json:"task_id"`
	Status    string           `json:"status"`
	DependsOn []string         `json:"depends_on"`
	Input     json.RawMessage  `json:"input,omitempty"`
}

type ListWorkflowRunsOptions struct {
	Limit      int
	AfterID    string
	ScheduleID string
}

type WorkflowRunPage struct {
	Items       []WorkflowRunSummary `json:"items"`
	NextAfterID string               `json:"next_after_id,omitempty"`
}

type ListWorkflowNodesOptions struct {
	Limit    int
	AfterKey string
}

type WorkflowRunNodePage struct {
	Items        []WorkflowRunNode `json:"items"`
	NextAfterKey string            `json:"next_after_key,omitempty"`
}
