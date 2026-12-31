package elcapitan

import (
	"encoding/json"
	"time"
)

// TaskDefinitionPolicyOverrides represents explicitly supplied registration policy fields.
type TaskDefinitionPolicyOverrides struct {
	MaxSuspensions   *int   `json:"max_suspensions,omitempty"`
	MaxAttempts      *int   `json:"max_attempts,omitempty"`
	AttemptTimeoutMS *int64 `json:"attempt_timeout_ms,omitempty"`
	TaskTimeoutMS    *int64 `json:"task_timeout_ms,omitempty"`
	RetryBaseMS      *int64 `json:"retry_base_ms,omitempty"`
	RetryCapMS       *int64 `json:"retry_cap_ms,omitempty"`
}

type SuspensionSchemas struct {
	RequestSchema     json.RawMessage `json:"request_schema,omitempty"`
	ResumeInputSchema json.RawMessage `json:"resume_input_schema,omitempty"`
}

type RegisterTaskDefinitionRequest struct {
	CheckpointSchema json.RawMessage    `json:"checkpoint_schema,omitempty"`
	Suspension       *SuspensionSchemas `json:"suspension,omitempty"`
	IdempotencyKey   string             `json:"-"`
	Name             string             `json:"name"`
	// DisplayName is not part of the version. Omit it to keep the current name
	// when registering another version.
	DisplayName            DisplayNameChange              `json:"display_name,omitzero"`
	InputSchema            json.RawMessage                `json:"input_schema"`
	OutputSchema           json.RawMessage                `json:"output_schema"`
	DefaultExecutionPolicy *TaskDefinitionPolicyOverrides `json:"default_execution_policy,omitempty"`
}

// UpdateTaskDefinitionRequest changes metadata of a logical definition. At least
// one field must be set.
type UpdateTaskDefinitionRequest struct {
	DisplayName DisplayNameChange `json:"display_name,omitzero"`
}

type DefinitionScope string

const (
	TenantScope DefinitionScope = "tenant"
	GlobalScope DefinitionScope = "global"
)

type TaskDefinition struct {
	Scope         DefinitionScope `json:"scope"`
	ID            string          `json:"id"`
	Name          string          `json:"name"`
	DisplayName   string          `json:"display_name,omitempty"`
	LatestVersion int64           `json:"latest_version"`
}

type TaskDefinitionPolicy struct {
	MaxSuspensions   int    `json:"max_suspensions"`
	MaxAttempts      int    `json:"max_attempts"`
	AttemptTimeoutMS int64  `json:"attempt_timeout_ms"`
	TaskTimeoutMS    *int64 `json:"task_timeout_ms,omitempty"`
	RetryBaseMS      int64  `json:"retry_base_ms"`
	RetryCapMS       int64  `json:"retry_cap_ms"`
}

type TaskDefinitionVersionSummary struct {
	Scope            DefinitionScope `json:"scope"`
	ID               string          `json:"id"`
	TaskDefinitionID string          `json:"task_definition_id"`
	Name             string          `json:"name"`
	// DisplayName is the current name of the logical definition, not a snapshot
	// from registration. It is empty when none is set.
	DisplayName            string               `json:"display_name,omitempty"`
	Version                int64                `json:"version"`
	ContentHash            string               `json:"content_hash"`
	DefaultExecutionPolicy TaskDefinitionPolicy `json:"default_execution_policy"`
	CreatedAt              time.Time            `json:"created_at"`
}

type TaskDefinitionVersion struct {
	CheckpointSchema json.RawMessage    `json:"checkpoint_schema,omitempty"`
	Suspension       *SuspensionSchemas `json:"suspension,omitempty"`
	TaskDefinitionVersionSummary
	InputSchema  json.RawMessage `json:"input_schema"`
	OutputSchema json.RawMessage `json:"output_schema"`
}

type ListTaskDefinitionsOptions struct {
	Scope     DefinitionScope
	Limit     int
	AfterName string
}

type ListTaskDefinitionVersionsOptions struct {
	Scope        DefinitionScope
	Limit        int
	AfterVersion int64
}

type GetTaskDefinitionVersionOptions struct {
	Scope DefinitionScope
}

type TaskDefinitionPage struct {
	Items         []TaskDefinition `json:"items"`
	NextAfterName string           `json:"next_after_name"`
}

type TaskDefinitionVersionPage struct {
	Items            []TaskDefinitionVersionSummary `json:"items"`
	NextAfterVersion int64                          `json:"next_after_version"`
}
