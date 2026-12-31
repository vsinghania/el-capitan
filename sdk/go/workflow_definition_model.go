package elcapitan

import (
	"encoding/json"
	"time"
)

// WorkflowNodeKind describes a workflow definition's executable capability.
type WorkflowNodeKind string

const WorkflowTaskNode WorkflowNodeKind = "task"

type WorkflowNode struct {
	Key             string                         `json:"key"`
	Kind            WorkflowNodeKind               `json:"kind"`
	Definition      DefinitionReference            `json:"definition"`
	DependsOn       []string                       `json:"depends_on,omitempty"`
	Input           json.RawMessage                `json:"input"`
	ExecutionPolicy *TaskDefinitionPolicyOverrides `json:"execution_policy,omitempty"`
}

type RegisterWorkflowDefinitionRequest struct {
	IdempotencyKey string `json:"-"`
	Name           string `json:"name"`
	// DisplayName is not part of the version. Omit it to keep the current name
	// when registering another version.
	DisplayName  DisplayNameChange `json:"display_name,omitzero"`
	InputSchema  json.RawMessage   `json:"input_schema,omitempty"`
	OutputSchema json.RawMessage   `json:"output_schema,omitempty"`
	Nodes        []WorkflowNode    `json:"nodes"`
	Output       json.RawMessage   `json:"output"`
}

// UpdateWorkflowDefinitionRequest changes metadata of a logical definition. At
// least one field must be set.
type UpdateWorkflowDefinitionRequest struct {
	DisplayName DisplayNameChange `json:"display_name,omitzero"`
}

type WorkflowDefinition struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	DisplayName   string `json:"display_name,omitempty"`
	LatestVersion int64  `json:"latest_version"`
}

type WorkflowDefinitionVersionSummary struct {
	ID                   string `json:"id"`
	WorkflowDefinitionID string `json:"workflow_definition_id"`
	Name                 string `json:"name"`
	// DisplayName is the current name of the logical definition, not a snapshot
	// from registration. It is empty when none is set.
	DisplayName string    `json:"display_name,omitempty"`
	Version     int64     `json:"version"`
	ContentHash string    `json:"content_hash"`
	CreatedAt   time.Time `json:"created_at"`
}

type WorkflowDefinitionNode struct {
	WorkflowNode
	ID                    string `json:"id"`
	DefinitionVersionID   string `json:"definition_version_id"`
	DefinitionContentHash string `json:"definition_content_hash"`
}

type WorkflowDefinitionVersion struct {
	WorkflowDefinitionVersionSummary
	InputSchema  json.RawMessage          `json:"input_schema"`
	OutputSchema json.RawMessage          `json:"output_schema"`
	Nodes        []WorkflowDefinitionNode `json:"nodes"`
	Output       json.RawMessage          `json:"output"`
}

type ListWorkflowDefinitionsOptions struct {
	Limit     int
	AfterName string
}

type ListWorkflowDefinitionVersionsOptions struct {
	Limit        int
	AfterVersion int64
}

type WorkflowDefinitionPage struct {
	Items         []WorkflowDefinition `json:"items"`
	NextAfterName string               `json:"next_after_name"`
}

type WorkflowDefinitionVersionPage struct {
	Items            []WorkflowDefinitionVersionSummary `json:"items"`
	NextAfterVersion int64                              `json:"next_after_version"`
}
