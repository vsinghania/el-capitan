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
	IdempotencyKey string          `json:"-"`
	Name           string          `json:"name"`
	InputSchema    json.RawMessage `json:"input_schema,omitempty"`
	OutputSchema   json.RawMessage `json:"output_schema,omitempty"`
	Nodes          []WorkflowNode  `json:"nodes"`
	Output         json.RawMessage `json:"output"`
}

type WorkflowDefinition struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	LatestVersion int64  `json:"latest_version"`
}

type WorkflowDefinitionVersionSummary struct {
	ID                   string    `json:"id"`
	WorkflowDefinitionID string    `json:"workflow_definition_id"`
	Name                 string    `json:"name"`
	Version              int64     `json:"version"`
	ContentHash          string    `json:"content_hash"`
	CreatedAt            time.Time `json:"created_at"`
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
