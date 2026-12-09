package postgres

import (
	"encoding/json"
	"time"

	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	"github.com/vsinghania/workflow-engine/internal/tenant"
	"github.com/vsinghania/workflow-engine/internal/workflowdefinition"
)

type versionRecord struct {
	ID                      string
	TenantID                tenant.TenantID
	WorkflowDefinitionID    string
	Version                 int64
	InputSchema             string
	OutputSchema            string
	OutputMapping           string
	ContentHash             string
	RegistrationKey         string
	RegistrationFingerprint string
	CreatedAt               time.Time `gorm:"default:clock_timestamp();autoCreateTime:false"`
}

func (versionRecord) TableName() string { return "workflow_definition_versions" }

func (record versionRecord) summary(name string) workflowdefinition.VersionSummary {
	return workflowdefinition.VersionSummary{
		ID: record.ID, WorkflowDefinitionID: record.WorkflowDefinitionID, Name: name,
		Version: record.Version, ContentHash: record.ContentHash, CreatedAt: record.CreatedAt,
	}
}

type versionView struct {
	Record versionRecord `gorm:"embedded"`
	Name   string
}

type nodeRecord struct {
	ID                          string
	TenantID                    tenant.TenantID
	WorkflowDefinitionVersionID string
	NodeKey                     string
	Kind                        string
	DefinitionOwnerID           tenant.TenantID
	TaskDefinitionVersionID     string
	InputMapping                string
	ExecutionPolicyOverrides    string
}

func (nodeRecord) TableName() string { return "workflow_definition_nodes" }

type nodeView struct {
	Record          nodeRecord `gorm:"embedded"`
	TaskName        string
	TaskVersion     int64
	TaskContentHash string
}

func (view nodeView) node() (workflowdefinition.Node, error) {
	node := workflowdefinition.Node{
		ID: view.Record.ID,
		NodeSpec: workflowdefinition.NodeSpec{
			Key: view.Record.NodeKey, Kind: view.Record.Kind, Input: workflowdefinition.Mapping(view.Record.InputMapping),
			Definition: taskdefinition.VersionReference{
				Scope: taskdefinition.ScopeOf(view.Record.DefinitionOwnerID), Name: view.TaskName, Version: view.TaskVersion,
			},
			DependsOn: []string{},
		},
		DefinitionOwner:       view.Record.DefinitionOwnerID,
		DefinitionVersionID:   view.Record.TaskDefinitionVersionID,
		DefinitionContentHash: view.TaskContentHash,
	}
	err := json.Unmarshal([]byte(view.Record.ExecutionPolicyOverrides), &node.Policy)
	return node, err
}

type edgeRecord struct {
	TenantID                    tenant.TenantID
	WorkflowDefinitionVersionID string
	PredecessorNodeID           string
	SuccessorNodeID             string
}

func (edgeRecord) TableName() string { return "workflow_definition_edges" }
