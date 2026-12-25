package postgres

import (
	"encoding/json"
	"time"

	"github.com/vsinghania/el-capitan/internal/task"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

type runRecord struct {
	ID                    string
	DefinitionName        string
	DefinitionVersion     int64
	DefinitionVersionID   string
	DefinitionContentHash string
	SubmissionFingerprint string
	Status                workflowrun.Status
	CorrelationID         string
	ErrorCode             string
	CreatedAt             time.Time
	UpdatedAt             time.Time
	FinishedAt            *time.Time
	Input                 []byte
	InputSchema           []byte
	OutputSchema          []byte
	OutputMapping         []byte
	Result                []byte
	ScheduleID            string
	ScheduledAt           time.Time
}

func (row runRecord) summary() workflowrun.Summary {
	var definition *workflowrun.DefinitionReference
	if row.DefinitionVersionID != "" {
		definition = &workflowrun.DefinitionReference{Name: row.DefinitionName, Version: row.DefinitionVersion}
	}
	var schedule *workflowrun.ScheduleOrigin
	if row.ScheduleID != "" {
		schedule = &workflowrun.ScheduleOrigin{ScheduleID: row.ScheduleID, ScheduledAt: row.ScheduledAt}
	}
	return workflowrun.Summary{
		ID: row.ID, Schedule: schedule, Definition: definition, DefinitionVersionID: row.DefinitionVersionID,
		DefinitionContentHash: row.DefinitionContentHash, Status: row.Status, CorrelationID: row.CorrelationID,
		ErrorCode: row.ErrorCode, CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt, FinishedAt: row.FinishedAt,
	}
}

func (row runRecord) run() workflowrun.Run {
	return workflowrun.Run{
		Summary: row.summary(), Input: row.Input, InputSchema: row.InputSchema, OutputSchema: row.OutputSchema,
		Output: workflowdefinition.Mapping(row.OutputMapping), Result: row.Result,
	}
}

type nodeRecord struct {
	ID            string
	TenantID      tenant.TenantID
	WorkflowRunID string
	NodeKey       string
	Kind          string
	TaskID        string
	InputMapping  string
}

func (nodeRecord) TableName() string { return "workflow_run_nodes" }

type edgeRecord struct {
	TenantID          tenant.TenantID
	WorkflowRunID     string
	PredecessorNodeID string
	SuccessorNodeID   string
}

func (edgeRecord) TableName() string { return "workflow_run_edges" }

type nodeView struct {
	ID           string
	NodeKey      string
	Kind         string
	TaskID       string
	Status       task.Status
	InputMapping []byte
	Dependencies []byte
}

func (row nodeView) node() (workflowrun.Node, error) {
	var dependencies []string
	if err := json.Unmarshal(row.Dependencies, &dependencies); err != nil {
		return workflowrun.Node{}, err
	}
	return workflowrun.Node{
		ID: row.ID, Key: row.NodeKey, Kind: row.Kind, TaskID: row.TaskID, Status: row.Status,
		DependsOn: dependencies, Input: workflowdefinition.Mapping(row.InputMapping),
	}, nil
}
