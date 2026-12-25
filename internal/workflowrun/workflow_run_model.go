// Package workflowrun owns durable admission and inspection of workflow instances.
package workflowrun

import (
	"errors"
	"time"

	"github.com/vsinghania/el-capitan/internal/task"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
)

const MaxInputBytes = 64 << 10

var (
	ErrInvalidRequest = errors.New("invalid workflow run request")
	ErrInvalidInput   = errors.New("workflow input does not match the definition")
	ErrTooLarge       = errors.New("workflow run request exceeded size limits")
	ErrNotFound       = errors.New("workflow run or node not found")
	ErrConflict       = errors.New("workflow submission key already has different content")
	ErrUnavailable    = errors.New("workflow run storage is unavailable")
	// ErrAdmissionLimited reports that admission control refused a valid run for
	// now. The engine has no run limits yet. Callers that admit runs on a
	// tenant's behalf treat it as a deferral and retry.
	ErrAdmissionLimited = errors.New("workflow run admission limit reached")
)

type Status string

const (
	Running   Status = "running"
	Succeeded Status = "succeeded"
	Failed    Status = "failed"
)

type DefinitionReference struct {
	Name    string
	Version int64
}

// LatestVersion selects the newest registered version when a run is prepared.
const LatestVersion int64 = 0

// PrepareRequest selects a registered workflow. Its version may be LatestVersion.
type PrepareRequest struct {
	Definition DefinitionReference
	Input      []byte
}

// ScheduleOrigin identifies the occurrence that created a run. Submission
// requests cannot supply it.
type ScheduleOrigin struct {
	ScheduleID  string
	ScheduledAt time.Time
}

type SubmitRequest struct {
	Key              string
	Definition       *DefinitionReference
	InlineDefinition *workflowdefinition.Spec
	Input            []byte
	CorrelationID    string
}

type Summary struct {
	ID                    string
	Definition            *DefinitionReference
	DefinitionVersionID   string
	DefinitionContentHash string
	Status                Status
	CorrelationID         string
	ErrorCode             string
	CreatedAt             time.Time
	UpdatedAt             time.Time
	FinishedAt            *time.Time
	Schedule              *ScheduleOrigin
}

type Run struct {
	Summary
	Input        []byte
	InputSchema  []byte
	OutputSchema []byte
	Output       workflowdefinition.Mapping
	Result       []byte
}

type Node struct {
	ID        string
	Key       string
	Kind      string
	TaskID    string
	Status    task.Status
	DependsOn []string
	Input     workflowdefinition.Mapping
}

type Admission struct {
	Run         Run
	Key         string
	Fingerprint string
	Nodes       []NodeAdmission
}

type NodeAdmission struct {
	Node            Node
	Task            task.Task
	DefinitionOwner tenant.TenantID
	DispatchID      string
}

type RunQuery struct {
	AfterID    string
	ScheduleID string
	Limit      int
}

type RunPage struct {
	Items       []Summary
	NextAfterID string
}

type NodeQuery struct {
	AfterKey string
	Limit    int
}

type NodePage struct {
	Items        []Node
	NextAfterKey string
}
