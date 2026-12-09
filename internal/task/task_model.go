package task

import (
	"errors"
	"time"

	"github.com/vsinghania/workflow-engine/internal/task/taskpolicy"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	"github.com/vsinghania/workflow-engine/internal/tenant"
)

const MaxInputBytes = 64 * 1024

var (
	ErrInvalidRequest  = errors.New("invalid task request")
	ErrInvalidInput    = errors.New("task input does not match the definition")
	ErrPayloadTooLarge = errors.New("task input exceeds size limit")
	ErrConflict        = errors.New("submission key already has different content")
	ErrNotFound        = errors.New("task not found")
	ErrUnavailable     = errors.New("task storage is unavailable")
)

type Status string

const (
	Blocked   Status = "blocked"
	Queued    Status = "queued"
	Running   Status = "running"
	Suspended Status = "suspended"
	RetryWait Status = "retry_wait"
	Succeeded Status = "succeeded"
	Failed    Status = "failed"
	Skipped   Status = "skipped"
)

type Task struct {
	ID                  string
	TenantID            tenant.TenantID
	WorkflowRunID       string
	DefinitionVersionID string
	Definition          taskdefinition.VersionReference
	CorrelationID       string
	Input               []byte
	Status              Status
	AttemptCount        int
	FailureCount        int
	SuspensionCount     int
	CheckpointRevision  int64
	CheckpointUpdatedAt *time.Time
	ActiveSuspension    *ActiveSuspension
	HasPendingResume    bool
	Policy              taskpolicy.Policy
	NextEligibleAt      *time.Time
	Result              []byte
	ErrorCode           string
	CreatedAt           time.Time
	UpdatedAt           time.Time
}

type SubmitRequest struct {
	Key           string
	Definition    taskdefinition.VersionReference
	Input         []byte
	Policy        taskpolicy.Overrides
	CorrelationID string
}

type Submission struct {
	Task              Task
	DefinitionOwnerID tenant.TenantID
	DispatchID        string
	Key               string
	Fingerprint       string
}

type Query struct {
	AfterID string
	Status  Status
	Limit   int
}

type Page struct {
	Items       []Task
	NextAfterID string
}

type ActiveSuspension struct {
	ID          string
	Request     []byte
	SuspendedAt time.Time
	ExpiresAt   *time.Time
}
