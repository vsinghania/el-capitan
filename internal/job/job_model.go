package job

import (
	"time"

	"github.com/vsinghania/workflow-engine/internal/task"
)

type Status string

const (
	Queued    Status = "queued"
	Running   Status = "running"
	RetryWait Status = "retry_wait"
	Succeeded Status = "succeeded"
	Failed    Status = "failed"
)

// Job excludes input payloads. Policy is the durable acceptance-time snapshot.
type Job struct {
	ID             string
	TaskID         string
	Type           string
	Status         Status
	AttemptCount   int
	NextEligibleAt *time.Time
	Result         string
	ErrorCode      string
	Policy         task.Policy
	CorrelationID  string
	CreatedAt      time.Time
	UpdatedAt      time.Time
}
