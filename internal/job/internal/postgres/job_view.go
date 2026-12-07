package postgres

import (
	"time"

	"github.com/vsinghania/workflow-engine/internal/job"
)

// jobView is a single-statement inspection projection. Job state and task policy
// must come from the same PostgreSQL snapshot when execution is introduced.
type jobView struct {
	ID               string
	TaskID           string
	Type             string
	Status           string
	AttemptCount     int
	NextEligibleAt   *time.Time
	Result           []byte
	ErrorCode        string
	MaxAttempts      int
	AttemptTimeoutMS int64
	RetryBaseMS      int64
	RetryCapMS       int64
	Fingerprint      string
	CorrelationID    string
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

func (view jobView) toDomain() job.Job {
	return recordsToJob(jobRecord{
		ID:            view.ID,
		Status:        view.Status,
		CorrelationID: view.CorrelationID,
		CreatedAt:     view.CreatedAt,
		UpdatedAt:     view.UpdatedAt,
	}, taskRecord{
		ID:               view.TaskID,
		Type:             view.Type,
		AttemptCount:     view.AttemptCount,
		NextEligibleAt:   view.NextEligibleAt,
		Result:           view.Result,
		ErrorCode:        view.ErrorCode,
		MaxAttempts:      view.MaxAttempts,
		AttemptTimeoutMS: view.AttemptTimeoutMS,
		RetryBaseMS:      view.RetryBaseMS,
		RetryCapMS:       view.RetryCapMS,
	})
}
