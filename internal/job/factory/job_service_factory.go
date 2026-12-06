// Package factory constructs job services with their private adapters.
package factory

import (
	"github.com/vsinghania/workflow-engine/internal/job"
	"github.com/vsinghania/workflow-engine/internal/job/internal/postgres"
	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
	platformpostgres "github.com/vsinghania/workflow-engine/internal/platform/postgres"
)

// NewPostgresService constructs a job service using the caller's database pool.
func NewPostgresService(
	database *platformpostgres.Database,
	inputValidator job.ITaskInputValidator,
	broker job.IBrokerAvailability,
	observer job.IJobAcceptanceObserver,
	options job.Options,
) (job.IService, error) {
	repository := postgres.NewRepository(database.ORM())
	return job.NewService(job.Dependencies{
		SubmissionRepository: repository,
		InspectionRepository: repository,
		InputValidator:       inputValidator,
		Broker:               broker,
		AcceptanceObserver:   observer,
		CanonicalizeInput:    jsondocument.Canonicalize,
		NewDurableID:         identity.NewID,
	}, options)
}
