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
	inputs job.ITaskInputValidator,
	broker job.IBrokerAvailability,
	observer job.IJobAcceptanceObserver,
	options job.Options,
) (job.IService, error) {
	repository := postgres.NewRepository(database.ORM())
	return job.NewService(job.Dependencies{
		Submissions:        repository,
		Jobs:               repository,
		InputValidator:     inputs,
		Broker:             broker,
		AcceptanceObserver: observer,
		Canonicalize:       jsondocument.Canonicalize,
		NewID:              identity.NewID,
	}, options)
}
