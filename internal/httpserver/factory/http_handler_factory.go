// Package factory assembles the engine's HTTP handler with its capability routes.
package factory

import (
	"net/http"

	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/httpserver"
	"github.com/vsinghania/workflow-engine/internal/httpserver/internal/jobs"
	"github.com/vsinghania/workflow-engine/internal/httpserver/internal/workers"
	"github.com/vsinghania/workflow-engine/internal/job"
)

// JobHandlerDependencies supplies the dependencies used by the job controller.
type JobHandlerDependencies struct {
	Service  job.IService
	Attempts jobs.IAttemptHistory
}

type WorkerHandlerDependencies struct {
	Service execution.IService
}

// HandlerFactory assembles feature controllers and the shared HTTP router.
type HandlerFactory struct {
	Jobs      JobHandlerDependencies
	Workers   WorkerHandlerDependencies
	Readiness httpserver.IReadiness
	Options   httpserver.Options
}

// Build creates the root handler for the caller's HTTP server.
func (factory HandlerFactory) Build() (http.Handler, error) {
	jobRoutes, err := jobs.NewHandler(factory.Jobs.Service, factory.Jobs.Attempts)
	if err != nil {
		return nil, err
	}
	routes := []httpserver.IRoutes{jobRoutes}
	if factory.Workers.Service != nil {
		workerRoutes, err := workers.NewHandler(factory.Workers.Service)
		if err != nil {
			return nil, err
		}
		routes = append(routes, workerRoutes)
	}
	return httpserver.NewHandler(factory.Readiness, factory.Options, routes...)
}
