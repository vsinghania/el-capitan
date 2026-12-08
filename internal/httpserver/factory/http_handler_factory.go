// Package factory assembles the engine's HTTP handler with its capability routes.
package factory

import (
	"net/http"

	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/httpserver"
	"github.com/vsinghania/workflow-engine/internal/httpserver/internal/jobs"
	"github.com/vsinghania/workflow-engine/internal/httpserver/internal/taskdefinitions"
	"github.com/vsinghania/workflow-engine/internal/httpserver/internal/workers"
	"github.com/vsinghania/workflow-engine/internal/job"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
)

// JobHandlerDependencies supplies the dependencies used by the job controller.
type JobHandlerDependencies struct {
	JobService     job.IService
	AttemptHistory jobs.IAttemptHistory
}

type WorkerHandlerDependencies struct {
	ExecutionService execution.IService
}

type TaskDefinitionHandlerDependencies struct {
	Service              taskdefinition.IService
	RegistrationObserver taskdefinitions.IRegistrationObserver
}

// HandlerFactory assembles feature controllers and the shared HTTP router.
type HandlerFactory struct {
	Jobs            JobHandlerDependencies
	Workers         WorkerHandlerDependencies
	TaskDefinitions TaskDefinitionHandlerDependencies
	Readiness       httpserver.IReadiness
	Options         httpserver.Options
}

// Build creates the root handler for the caller's HTTP server.
func (factory HandlerFactory) Build() (http.Handler, error) {
	jobHandler, err := jobs.NewHandler(factory.Jobs.JobService, factory.Jobs.AttemptHistory)
	if err != nil {
		return nil, err
	}
	routes := []httpserver.IRoutes{jobHandler}
	if factory.Workers.ExecutionService != nil {
		workerHandler, err := workers.NewHandler(factory.Workers.ExecutionService)
		if err != nil {
			return nil, err
		}
		routes = append(routes, workerHandler)
	}
	if factory.TaskDefinitions.Service != nil {
		definitionHandler, err := taskdefinitions.NewHandler(factory.TaskDefinitions.Service, factory.TaskDefinitions.RegistrationObserver)
		if err != nil {
			return nil, err
		}
		routes = append(routes, definitionHandler)
	}
	return httpserver.NewHandler(factory.Readiness, factory.Options, routes...)
}
