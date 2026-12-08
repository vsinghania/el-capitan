// Package factory assembles the engine's HTTP handler with its capability routes.
package factory

import (
	"net/http"

	"github.com/vsinghania/workflow-engine/internal/authentication"

	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/httpserver"
	"github.com/vsinghania/workflow-engine/internal/httpserver/internal/administration"
	httpauth "github.com/vsinghania/workflow-engine/internal/httpserver/internal/authentication"
	"github.com/vsinghania/workflow-engine/internal/httpserver/internal/jobs"
	"github.com/vsinghania/workflow-engine/internal/httpserver/internal/taskdefinitions"
	"github.com/vsinghania/workflow-engine/internal/httpserver/internal/workers"
	"github.com/vsinghania/workflow-engine/internal/job"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	"github.com/vsinghania/workflow-engine/internal/tenant"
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

type AdministrationHandlerDependencies struct {
	TenantService tenant.IService
	KeyService    authentication.ITenantKeyService
	Observer      administration.IObserver
}

type AuthenticationDependencies struct {
	Service  authentication.IAuthenticator
	Observer httpauth.IObserver
}

// HandlerFactory assembles feature controllers and the shared HTTP router.
type HandlerFactory struct {
	Jobs            JobHandlerDependencies
	Workers         WorkerHandlerDependencies
	TaskDefinitions TaskDefinitionHandlerDependencies
	Administration  AdministrationHandlerDependencies
	Authentication  AuthenticationDependencies
	Readiness       httpserver.IReadiness
	Options         httpserver.Options
}

// Build creates the root handler for the caller's HTTP server.
func (factory HandlerFactory) Build() (http.Handler, error) {
	var routes []httpserver.IRoutes
	if factory.Jobs.JobService != nil {
		jobHandler, err := jobs.NewHandler(factory.Jobs.JobService, factory.Jobs.AttemptHistory)
		if err != nil {
			return nil, err
		}
		routes = append(routes, jobHandler)
	}
	if factory.Workers.ExecutionService != nil {
		workerHandler, err := workers.NewHandler(factory.Workers.ExecutionService)
		if err != nil {
			return nil, err
		}
		routes = append(routes, workerHandler)
	}
	if factory.TaskDefinitions.Service != nil || factory.Administration.TenantService != nil {
		protectedRoutes, err := factory.buildProtectedRoutes()
		if err != nil {
			return nil, err
		}
		routes = append(routes, protectedRoutes...)
	}
	return httpserver.NewHandler(factory.Readiness, factory.Options, routes...)
}

func (factory HandlerFactory) buildProtectedRoutes() ([]httpserver.IRoutes, error) {
	middleware, err := httpauth.NewMiddleware(factory.Authentication.Service, factory.Authentication.Observer)
	if err != nil {
		return nil, err
	}
	var routes []httpserver.IRoutes
	if factory.TaskDefinitions.Service != nil {
		definitions, err := taskdefinitions.NewHandler(factory.TaskDefinitions.Service, factory.TaskDefinitions.RegistrationObserver, middleware)
		if err != nil {
			return nil, err
		}
		global, err := taskdefinitions.NewAdminHandler(factory.TaskDefinitions.Service, factory.TaskDefinitions.RegistrationObserver, middleware)
		if err != nil {
			return nil, err
		}
		routes = append(routes, definitions, global)
	}
	if factory.Administration.TenantService != nil {
		admin, err := administration.NewHandler(factory.Administration.TenantService, factory.Administration.KeyService, middleware, factory.Administration.Observer)
		if err != nil {
			return nil, err
		}
		routes = append(routes, admin)
	}
	return routes, nil
}
