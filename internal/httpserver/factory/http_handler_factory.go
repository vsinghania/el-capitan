// Package factory assembles the engine's HTTP handler with its capability routes.
package factory

import (
	"net/http"

	"github.com/vsinghania/workflow-engine/internal/authentication"

	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/httpserver"
	"github.com/vsinghania/workflow-engine/internal/httpserver/internal/administration"
	httpauth "github.com/vsinghania/workflow-engine/internal/httpserver/internal/authentication"
	"github.com/vsinghania/workflow-engine/internal/httpserver/internal/taskdefinitions"
	"github.com/vsinghania/workflow-engine/internal/httpserver/internal/tasks"
	"github.com/vsinghania/workflow-engine/internal/httpserver/internal/workers"
	"github.com/vsinghania/workflow-engine/internal/httpserver/internal/workflowdefinitions"
	"github.com/vsinghania/workflow-engine/internal/httpserver/internal/workflowruns"
	"github.com/vsinghania/workflow-engine/internal/task"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	"github.com/vsinghania/workflow-engine/internal/tenant"
	"github.com/vsinghania/workflow-engine/internal/workflowdefinition"
	"github.com/vsinghania/workflow-engine/internal/workflowrun"
)

// TaskHandlerDependencies supplies the dependencies used by the task controller.
type TaskHandlerDependencies struct {
	TaskService    task.IService
	AttemptHistory tasks.IExecutionInspection
}

type WorkerHandlerDependencies struct {
	ExecutionService execution.IService
}

type TaskDefinitionHandlerDependencies struct {
	Service              taskdefinition.IService
	RegistrationObserver taskdefinitions.IRegistrationObserver
}

type WorkflowDefinitionHandlerDependencies struct {
	Service workflowdefinition.IService
}

type WorkflowRunHandlerDependencies struct {
	Service workflowrun.IService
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
	Tasks               TaskHandlerDependencies
	Workers             WorkerHandlerDependencies
	TaskDefinitions     TaskDefinitionHandlerDependencies
	WorkflowDefinitions WorkflowDefinitionHandlerDependencies
	WorkflowRuns        WorkflowRunHandlerDependencies
	Administration      AdministrationHandlerDependencies
	Authentication      AuthenticationDependencies
	Readiness           httpserver.IReadiness
	Options             httpserver.Options
}

// Build creates the root handler for the caller's HTTP server.
func (factory HandlerFactory) Build() (http.Handler, error) {
	routes, err := factory.buildProtectedRoutes()
	if err != nil {
		return nil, err
	}
	return httpserver.NewHandler(factory.Readiness, factory.Options, routes...)
}

func (factory HandlerFactory) buildProtectedRoutes() ([]httpserver.IRoutes, error) {
	middleware, err := httpauth.NewMiddleware(factory.Authentication.Service, factory.Authentication.Observer)
	if err != nil {
		return nil, err
	}
	var routes []httpserver.IRoutes
	if factory.Tasks.TaskService != nil {
		handler, err := tasks.NewHandler(factory.Tasks.TaskService, factory.Tasks.AttemptHistory, middleware)
		if err != nil {
			return nil, err
		}
		routes = append(routes, handler)
	}
	if factory.Workers.ExecutionService != nil {
		handler, err := workers.NewHandler(factory.Workers.ExecutionService, middleware)
		if err != nil {
			return nil, err
		}
		routes = append(routes, handler)
	}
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
	if factory.WorkflowDefinitions.Service != nil {
		handler, err := workflowdefinitions.NewHandler(factory.WorkflowDefinitions.Service, middleware)
		if err != nil {
			return nil, err
		}
		routes = append(routes, handler)
	}
	if factory.WorkflowRuns.Service != nil {
		handler, err := workflowruns.NewHandler(factory.WorkflowRuns.Service, middleware)
		if err != nil {
			return nil, err
		}
		routes = append(routes, handler)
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
