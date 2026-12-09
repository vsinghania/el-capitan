package main

import (
	"net/http"

	authenticationServiceFactory "github.com/vsinghania/workflow-engine/internal/authentication/factory"

	"github.com/vsinghania/workflow-engine/internal/config"
	executionServiceFactory "github.com/vsinghania/workflow-engine/internal/execution/factory"
	"github.com/vsinghania/workflow-engine/internal/health"
	"github.com/vsinghania/workflow-engine/internal/httpserver"
	httpHandlerFactory "github.com/vsinghania/workflow-engine/internal/httpserver/factory"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/platform/telemetry"
	taskServiceFactory "github.com/vsinghania/workflow-engine/internal/task/factory"
	"github.com/vsinghania/workflow-engine/internal/task/taskpolicy"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	taskDefinitionServiceFactory "github.com/vsinghania/workflow-engine/internal/taskdefinition/factory"
	tenantServiceFactory "github.com/vsinghania/workflow-engine/internal/tenant/factory"
	workflowDefinitionServiceFactory "github.com/vsinghania/workflow-engine/internal/workflowdefinition/factory"
	workflowRunServiceFactory "github.com/vsinghania/workflow-engine/internal/workflowrun/factory"
)

type serverOptions struct {
	Runtime                  config.Server
	PolicyLimits             taskpolicy.PolicyLimits
	DefinitionPolicyDefaults taskpolicy.Policy
}

func buildHandler(database *postgres.Database, options serverOptions, metrics *telemetry.Metrics) (http.Handler, error) {
	definitionService, err := taskDefinitionServiceFactory.NewPostgresService(database, taskdefinition.Options{
		Defaults: options.DefinitionPolicyDefaults,
		Limits:   options.PolicyLimits,
	})
	if err != nil {
		return nil, err
	}
	workflowDefinitionService, err := workflowDefinitionServiceFactory.NewPostgresService(database, definitionService, options.PolicyLimits)
	if err != nil {
		return nil, err
	}
	workflowRunService, err := workflowRunServiceFactory.NewPostgresService(database, workflowDefinitionService, definitionService, options.PolicyLimits)
	if err != nil {
		return nil, err
	}
	readiness, err := health.NewService(database)
	if err != nil {
		return nil, err
	}
	tenants, err := tenantServiceFactory.NewPostgresService(database)
	if err != nil {
		return nil, err
	}
	credentials, err := authenticationServiceFactory.NewPostgresService(database)
	if err != nil {
		return nil, err
	}
	taskService, err := taskServiceFactory.NewPostgresService(database, definitionService, metrics, options.PolicyLimits)
	if err != nil {
		return nil, err
	}
	executionService, err := executionServiceFactory.NewPostgresService(database, definitionService, options.Runtime.Lifecycle.Lease, metrics)
	if err != nil {
		return nil, err
	}
	handlerFactory := httpHandlerFactory.HandlerFactory{
		Tasks:   httpHandlerFactory.TaskHandlerDependencies{TaskService: taskService, AttemptHistory: executionService},
		Workers: httpHandlerFactory.WorkerHandlerDependencies{ExecutionService: executionService},
		TaskDefinitions: httpHandlerFactory.TaskDefinitionHandlerDependencies{
			Service: definitionService, RegistrationObserver: metrics,
		},
		WorkflowDefinitions: httpHandlerFactory.WorkflowDefinitionHandlerDependencies{Service: workflowDefinitionService},
		WorkflowRuns:        httpHandlerFactory.WorkflowRunHandlerDependencies{Service: workflowRunService},
		Administration: httpHandlerFactory.AdministrationHandlerDependencies{
			TenantService: tenants, KeyService: credentials, Observer: metrics,
		},
		Authentication: httpHandlerFactory.AuthenticationDependencies{Service: credentials, Observer: metrics},
		Readiness:      readiness,
		Options: httpserver.Options{
			RequestTimeout: options.Runtime.RequestTimeout,
			Metrics:        metrics,
		},
	}
	return handlerFactory.Build()
}
