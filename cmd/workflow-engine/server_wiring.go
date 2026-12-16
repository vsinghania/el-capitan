package main

import (
	"net/http"

	authenticationServiceFactory "github.com/vsinghania/el-capitan/internal/authentication/factory"

	"github.com/vsinghania/el-capitan/internal/config"
	executionServiceFactory "github.com/vsinghania/el-capitan/internal/execution/factory"
	"github.com/vsinghania/el-capitan/internal/health"
	"github.com/vsinghania/el-capitan/internal/httpserver"
	httpHandlerFactory "github.com/vsinghania/el-capitan/internal/httpserver/factory"
	"github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/telemetry"
	taskServiceFactory "github.com/vsinghania/el-capitan/internal/task/factory"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	taskDefinitionServiceFactory "github.com/vsinghania/el-capitan/internal/taskdefinition/factory"
	tenantServiceFactory "github.com/vsinghania/el-capitan/internal/tenant/factory"
	workflowDefinitionServiceFactory "github.com/vsinghania/el-capitan/internal/workflowdefinition/factory"
	workflowRunServiceFactory "github.com/vsinghania/el-capitan/internal/workflowrun/factory"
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
