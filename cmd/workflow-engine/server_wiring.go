package main

import (
	"net/http"

	authenticationServiceFactory "github.com/vsinghania/workflow-engine/internal/authentication/factory"

	"github.com/vsinghania/workflow-engine/internal/config"
	executionServiceFactory "github.com/vsinghania/workflow-engine/internal/execution/factory"
	"github.com/vsinghania/workflow-engine/internal/health"
	"github.com/vsinghania/workflow-engine/internal/httpserver"
	httpHandlerFactory "github.com/vsinghania/workflow-engine/internal/httpserver/factory"
	"github.com/vsinghania/workflow-engine/internal/job"
	jobServiceFactory "github.com/vsinghania/workflow-engine/internal/job/factory"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/platform/telemetry"
	"github.com/vsinghania/workflow-engine/internal/task"
	taskServiceFactory "github.com/vsinghania/workflow-engine/internal/task/factory"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	taskDefinitionServiceFactory "github.com/vsinghania/workflow-engine/internal/taskdefinition/factory"
	tenantServiceFactory "github.com/vsinghania/workflow-engine/internal/tenant/factory"
)

type serverOptions struct {
	Runtime                  config.Server
	PolicyLimits             task.PolicyLimits
	DefinitionPolicyDefaults task.Policy
	Definitions              []task.Definition
}

func buildHandler(database *postgres.Database, publicationReadiness job.IBrokerAvailability, options serverOptions, metrics *telemetry.Metrics) (http.Handler, error) {
	definitionService, err := taskDefinitionServiceFactory.NewPostgresService(database, taskdefinition.Options{
		Defaults: options.DefinitionPolicyDefaults,
		Limits:   options.PolicyLimits,
	})
	if err != nil {
		return nil, err
	}
	readiness, err := health.NewService(database, publicationReadiness)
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
	handlerFactory := httpHandlerFactory.HandlerFactory{
		TaskDefinitions: httpHandlerFactory.TaskDefinitionHandlerDependencies{
			Service: definitionService, RegistrationObserver: metrics,
		},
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
	if options.Runtime.LegacyExecution {
		jobService, err := buildJobService(database, publicationReadiness, metrics, options)
		if err != nil {
			return nil, err
		}
		executionService, err := executionServiceFactory.NewPostgresService(database, taskServiceFactory.NewResultValidator(), options.Runtime.Lifecycle.Lease, metrics)
		if err != nil {
			return nil, err
		}
		handlerFactory.Jobs = httpHandlerFactory.JobHandlerDependencies{JobService: jobService, AttemptHistory: executionService}
		handlerFactory.Workers = httpHandlerFactory.WorkerHandlerDependencies{ExecutionService: executionService}
	}
	return handlerFactory.Build()
}

func buildJobService(
	database *postgres.Database,
	publicationReadiness job.IBrokerAvailability,
	metrics *telemetry.Metrics,
	options serverOptions,
) (job.IService, error) {
	inputValidator, err := taskServiceFactory.NewInputValidator(options.Definitions)
	if err != nil {
		return nil, &commandError{message: "input schemas could not be compiled", cause: err}
	}
	return jobServiceFactory.NewPostgresService(database, inputValidator, publicationReadiness, metrics, job.Options{
		Definitions:  options.Definitions,
		PolicyLimits: options.PolicyLimits,
	})
}
