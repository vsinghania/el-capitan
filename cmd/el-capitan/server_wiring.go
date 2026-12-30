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
	"github.com/vsinghania/el-capitan/internal/provisioning"
	provisioningServiceFactory "github.com/vsinghania/el-capitan/internal/provisioning/factory"
	scheduleServiceFactory "github.com/vsinghania/el-capitan/internal/schedule/factory"
	taskServiceFactory "github.com/vsinghania/el-capitan/internal/task/factory"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	taskDefinitionServiceFactory "github.com/vsinghania/el-capitan/internal/taskdefinition/factory"
	tenantServiceFactory "github.com/vsinghania/el-capitan/internal/tenant/factory"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
	workflowDefinitionServiceFactory "github.com/vsinghania/el-capitan/internal/workflowdefinition/factory"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
	workflowRunServiceFactory "github.com/vsinghania/el-capitan/internal/workflowrun/factory"
)

type serverOptions struct {
	Runtime                  config.Server
	PolicyLimits             taskpolicy.PolicyLimits
	DefinitionPolicyDefaults taskpolicy.Policy
}

// workflowServices are shared by request handling and scheduled run admission.
type workflowServices struct {
	taskDefinitions taskdefinition.IService
	definitions     workflowdefinition.IService
	runs            workflowrun.IService
}

func buildWorkflowServices(database *postgres.Database, options serverOptions) (workflowServices, error) {
	taskDefinitions, err := taskDefinitionServiceFactory.NewPostgresService(database, taskdefinition.Options{
		Defaults: options.DefinitionPolicyDefaults,
		Limits:   options.PolicyLimits,
	})
	if err != nil {
		return workflowServices{}, err
	}
	definitions, err := workflowDefinitionServiceFactory.NewPostgresService(database, taskDefinitions, options.PolicyLimits)
	if err != nil {
		return workflowServices{}, err
	}
	runs, err := workflowRunServiceFactory.NewPostgresService(database, definitions, taskDefinitions, options.PolicyLimits)
	if err != nil {
		return workflowServices{}, err
	}
	return workflowServices{taskDefinitions: taskDefinitions, definitions: definitions, runs: runs}, nil
}

// buildProvisioningService requires ready queues to allow more than two of the
// longest attempts. A notification received during a reconnect can wait for one
// attempt before its own starts.
func buildProvisioningService(database *postgres.Database, configuration *config.Provisioning, limits taskpolicy.PolicyLimits) (provisioning.IService, error) {
	if configuration == nil {
		return provisioningServiceFactory.NewPostgresService(database, nil)
	}
	return provisioningServiceFactory.NewPostgresService(database, &provisioningServiceFactory.BrokerOptions{
		ManagementURL:      configuration.ManagementURL,
		ManagementUsername: configuration.ManagementUsername,
		ManagementPassword: configuration.ManagementPassword,
		WorkerURL:          configuration.WorkerBrokerURL,
		VirtualHost:        configuration.VirtualHost,
		Timeout:            configuration.Timeout,
		MinimumAckTimeout:  2 * limits.MaxAttemptTimeout,
		CredentialsKey:     configuration.CredentialsKey,
	})
}

func buildHandler(database *postgres.Database, options serverOptions, metrics *telemetry.Metrics) (http.Handler, error) {
	workflows, err := buildWorkflowServices(database, options)
	if err != nil {
		return nil, err
	}
	scheduleService, err := scheduleServiceFactory.NewPostgresService(database, workflows.runs, options.Runtime.Schedules)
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
	provisioningService, err := buildProvisioningService(database, options.Runtime.Provisioning, options.PolicyLimits)
	if err != nil {
		return nil, err
	}
	credentials, err := authenticationServiceFactory.NewPostgresService(database)
	if err != nil {
		return nil, err
	}
	taskService, err := taskServiceFactory.NewPostgresService(database, workflows.taskDefinitions, metrics, options.PolicyLimits)
	if err != nil {
		return nil, err
	}
	executionService, err := executionServiceFactory.NewPostgresService(database, workflows.taskDefinitions, options.Runtime.Lifecycle.Lease, metrics)
	if err != nil {
		return nil, err
	}
	handlerFactory := httpHandlerFactory.HandlerFactory{
		Tasks:   httpHandlerFactory.TaskHandlerDependencies{TaskService: taskService, AttemptHistory: executionService},
		Workers: httpHandlerFactory.WorkerHandlerDependencies{ExecutionService: executionService},
		TaskDefinitions: httpHandlerFactory.TaskDefinitionHandlerDependencies{
			Service: workflows.taskDefinitions, RegistrationObserver: metrics,
		},
		WorkflowDefinitions: httpHandlerFactory.WorkflowDefinitionHandlerDependencies{Service: workflows.definitions},
		WorkflowRuns:        httpHandlerFactory.WorkflowRunHandlerDependencies{Service: workflows.runs},
		Schedules:           httpHandlerFactory.ScheduleHandlerDependencies{Service: scheduleService},
		Administration: httpHandlerFactory.AdministrationHandlerDependencies{
			TenantService: tenants, ProvisioningService: provisioningService, KeyService: credentials, Observer: metrics,
		},
		Tenants:        httpHandlerFactory.TenantHandlerDependencies{ProvisioningService: provisioningService},
		Authentication: httpHandlerFactory.AuthenticationDependencies{Service: credentials, Observer: metrics},
		Readiness:      readiness,
		Options: httpserver.Options{
			RequestTimeout: options.Runtime.RequestTimeout,
			Metrics:        metrics,
		},
	}
	return handlerFactory.Build()
}
