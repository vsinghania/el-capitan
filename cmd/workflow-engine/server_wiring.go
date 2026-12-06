package main

import (
	"net/http"

	"github.com/vsinghania/workflow-engine/internal/config"
	"github.com/vsinghania/workflow-engine/internal/dispatch"
	dispatchServiceFactory "github.com/vsinghania/workflow-engine/internal/dispatch/factory"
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
)

type serverOptions struct {
	Runtime      config.Server
	PolicyLimits task.PolicyLimits
	Definitions  []task.Definition
}

func buildDispatchPublisher(database *postgres.Database, transport dispatch.IPublishingTransport) (*dispatch.Publisher, error) {
	dispatchService, err := dispatchServiceFactory.NewPostgresService(database)
	if err != nil {
		return nil, err
	}
	return dispatch.NewPublisher(dispatchService, transport)
}

func buildHandler(database *postgres.Database, publicationReadiness job.IBrokerAvailability, options serverOptions) (http.Handler, error) {
	metrics := telemetry.New()
	jobService, err := buildJobService(database, publicationReadiness, metrics, options)
	if err != nil {
		return nil, err
	}
	executionService, err := executionServiceFactory.NewPostgresService(database, taskServiceFactory.NewResultValidator())
	if err != nil {
		return nil, err
	}
	readiness, err := health.NewService(database, publicationReadiness)
	if err != nil {
		return nil, err
	}
	handlerFactory := httpHandlerFactory.HandlerFactory{
		Jobs: httpHandlerFactory.JobHandlerDependencies{
			JobService:     jobService,
			AttemptHistory: executionService,
		},
		Workers:   httpHandlerFactory.WorkerHandlerDependencies{ExecutionService: executionService},
		Readiness: readiness,
		Options: httpserver.Options{
			RequestTimeout: options.Runtime.RequestTimeout,
			Metrics:        metrics,
		},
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
