// Package telemetry provides process-local metrics and safe lifecycle logging.
package telemetry

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/vsinghania/el-capitan/internal/execution"
	"github.com/vsinghania/el-capitan/internal/orchestration"
	"github.com/vsinghania/el-capitan/internal/task"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

type Metrics struct {
	scheduleMetrics

	registry                    *prometheus.Registry
	authentication              *prometheus.CounterVec
	administration              *prometheus.CounterVec
	submissions                 *prometheus.CounterVec
	taskDefinitionRegistrations *prometheus.CounterVec
	requests                    *prometheus.CounterVec
	durations                   *prometheus.HistogramVec
	executionEvents             *prometheus.CounterVec
	scanErrors                  *prometheus.CounterVec
	scanLag                     *prometheus.GaugeVec
	queuedAge                   prometheus.Gauge
	pendingPublications         prometheus.Gauge
	orchestrationEvents         *prometheus.CounterVec
	orchestrationDuration       prometheus.Histogram
	orchestrationPending        prometheus.Gauge
	orchestrationOldest         prometheus.Gauge
}

func New() *Metrics {
	registry := prometheus.NewRegistry()
	submissions := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "workflow_submissions_total",
		Help: "Durable submission outcomes observed by this process.",
	}, []string{"outcome"})
	registrations := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "workflow_task_definition_registrations_total",
		Help: "Task definition registration requests by outcome.",
	}, []string{"outcome"})
	authentication := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "workflow_api_authentication_total",
		Help: "Completed credential checks by class and outcome.",
	}, []string{"credential_class", "outcome"})
	administration := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "workflow_administration_total",
		Help: "Completed administrative operations by outcome.",
	}, []string{"operation", "outcome"})
	requests := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "workflow_http_requests_total",
		Help: "Completed HTTP requests by bounded route and status labels.",
	}, []string{"route", "status"})
	durations := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "workflow_http_duration_seconds",
		Help:    "HTTP request duration in seconds.",
		Buckets: prometheus.DefBuckets,
	}, []string{"route"})
	events := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "workflow_execution_events_total",
		Help: "Committed execution transitions and heartbeat outcomes.",
	}, []string{"event"})
	scanErrors := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "workflow_execution_scan_errors_total",
		Help: "Execution scans with storage errors.",
	}, []string{"scan"})
	scanLag := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "workflow_execution_scan_lag_seconds",
		Help: "Oldest due candidate age in the last successful scan.",
	}, []string{"scan"})
	queuedAge := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "workflow_reconciled_queued_age_seconds",
		Help: "Oldest dispatch age among reconciled rows in the last successful scan.",
	})
	pending := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "workflow_pending_publications",
		Help: "Unpublished outbox rows, capped at 1000.",
	})
	orchestrationEvents := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "workflow_orchestration_events_total",
		Help: "Workflow orchestration outcomes and committed transitions by event.",
	}, []string{"event"})
	orchestrationDuration := prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "workflow_orchestration_event_duration_seconds",
		Help: "Time spent processing one workflow event candidate.",
	})
	orchestrationPending := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "workflow_orchestration_pending_events",
		Help: "Unprocessed workflow events, capped at 1000.",
	})
	orchestrationOldest := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "workflow_orchestration_oldest_pending_event_seconds",
		Help: "Age of the oldest unprocessed workflow event.",
	})
	registry.MustRegister(orchestrationEvents, orchestrationDuration, orchestrationPending, orchestrationOldest)
	registry.MustRegister(submissions, registrations, authentication, administration, requests, durations, events, scanErrors, scanLag, queuedAge, pending)
	return &Metrics{
		scheduleMetrics:             newScheduleMetrics(registry),
		registry:                    registry,
		authentication:              authentication,
		administration:              administration,
		submissions:                 submissions,
		taskDefinitionRegistrations: registrations,
		requests:                    requests,
		durations:                   durations,
		executionEvents:             events,
		scanErrors:                  scanErrors,
		scanLag:                     scanLag,
		queuedAge:                   queuedAge,
		pendingPublications:         pending,
		orchestrationEvents:         orchestrationEvents,
		orchestrationDuration:       orchestrationDuration,
		orchestrationPending:        orchestrationPending,
		orchestrationOldest:         orchestrationOldest,
	}
}

func (metrics *Metrics) Accepted(ctx context.Context, accepted task.Task, created bool) {
	outcome := "reused"
	if created {
		outcome = "created"
		slog.InfoContext(ctx, "task accepted",
			"tenant_id", accepted.TenantID,
			"task_id", accepted.ID,
			"correlation_id", accepted.CorrelationID,
		)
	}
	metrics.submissions.WithLabelValues(outcome).Inc()
}

func (metrics *Metrics) ObservePublisherReadiness(ready func() bool) {
	metrics.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "workflow_publisher_ready",
		Help: "Whether the dispatch publisher has an active, unblocked broker session.",
	}, func() float64 {
		if ready() {
			return 1
		}
		return 0
	}))
}

func (metrics *Metrics) ObserveTaskDefinitionRegistration(outcome string) {
	metrics.taskDefinitionRegistrations.WithLabelValues(outcome).Inc()
}

func (metrics *Metrics) ObserveHTTP(route string, status int, duration time.Duration) {
	if route == "" {
		route = "unmatched"
	}
	metrics.requests.WithLabelValues(route, strconv.Itoa(status)).Inc()
	metrics.durations.WithLabelValues(route).Observe(duration.Seconds())
}

func (metrics *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(metrics.registry, promhttp.HandlerOpts{})
}

func (metrics *Metrics) ObserveExecution(event string) {
	metrics.executionEvents.WithLabelValues(event).Inc()
}

func (metrics *Metrics) ObserveExecutionSweep(kind execution.SweepKind, result execution.SweepResult, failed bool) {
	for _, transition := range result.Transitions {
		switch kind {
		case execution.ActivateRetries:
			if transition.Reason == execution.TaskTimeout {
				metrics.ObserveExecution(execution.TaskTimeout)
			} else {
				metrics.ObserveExecution("retry_activated")
			}
		case execution.ReconcileDispatches:
			metrics.ObserveExecution("dispatch_reconciled")
		case execution.ExpireSuspensions:
			metrics.ObserveExecution(transition.Reason)
		case execution.RecoverExpired:
			if transition.AttemptReason != "" {
				metrics.ObserveExecution(transition.AttemptReason)
			}
			if transition.Reason == execution.TaskTimeout {
				metrics.ObserveExecution(execution.TaskTimeout)
			}
			if transition.Status == "retry_wait" {
				metrics.ObserveExecution("retry_scheduled")
			} else if transition.Reason == execution.AttemptsExhausted {
				metrics.ObserveExecution("retry_exhausted")
			}
		}
	}
	if failed {
		metrics.scanErrors.WithLabelValues(string(kind)).Inc()
		return
	}
	metrics.scanLag.WithLabelValues(string(kind)).Set(result.Lag.Seconds())
	if kind == execution.ReconcileDispatches {
		metrics.queuedAge.Set(result.QueuedAge.Seconds())
		metrics.pendingPublications.Set(float64(result.PendingPublications))
	}
}

func (metrics *Metrics) ObserveAuthentication(class, outcome string) {
	metrics.authentication.WithLabelValues(class, outcome).Inc()
}

func (metrics *Metrics) ObserveAdministration(operation, outcome string) {
	metrics.administration.WithLabelValues(operation, outcome).Inc()
}

func (metrics *Metrics) ObserveOrchestrationDiscovery(backlog orchestration.Backlog, failed bool) {
	if failed {
		metrics.orchestrationEvents.WithLabelValues("discovery_failed").Inc()
		return
	}
	metrics.orchestrationPending.Set(float64(backlog.Pending))
	metrics.orchestrationOldest.Set(backlog.OldestAge.Seconds())
}

func (metrics *Metrics) ObserveOrchestrationEvent(result orchestration.ProcessingResult, duration time.Duration, failed bool) {
	metrics.orchestrationDuration.Observe(duration.Seconds())
	switch {
	case failed:
		metrics.orchestrationEvents.WithLabelValues("processing_failed").Inc()
	case result.Contended:
		metrics.orchestrationEvents.WithLabelValues("run_lock_contended").Inc()
	case result.Processed:
		metrics.orchestrationEvents.WithLabelValues("processed").Inc()
		metrics.orchestrationEvents.WithLabelValues("task_activated").Add(float64(result.Changes.Activated))
		metrics.orchestrationEvents.WithLabelValues("task_skipped").Add(float64(result.Changes.Skipped))
		switch result.Changes.Finished {
		case workflowrun.Succeeded:
			metrics.orchestrationEvents.WithLabelValues("run_succeeded").Inc()
		case workflowrun.Failed:
			metrics.orchestrationEvents.WithLabelValues("run_failed").Inc()
		}
	}
}

func (metrics *Metrics) ObserveOrchestrationRetryWriteFailure() {
	metrics.orchestrationEvents.WithLabelValues("retry_write_failed").Inc()
}
