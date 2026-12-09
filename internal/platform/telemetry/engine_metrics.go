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
	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/task"
)

type Metrics struct {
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
	registry.MustRegister(submissions, registrations, authentication, administration, requests, durations, events, scanErrors, scanLag, queuedAge, pending)
	return &Metrics{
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
			metrics.ObserveExecution("retry_activated")
		case execution.ReconcileDispatches:
			metrics.ObserveExecution("dispatch_reconciled")
		case execution.ExpireSuspensions:
			metrics.ObserveExecution(execution.SuspensionTimeout)
		case execution.RecoverExpired:
			metrics.ObserveExecution(transition.AttemptReason)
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
