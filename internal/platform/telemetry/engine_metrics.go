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
	"github.com/vsinghania/workflow-engine/internal/job"
)

type Metrics struct {
	registry    *prometheus.Registry
	submissions *prometheus.CounterVec
	requests    *prometheus.CounterVec
	durations   *prometheus.HistogramVec
}

func New() *Metrics {
	registry := prometheus.NewRegistry()
	submissions := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "workflow_submissions_total",
		Help: "Durable submission outcomes observed by this process.",
	}, []string{"outcome"})
	requests := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "workflow_http_requests_total",
		Help: "Completed HTTP requests by bounded route and status labels.",
	}, []string{"route", "status"})
	durations := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "workflow_http_duration_seconds",
		Help:    "HTTP request duration in seconds.",
		Buckets: prometheus.DefBuckets,
	}, []string{"route"})
	registry.MustRegister(submissions, requests, durations)
	return &Metrics{
		registry:    registry,
		submissions: submissions,
		requests:    requests,
		durations:   durations,
	}
}

func (metrics *Metrics) Accepted(ctx context.Context, accepted job.Job, created bool) {
	outcome := "reused"
	if created {
		outcome = "created"
		slog.InfoContext(ctx, "job accepted",
			"job_id", accepted.ID,
			"task_id", accepted.TaskID,
			"correlation_id", accepted.CorrelationID,
		)
	}
	metrics.submissions.WithLabelValues(outcome).Inc()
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
