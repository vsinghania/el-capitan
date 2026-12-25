package telemetry

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/vsinghania/el-capitan/internal/schedule"
)

// scheduleMetrics records scheduler decisions without tenant or schedule labels.
type scheduleMetrics struct {
	decisions    *prometheus.CounterVec
	failures     *prometheus.CounterVec
	events       *prometheus.CounterVec
	lag          prometheus.Histogram
	pollDuration *prometheus.HistogramVec
	pollErrors   *prometheus.CounterVec
	active       prometheus.Gauge
}

func newScheduleMetrics(registry *prometheus.Registry) scheduleMetrics {
	metrics := scheduleMetrics{
		decisions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "workflow_schedule_decisions_total",
			Help: "Committed trigger decisions by outcome. A coalesced skip or catch-up counts once.",
		}, []string{"outcome"}),
		failures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "workflow_schedule_failures_total",
			Help: "Failed schedule operations by bounded category.",
		}, []string{"category"}),
		events: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "workflow_schedule_events_total",
			Help: "Schedule expiries, interval restarts and admission deferrals.",
		}, []string{"event"}),
		lag: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "workflow_schedule_lag_seconds",
			Help:    "Delay between an intended occurrence and the creation of its run.",
			Buckets: []float64{0.1, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 1800, 3600, 21600},
		}),
		pollDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "workflow_schedule_poll_duration_seconds",
			Help: "Duration of one scheduler poll by loop.",
		}, []string{"loop"}),
		pollErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "workflow_schedule_poll_errors_total",
			Help: "Scheduler polls with a discovery, expiry or sampling error.",
		}, []string{"loop"}),
		active: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "workflow_schedules_active",
			Help: "Active schedules in the database. Every replica reports the same total; aggregate with max.",
		}),
	}
	registry.MustRegister(metrics.decisions, metrics.failures, metrics.events, metrics.lag,
		metrics.pollDuration, metrics.pollErrors, metrics.active)
	return metrics
}

func (metrics scheduleMetrics) ObserveScheduleTrigger(trigger schedule.Trigger) {
	metrics.decisions.WithLabelValues(string(trigger.Outcome)).Inc()
	switch trigger.Outcome {
	case schedule.OutcomeCreated:
		metrics.lag.Observe(trigger.Lag.Seconds())
	case schedule.OutcomePausedByFailure:
		metrics.failures.WithLabelValues(string(trigger.Failure)).Inc()
	}
}

func (metrics scheduleMetrics) ObserveScheduleFailure(category string) {
	metrics.failures.WithLabelValues(category).Inc()
}

func (metrics scheduleMetrics) ObserveScheduleEvents(event string, count int) {
	metrics.events.WithLabelValues(event).Add(float64(count))
}

func (metrics scheduleMetrics) ObserveSchedulePoll(loop string, duration time.Duration, failed bool) {
	metrics.pollDuration.WithLabelValues(loop).Observe(duration.Seconds())
	if failed {
		metrics.pollErrors.WithLabelValues(loop).Inc()
	}
}

func (metrics scheduleMetrics) ObserveActiveSchedules(count int) {
	metrics.active.Set(float64(count))
}
