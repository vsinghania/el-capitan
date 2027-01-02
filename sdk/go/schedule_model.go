package elcapitan

import (
	"encoding/json"
	"time"
)

type ScheduleType string

const (
	CronSchedule     ScheduleType = "cron"
	IntervalSchedule ScheduleType = "interval"
	OnceSchedule     ScheduleType = "once"
)

type ScheduleStatus string

const (
	ScheduleActive  ScheduleStatus = "active"
	SchedulePaused  ScheduleStatus = "paused"
	ScheduleExpired ScheduleStatus = "expired"
	// ScheduleCompleted means that a one-time schedule created its run. The run
	// can still be active or can have failed.
	ScheduleCompleted ScheduleStatus = "completed"
)

// ScheduleOverlapPolicy decides whether a cron occurrence starts while an
// earlier run of the same schedule is unfinished.
type ScheduleOverlapPolicy string

const (
	ScheduleOverlapSkip  ScheduleOverlapPolicy = "skip"
	ScheduleOverlapAllow ScheduleOverlapPolicy = "allow"
)

// ScheduleMisfirePolicy decides what happens to cron occurrences missed beyond
// the engine's grace period.
type ScheduleMisfirePolicy string

const (
	ScheduleMisfireSkip     ScheduleMisfirePolicy = "skip"
	ScheduleMisfireFireOnce ScheduleMisfirePolicy = "fire_once"
)

// ScheduleDefinitionReference names a registered workflow. A zero Version
// selects the latest version each time a run is created.
type ScheduleDefinitionReference struct {
	Name    string `json:"name"`
	Version int64  `json:"version,omitempty"`
}

// CreateScheduleRequest declares a cron, interval or one-time schedule. Set only
// the timing fields of its Type. Input may be any JSON value, including null.
//
// A one-time schedule needs either RunAt or Delay and has no StartsAt or EndsAt.
// The engine resolves Delay against its own clock when it creates the schedule
// and returns the result as RunAt.
//
// Interval, InitialDelay and Delay are Go-style durations in whole milliseconds, such
// as "30m" or the result of time.Duration.String.
type CreateScheduleRequest struct {
	IdempotencyKey string                      `json:"-"`
	Name           string                      `json:"name"`
	Definition     ScheduleDefinitionReference `json:"definition"`
	Type           ScheduleType                `json:"type"`
	Input          json.RawMessage             `json:"input"`
	CronExpression string                      `json:"cron_expression,omitempty"`
	Timezone       string                      `json:"timezone,omitempty"`
	OverlapPolicy  ScheduleOverlapPolicy       `json:"overlap_policy,omitempty"`
	MisfirePolicy  ScheduleMisfirePolicy       `json:"misfire_policy,omitempty"`
	Interval       string                      `json:"interval,omitempty"`
	InitialDelay   string                      `json:"initial_delay,omitempty"`
	RunAt          *time.Time                  `json:"run_at,omitempty"`
	Delay          string                      `json:"delay,omitempty"`
	StartsAt       *time.Time                  `json:"starts_at,omitempty"`
	EndsAt         *time.Time                  `json:"ends_at,omitempty"`
}

// UpdateScheduleRequest changes the fields that are set. Zero fields are
// omitted and keep their current values.
//
// Set Input to json.RawMessage("null") to supply a JSON null. A Definition
// without a Version selects the latest version. Set "0s" to remove an initial
// delay. RunAt moves a one-time schedule that has not created its run.
type UpdateScheduleRequest struct {
	Name           string                       `json:"name,omitempty"`
	Definition     *ScheduleDefinitionReference `json:"definition,omitempty"`
	Input          json.RawMessage              `json:"input,omitempty"`
	CronExpression string                       `json:"cron_expression,omitempty"`
	Timezone       string                       `json:"timezone,omitempty"`
	OverlapPolicy  ScheduleOverlapPolicy        `json:"overlap_policy,omitempty"`
	MisfirePolicy  ScheduleMisfirePolicy        `json:"misfire_policy,omitempty"`
	Interval       string                       `json:"interval,omitempty"`
	InitialDelay   string                       `json:"initial_delay,omitempty"`
	RunAt          *time.Time                   `json:"run_at,omitempty"`
	StartsAt       ScheduleBoundaryChange       `json:"starts_at,omitzero"`
	EndsAt         ScheduleBoundaryChange       `json:"ends_at,omitzero"`
}

// ScheduleBoundaryChange sets or removes one end of the activation window. The
// zero value leaves the boundary unchanged.
type ScheduleBoundaryChange struct {
	supplied bool
	boundary *time.Time
}

// SetScheduleBoundary moves a boundary to the given time.
func SetScheduleBoundary(boundary time.Time) ScheduleBoundaryChange {
	return ScheduleBoundaryChange{supplied: true, boundary: &boundary}
}

// ClearScheduleBoundary removes a boundary.
func ClearScheduleBoundary() ScheduleBoundaryChange {
	return ScheduleBoundaryChange{supplied: true}
}

// MarshalJSON encodes the boundary as a timestamp, or as null when removed.
func (change ScheduleBoundaryChange) MarshalJSON() ([]byte, error) {
	return json.Marshal(change.boundary)
}

// ScheduleSummary describes a schedule without its input. Timing fields that
// belong to another schedule type are empty.
type ScheduleSummary struct {
	ID             string                      `json:"id"`
	Name           string                      `json:"name"`
	Definition     ScheduleDefinitionReference `json:"definition"`
	Type           ScheduleType                `json:"type"`
	Status         ScheduleStatus              `json:"status"`
	CronExpression string                      `json:"cron_expression,omitempty"`
	Timezone       string                      `json:"timezone,omitempty"`
	OverlapPolicy  ScheduleOverlapPolicy       `json:"overlap_policy,omitempty"`
	MisfirePolicy  ScheduleMisfirePolicy       `json:"misfire_policy,omitempty"`
	Interval       string                      `json:"interval,omitempty"`
	InitialDelay   string                      `json:"initial_delay,omitempty"`
	// RunAt is the planned time of a one-time schedule in every state.
	RunAt    *time.Time `json:"run_at,omitempty"`
	StartsAt *time.Time `json:"starts_at,omitempty"`
	EndsAt   *time.Time `json:"ends_at,omitempty"`
	// NextRunAt is nil when no occurrence is due, including while an interval
	// schedule waits for LastRunID to finish.
	NextRunAt *time.Time `json:"next_run_at,omitempty"`
	LastRunID string     `json:"last_run_id,omitempty"`
	// LastError is the permanent failure that paused the schedule. Failed
	// workflow runs are not recorded here.
	LastError string    `json:"last_error,omitempty"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Schedule includes the input that each run receives.
type Schedule struct {
	ScheduleSummary
	Input json.RawMessage `json:"input"`
}

type ListSchedulesOptions struct {
	Limit   int
	AfterID string
}

type SchedulePage struct {
	Items       []ScheduleSummary `json:"items"`
	NextAfterID string            `json:"next_after_id,omitempty"`
}
