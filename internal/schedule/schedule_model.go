// Package schedule owns recurring and one-time creation of ordinary workflow
// runs. It decides when a registered workflow starts and never takes part in
// executing it.
package schedule

import (
	"bytes"
	"errors"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

const (
	MinInterval     = time.Second
	MinDelay        = time.Second
	DefaultTimezone = "UTC"
	maxNameLength   = 128
	// maxRunYear is the last year that RFC 3339 can represent.
	maxRunYear = 9999
)

var (
	ErrInvalidRequest = errors.New("invalid schedule request")
	ErrInvalidCron    = errors.New("invalid or unsatisfiable cron schedule")
	ErrInvalidInput   = errors.New("schedule input is not a valid JSON document")
	ErrNotFound       = errors.New("schedule not found")
	ErrConflict       = errors.New("schedule creation key already has different content")
	ErrLimitReached   = errors.New("tenant schedule limit reached")
	ErrExpired        = errors.New("schedule has expired")
	ErrCompleted      = errors.New("one-time schedule has already created its run")
	ErrActivated      = errors.New("initial delay is fixed after first activation")
	ErrChanged        = errors.New("schedule changed during the update")
	ErrUnavailable    = errors.New("schedule storage is unavailable")
)

type Type string

const (
	TypeCron     Type = "cron"
	TypeInterval Type = "interval"
	TypeOnce     Type = "once"
)

type Status string

const (
	StatusActive  Status = "active"
	StatusPaused  Status = "paused"
	StatusExpired Status = "expired"
	// StatusCompleted means that a one-time schedule created its run. It says
	// nothing about the outcome of that run.
	StatusCompleted Status = "completed"
)

type OverlapPolicy string

const (
	OverlapSkip  OverlapPolicy = "skip"
	OverlapAllow OverlapPolicy = "allow"
)

type MisfirePolicy string

const (
	MisfireSkip     MisfirePolicy = "skip"
	MisfireFireOnce MisfirePolicy = "fire_once"
)

// FailureCode is the only diagnostic persisted when a schedule pauses itself.
type FailureCode string

const (
	FailureInvalidInput     FailureCode = "invalid_workflow_input"
	FailureWorkflowNotFound FailureCode = "workflow_not_found"
	FailureInvalidPolicy    FailureCode = "invalid_policy"
	FailureInvalidCron      FailureCode = "invalid_cron"
)

type CronTiming struct {
	Expression string
	Timezone   string
	Overlap    OverlapPolicy
	Misfire    MisfirePolicy
}

type IntervalTiming struct {
	// Every is measured from the previous run's terminal timestamp.
	Every        time.Duration
	InitialDelay time.Duration
}

type Key struct {
	TenantID tenant.TenantID
	ID       string
}

type Schedule struct {
	Key
	Name string
	// Definition.Version is workflowrun.LatestVersion unless pinned.
	Definition workflowrun.DefinitionReference
	Input      []byte
	Type       Type
	Cron       CronTiming
	Interval   IntervalTiming
	// RunAt is the planned occurrence of a one-time schedule in every state. It
	// is nil for the other types.
	RunAt    *time.Time
	Status   Status
	StartsAt *time.Time
	EndsAt   *time.Time
	// ActivatedAt starts an interval schedule's first activation. It can be in
	// the future. Nil means the schedule was paused before activating.
	ActivatedAt *time.Time
	// NextRunAt is nil for an active interval schedule until reconciliation
	// observes that LastRunID finished. The run may already be terminal. It
	// equals RunAt for an active one-time schedule.
	NextRunAt *time.Time
	LastRunID string
	LastError FailureCode
	// RetryAt delays NextRunAt after FailureCount failed or deferred attempts.
	// It never changes the occurrence's identity. Saving a transition clears both.
	RetryAt      *time.Time
	FailureCount int64
	CreatedAt    time.Time
	// UpdatedAt identifies the last saved transition. Deferral leaves it unchanged.
	UpdatedAt time.Time
}

// PlannedRunAt hides a computed time that the activation window rules out.
func (schedule Schedule) PlannedRunAt() *time.Time {
	if schedule.NextRunAt != nil && schedule.EndsAt != nil && !schedule.NextRunAt.Before(*schedule.EndsAt) {
		return nil
	}
	return schedule.NextRunAt
}

// expired treats the exclusive end boundary as authoritative before the
// scheduler has persisted the expired status.
func (schedule Schedule) expired(now time.Time) bool {
	return schedule.Status == StatusExpired || schedule.EndsAt != nil && !now.Before(*schedule.EndsAt)
}

// terminalError reports a stored state that no transition leaves, so it also
// holds for a schedule that was read without its lock.
func (schedule Schedule) terminalError() error {
	switch schedule.Status {
	case StatusCompleted:
		return ErrCompleted
	case StatusExpired:
		return ErrExpired
	default:
		return nil
	}
}

// requireChangeable rejects management of a schedule in a terminal state,
// including an end that the scheduler has not persisted yet.
func (schedule Schedule) requireChangeable(now time.Time) error {
	if err := schedule.terminalError(); err != nil {
		return err
	}
	if schedule.expired(now) {
		return ErrExpired
	}
	return nil
}

// eligible requires both the due time and any retry backoff to have passed.
// Discovery takes no locks, so only a locked row and PostgreSQL's clock decide.
func (schedule Schedule) eligible(now time.Time) bool {
	return schedule.Status == StatusActive && !schedule.expired(now) &&
		schedule.NextRunAt != nil && !schedule.NextRunAt.After(now) &&
		(schedule.RetryAt == nil || !schedule.RetryAt.After(now)) &&
		(schedule.StartsAt == nil || !schedule.StartsAt.After(now))
}

func (schedule Schedule) activated(now time.Time) bool {
	return schedule.ActivatedAt != nil && !schedule.ActivatedAt.After(now)
}

// waitingForRun reports an interval schedule whose next due time depends on
// the completion of its last run.
func (schedule Schedule) waitingForRun() bool {
	return schedule.Status == StatusActive && schedule.Type == TypeInterval && schedule.NextRunAt == nil
}

func (schedule Schedule) targets(definition workflowrun.DefinitionReference, input []byte) bool {
	return schedule.Definition == definition && bytes.Equal(schedule.Input, input)
}

func (schedule Schedule) validate() error {
	if !validName(schedule.Name) || schedule.Definition.Version < workflowrun.LatestVersion {
		return ErrInvalidRequest
	}
	if schedule.StartsAt != nil && schedule.EndsAt != nil && !schedule.EndsAt.After(*schedule.StartsAt) {
		return ErrInvalidRequest
	}
	switch schedule.Type {
	case TypeCron:
		return schedule.Cron.validate()
	case TypeInterval:
		return schedule.Interval.validate()
	case TypeOnce:
		return schedule.validateOnce()
	default:
		return ErrInvalidRequest
	}
}

// validateOnce rejects an activation window, because the run time already is
// one. Only a creation draft with an unresolved delay has no run time.
func (schedule Schedule) validateOnce() error {
	if schedule.RunAt != nil && schedule.RunAt.Year() > maxRunYear || schedule.StartsAt != nil || schedule.EndsAt != nil {
		return ErrInvalidRequest
	}
	return nil
}

func (timing CronTiming) validate() error {
	if timing.Expression == "" || timing.Timezone == "" ||
		timing.Overlap != OverlapSkip && timing.Overlap != OverlapAllow ||
		timing.Misfire != MisfireSkip && timing.Misfire != MisfireFireOnce {
		return ErrInvalidRequest
	}
	return nil
}

func (timing IntervalTiming) validate() error {
	if timing.Every < MinInterval || timing.InitialDelay < 0 ||
		timing.Every%time.Millisecond != 0 || timing.InitialDelay%time.Millisecond != 0 {
		return ErrInvalidRequest
	}
	return nil
}

// Timing carries the timing fields a request supplied. Nil means omitted.
type Timing struct {
	CronExpression *string
	Timezone       *string
	Overlap        *OverlapPolicy
	Misfire        *MisfirePolicy
	Interval       *time.Duration
	InitialDelay   *time.Duration
	RunAt          *time.Time
	// Delay is accepted only on creation, which resolves it to a run time.
	Delay *time.Duration
}

// applyTo rejects fields that belong to another schedule type.
func (timing Timing) applyTo(schedule *Schedule) error {
	hasCronFields := timing.CronExpression != nil || timing.Timezone != nil || timing.Overlap != nil || timing.Misfire != nil
	hasIntervalFields := timing.Interval != nil || timing.InitialDelay != nil
	hasOnceFields := timing.RunAt != nil || timing.Delay != nil
	if schedule.Type != TypeCron && hasCronFields || schedule.Type != TypeInterval && hasIntervalFields ||
		schedule.Type != TypeOnce && hasOnceFields {
		return ErrInvalidRequest
	}
	assign(&schedule.Cron.Expression, timing.CronExpression)
	assign(&schedule.Cron.Timezone, timing.Timezone)
	assign(&schedule.Cron.Overlap, timing.Overlap)
	assign(&schedule.Cron.Misfire, timing.Misfire)
	assign(&schedule.Interval.Every, timing.Interval)
	assign(&schedule.Interval.InitialDelay, timing.InitialDelay)
	if timing.RunAt != nil {
		schedule.RunAt = databaseTime(timing.RunAt)
	}
	return nil
}

// validateOnceCreation requires exactly one way to choose the run time.
func (timing Timing) validateOnceCreation() error {
	if (timing.RunAt == nil) == (timing.Delay == nil) {
		return ErrInvalidRequest
	}
	if timing.Delay != nil && (*timing.Delay < MinDelay || *timing.Delay%time.Millisecond != 0) {
		return ErrInvalidRequest
	}
	return nil
}

type CreateRequest struct {
	Key        string
	Name       string
	Definition workflowrun.DefinitionReference
	Input      []byte
	Type       Type
	Timing     Timing
	StartsAt   *time.Time
	EndsAt     *time.Time
}

// Boundary distinguishes clearing a window boundary from leaving it unchanged.
type Boundary struct {
	Supplied bool
	Time     *time.Time
}

// Update carries the supplied fields. Nil means omitted. The schedule type and
// workflow name are immutable.
type Update struct {
	Name       *string
	Definition *workflowrun.DefinitionReference
	Input      []byte
	Timing     Timing
	StartsAt   Boundary
	EndsAt     Boundary
}

// applyTo merges and validates configuration without changing timing state.
func (update Update) applyTo(schedule Schedule) (Schedule, error) {
	if update.Timing.Delay != nil || schedule.Type == TypeOnce && (update.StartsAt.Supplied || update.EndsAt.Supplied) {
		return Schedule{}, ErrInvalidRequest
	}
	assign(&schedule.Name, update.Name)
	if update.Definition != nil {
		if update.Definition.Name != schedule.Definition.Name {
			return Schedule{}, ErrInvalidRequest
		}
		schedule.Definition = *update.Definition
	}
	if update.Input != nil {
		schedule.Input = update.Input
	}
	if update.StartsAt.Supplied {
		schedule.StartsAt = databaseTime(update.StartsAt.Time)
	}
	if update.EndsAt.Supplied {
		schedule.EndsAt = databaseTime(update.EndsAt.Time)
	}
	if err := update.Timing.applyTo(&schedule); err != nil {
		return Schedule{}, err
	}
	return schedule, schedule.validate()
}

type Query struct {
	AfterID string
	Limit   int
}

type Page struct {
	Items       []Schedule
	NextAfterID string
}

// Creation is the durable identity and tenant quota for one create request.
type Creation struct {
	Key          string
	Fingerprint  string
	MaxPerTenant int
}

// ServiceOptions configures schedule management.
type ServiceOptions struct {
	MaxPerTenant int
}

func DefaultServiceOptions() ServiceOptions {
	return ServiceOptions{MaxPerTenant: 100}
}

func (options ServiceOptions) Validate() error {
	if options.MaxPerTenant < 1 || options.MaxPerTenant > 100_000 {
		return errors.New("tenant schedule limit must be between 1 and 100000")
	}
	return nil
}

// SchedulerOptions configures the background loops.
type SchedulerOptions struct {
	TriggerInterval    time.Duration
	TriggerBatchSize   int
	ReconcileInterval  time.Duration
	ReconcileBatchSize int
	// MisfireGrace separates ordinary polling delay from a missed occurrence.
	MisfireGrace time.Duration
}

func DefaultSchedulerOptions() SchedulerOptions {
	return SchedulerOptions{
		TriggerInterval:    time.Second,
		TriggerBatchSize:   100,
		ReconcileInterval:  time.Second,
		ReconcileBatchSize: 100,
		MisfireGrace:       time.Minute,
	}
}

func (options SchedulerOptions) Validate() error {
	for _, duration := range []time.Duration{options.TriggerInterval, options.ReconcileInterval, options.MisfireGrace} {
		if duration < time.Millisecond || duration > 24*time.Hour || duration%time.Millisecond != 0 {
			return errors.New("scheduler durations must be whole milliseconds between 1ms and 24h")
		}
	}
	if options.TriggerBatchSize < 1 || options.TriggerBatchSize > 1000 ||
		options.ReconcileBatchSize < 1 || options.ReconcileBatchSize > 1000 {
		return errors.New("scheduler batch sizes must be between 1 and 1000")
	}
	if options.MisfireGrace < 2*options.TriggerInterval {
		return errors.New("scheduler misfire grace must be at least twice the trigger poll interval")
	}
	return nil
}

func assign[T any](target *T, supplied *T) {
	if supplied != nil {
		*target = *supplied
	}
}

// databaseTime matches PostgreSQL's microsecond precision so stored and
// computed boundaries compare equal.
func databaseTime(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	return new(value.UTC().Truncate(time.Microsecond))
}

func validName(name string) bool {
	return name != "" && utf8.ValidString(name) && utf8.RuneCountInString(name) <= maxNameLength &&
		strings.TrimSpace(name) == name && !strings.ContainsFunc(name, func(character rune) bool { return !unicode.IsPrint(character) })
}
