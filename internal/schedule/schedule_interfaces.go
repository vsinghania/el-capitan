package schedule

import (
	"context"
	"time"

	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

type IService interface {
	Create(context.Context, tenant.TenantContext, CreateRequest) (Schedule, bool, error)
	Get(context.Context, tenant.TenantContext, string) (Schedule, error)
	List(context.Context, tenant.TenantContext, Query) (Page, error)
	Update(context.Context, tenant.TenantContext, string, Update) (Schedule, error)
	// Pause and Resume return the unchanged schedule when it is already in the
	// requested state. Neither affects runs that already exist.
	Pause(context.Context, tenant.TenantContext, string) (Schedule, error)
	Resume(context.Context, tenant.TenantContext, string) (Schedule, error)
	Delete(context.Context, tenant.TenantContext, string) error
}

// IRunPreparer resolves the workflow version and validates input without
// persisting a run.
type IRunPreparer interface {
	Prepare(context.Context, tenant.TenantContext, workflowrun.PrepareRequest) (workflowrun.Admission, error)
}

type ICronExpression interface {
	// Next returns the first occurrence strictly after the instant, or the zero
	// time when there is none.
	Next(time.Time) time.Time
}

type ParseCron func(expression, timezone string) (ICronExpression, error)

// ITransaction is scoped to one locked schedule. Its reads and writes commit
// or roll back with the transition that uses it.
type ITransaction interface {
	HasActiveRun(context.Context) (bool, error)
	// LastRunFinishedAt returns nil while the last run is nonterminal.
	LastRunFinishedAt(context.Context) (*time.Time, error)
	// AdmitRun returns the existing run with created=false if the occurrence
	// was already admitted.
	AdmitRun(context.Context, workflowrun.Admission) (runID string, created bool, err error)
}

// Transition evaluates a locked schedule at PostgreSQL time. The repository
// saves the result when changed is true. An error rolls back every effect.
type Transition func(ctx context.Context, tx ITransaction, current Schedule, now time.Time) (next Schedule, changed bool, err error)

type IScheduleRepository interface {
	FindCreation(context.Context, tenant.TenantContext, string) (schedule Schedule, fingerprint string, found bool, err error)
	// Create serializes on the tenant so its quota and creation key hold under
	// concurrency. A used key returns the stored schedule with created=false.
	Create(context.Context, tenant.TenantContext, Creation, func(now time.Time) (Schedule, error)) (schedule Schedule, fingerprint string, created bool, err error)
	Get(context.Context, Key) (Schedule, error)
	List(context.Context, tenant.TenantContext, Query) ([]Schedule, error)
	// Change waits for the schedule's lock.
	Change(context.Context, Key, Transition) (Schedule, error)
	Delete(context.Context, Key) error
}

// ISchedulerRepository coordinates replicas through row locks. Discovery takes
// no locks, so every candidate is evaluated again by its transition.
type ISchedulerRepository interface {
	DiscoverDue(ctx context.Context, limit int) ([]Key, error)
	// DiscoverFinished finds interval schedules whose last run is terminal.
	DiscoverFinished(ctx context.Context, limit int) ([]Key, error)
	// TryChange returns false if another transaction holds the schedule or the
	// transition changed nothing.
	TryChange(context.Context, Key, Transition) (bool, error)
	// TryTrigger is TryChange for a due occurrence. It returns
	// tenant.ErrSuspended without evaluating the transition unless the tenant is
	// active, and the tenant stays active until the transition commits.
	TryTrigger(context.Context, Key, Transition) (bool, error)
	// GetDue returns ErrNotFound once a discovered schedule is no longer due,
	// so a stale candidate costs no preparation.
	GetDue(context.Context, Key) (Schedule, error)
	ExpireEnded(ctx context.Context, limit int) ([]Key, error)
	// DeferTrigger records backoff for a failed attempt on the attempted state.
	// It returns false if a later transition or another failure superseded it.
	DeferTrigger(ctx context.Context, attempted Schedule, delay time.Duration) (bool, error)
	CountActive(context.Context) (int, error)
}

type IObserver interface {
	ObserveScheduleTrigger(Trigger)
	ObserveScheduleFailure(category string)
	ObserveScheduleEvents(event string, count int)
	ObserveSchedulePoll(loop string, duration time.Duration, failed bool)
	ObserveActiveSchedules(count int)
}
