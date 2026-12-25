package schedule

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

const (
	discoveryTimeout  = 5 * time.Second
	transitionTimeout = 10 * time.Second
)

type SchedulerDependencies struct {
	Repository ISchedulerRepository
	Runs       IRunPreparer
	ParseCron  ParseCron
	Observer   IObserver
}

// Scheduler owns the trigger and reconciliation loops. Replicas share work
// through PostgreSQL and hold no schedule state in memory.
type Scheduler struct {
	triggers       *triggerLoop
	reconciliation *reconciliationLoop
}

func NewScheduler(dependencies SchedulerDependencies, options SchedulerOptions) (*Scheduler, error) {
	if dependencies.Repository == nil || dependencies.Runs == nil || dependencies.ParseCron == nil || dependencies.Observer == nil {
		return nil, errors.New("scheduler requires persistence, a run preparer, a cron parser and telemetry")
	}
	if err := options.Validate(); err != nil {
		return nil, err
	}
	timing := timetable{parseCron: dependencies.ParseCron}
	return &Scheduler{
		triggers:       &triggerLoop{dependencies: dependencies, timetable: timing, options: options},
		reconciliation: &reconciliationLoop{dependencies: dependencies, timetable: timing, options: options},
	}, nil
}

// Run starts both loops under ctx and waits for them to exit on cancellation.
// An interrupted transition rolls back and stays due for another replica.
func (scheduler *Scheduler) Run(ctx context.Context) {
	var loops sync.WaitGroup
	loops.Go(func() { scheduler.triggers.run(ctx) })
	loops.Go(func() { scheduler.reconciliation.run(ctx) })
	loops.Wait()
	slog.InfoContext(ctx, "scheduler stopped")
}

// PollTriggers runs one pass of the trigger loop.
func (scheduler *Scheduler) PollTriggers(ctx context.Context) {
	scheduler.triggers.poll(ctx)
}

// PollReconciliation runs one pass of the reconciliation loop.
func (scheduler *Scheduler) PollReconciliation(ctx context.Context) {
	scheduler.reconciliation.poll(ctx)
}

// runPolls polls immediately, then waits the interval after each pass.
func runPolls(ctx context.Context, interval time.Duration, poll func(context.Context)) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			poll(ctx)
			timer.Reset(interval)
		}
	}
}

func discover(ctx context.Context, limit int, query func(context.Context, int) ([]Key, error)) ([]Key, error) {
	queryCtx, cancel := context.WithTimeout(ctx, discoveryTimeout)
	defer cancel()
	return query(queryCtx, limit)
}

func finishPoll(ctx context.Context, observer IObserver, loop string, started time.Time, err error) {
	if ctx.Err() != nil {
		return
	}
	observer.ObserveSchedulePoll(loop, time.Since(started), err != nil)
	if err != nil {
		slog.WarnContext(ctx, "scheduler poll failed", "loop", loop, "error", failureCategory(err))
	}
}

func reportFailure(ctx context.Context, observer IObserver, key Key, message string, err error) {
	category := failureCategory(err)
	observer.ObserveScheduleFailure(category)
	slog.WarnContext(ctx, message, "tenant_id", key.TenantID, "schedule_id", key.ID, "error", category)
}

func failureCategory(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "operation_timeout"
	case errors.Is(err, ErrUnavailable), errors.Is(err, workflowrun.ErrUnavailable),
		errors.Is(err, workflowdefinition.ErrUnavailable), errors.Is(err, taskdefinition.ErrUnavailable):
		return "storage_unavailable"
	default:
		return "internal_error"
	}
}
