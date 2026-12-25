package schedule

import (
	"context"
	"errors"
	"time"
)

const (
	reconciliationLoopName = "reconciliation"

	EventIntervalCompleted = "interval_restarted"
)

// reconciliationLoop restarts interval delays after completion and samples the
// number of active schedules.
type reconciliationLoop struct {
	dependencies SchedulerDependencies
	timetable    timetable
	options      SchedulerOptions
}

func (loop *reconciliationLoop) run(ctx context.Context) {
	runPolls(ctx, loop.options.ReconcileInterval, loop.poll)
}

// poll restarts the delay of interval schedules whose last run reached a
// terminal state.
func (loop *reconciliationLoop) poll(ctx context.Context) {
	started := time.Now()
	finished, discoveryErr := discover(ctx, loop.options.ReconcileBatchSize, loop.dependencies.Repository.DiscoverFinished)
	for _, key := range finished {
		if ctx.Err() != nil {
			return
		}
		loop.reconcile(ctx, key)
	}
	countErr := loop.sampleActive(ctx)
	finishPoll(ctx, loop.dependencies.Observer, reconciliationLoopName, started, errors.Join(discoveryErr, countErr))
}

func (loop *reconciliationLoop) sampleActive(ctx context.Context) error {
	countCtx, cancel := context.WithTimeout(ctx, discoveryTimeout)
	defer cancel()
	count, err := loop.dependencies.Repository.CountActive(countCtx)
	if err == nil {
		loop.dependencies.Observer.ObserveActiveSchedules(count)
	}
	return err
}

func (loop *reconciliationLoop) reconcile(ctx context.Context, key Key) {
	transitionCtx, cancel := context.WithTimeout(ctx, transitionTimeout)
	defer cancel()
	changed, err := loop.dependencies.Repository.TryChange(transitionCtx, key, loop.restartInterval)
	switch {
	case err != nil && ctx.Err() == nil:
		reportFailure(ctx, loop.dependencies.Observer, key, "schedule reconciliation failed", err)
	case changed:
		loop.dependencies.Observer.ObserveScheduleEvents(EventIntervalCompleted, 1)
	}
}

func (loop *reconciliationLoop) restartInterval(ctx context.Context, tx ITransaction, current Schedule, _ time.Time) (Schedule, bool, error) {
	if !current.waitingForRun() {
		return current, false, nil
	}
	finishedAt, err := tx.LastRunFinishedAt(ctx)
	if err != nil || finishedAt == nil {
		return current, false, err
	}
	return loop.timetable.startInterval(current, *finishedAt), true, nil
}
