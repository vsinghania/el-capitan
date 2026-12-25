package schedule

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/vsinghania/el-capitan/internal/platform/backoff"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

const (
	discoveryTimeout  = 5 * time.Second
	transitionTimeout = 10 * time.Second
	retryBase         = time.Second
	retryCap          = 30 * time.Second

	triggerLoop        = "trigger"
	reconciliationLoop = "reconciliation"
)

// Outcome classifies a committed trigger decision. Each value counts one
// decision, even when it covers several coalesced occurrences.
type Outcome string

const (
	OutcomeCreated         Outcome = "run_created"
	OutcomeDuplicate       Outcome = "duplicate_occurrence"
	OutcomeOverlapSkipped  Outcome = "overlap_skipped"
	OutcomeMisfireSkipped  Outcome = "misfire_skipped"
	OutcomePausedByFailure Outcome = "paused_by_failure"
)

const (
	EventExpired           = "expired"
	EventIntervalCompleted = "interval_restarted"
	EventAdmissionDeferred = "admission_deferred"
)

// Trigger describes a committed decision for observers. Lag is the time from
// the intended occurrence to the decision.
type Trigger struct {
	Outcome  Outcome
	Failure  FailureCode
	RunID    string
	Lag      time.Duration
	Misfired bool
}

type SchedulerDependencies struct {
	Repository ISchedulerRepository
	Runs       IRunPreparer
	ParseCron  ParseCron
	Observer   IObserver
}

// Scheduler creates due runs and restarts interval delays after completion.
// Replicas share work through PostgreSQL and hold no schedule state in memory.
type Scheduler struct {
	dependencies SchedulerDependencies
	timetable    timetable
	options      SchedulerOptions
}

func NewScheduler(dependencies SchedulerDependencies, options SchedulerOptions) (*Scheduler, error) {
	if dependencies.Repository == nil || dependencies.Runs == nil || dependencies.ParseCron == nil || dependencies.Observer == nil {
		return nil, errors.New("scheduler requires persistence, a run preparer, a cron parser and telemetry")
	}
	if err := options.Validate(); err != nil {
		return nil, err
	}
	return &Scheduler{
		dependencies: dependencies,
		timetable:    timetable{parseCron: dependencies.ParseCron},
		options:      options,
	}, nil
}

// Run owns both polling loops and waits for them to stop on cancellation. An
// interrupted transition rolls back and stays due for another replica.
func (scheduler *Scheduler) Run(ctx context.Context) {
	var loops sync.WaitGroup
	loops.Go(func() { poll(ctx, scheduler.options.TriggerInterval, scheduler.PollTriggers) })
	loops.Go(func() { poll(ctx, scheduler.options.ReconcileInterval, scheduler.PollReconciliation) })
	loops.Wait()
	slog.InfoContext(ctx, "scheduler stopped")
}

func poll(ctx context.Context, interval time.Duration, operation func(context.Context)) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			operation(ctx)
			timer.Reset(interval)
		}
	}
}

// PollTriggers expires ended schedules, then evaluates one bounded batch of
// due schedules. Each schedule has its own transaction.
func (scheduler *Scheduler) PollTriggers(ctx context.Context) {
	started := time.Now()
	expiryErr := scheduler.expireEnded(ctx)
	due, discoveryErr := discover(ctx, scheduler.options.TriggerBatchSize, scheduler.dependencies.Repository.DiscoverDue)
	for _, key := range due {
		if ctx.Err() != nil {
			return
		}
		scheduler.trigger(ctx, key)
	}
	scheduler.finishPoll(ctx, triggerLoop, started, errors.Join(expiryErr, discoveryErr))
}

// PollReconciliation restarts the delay of interval schedules whose last run
// reached a terminal state.
func (scheduler *Scheduler) PollReconciliation(ctx context.Context) {
	started := time.Now()
	finished, discoveryErr := discover(ctx, scheduler.options.ReconcileBatchSize, scheduler.dependencies.Repository.DiscoverFinished)
	for _, key := range finished {
		if ctx.Err() != nil {
			return
		}
		scheduler.reconcile(ctx, key)
	}
	countErr := scheduler.sampleActive(ctx)
	scheduler.finishPoll(ctx, reconciliationLoop, started, errors.Join(discoveryErr, countErr))
}

func (scheduler *Scheduler) finishPoll(ctx context.Context, loop string, started time.Time, err error) {
	if ctx.Err() != nil {
		return
	}
	scheduler.dependencies.Observer.ObserveSchedulePoll(loop, time.Since(started), err != nil)
	if err != nil {
		slog.WarnContext(ctx, "scheduler poll failed", "loop", loop, "error", failureCategory(err))
	}
}

func discover(ctx context.Context, limit int, query func(context.Context, int) ([]Key, error)) ([]Key, error) {
	queryCtx, cancel := context.WithTimeout(ctx, discoveryTimeout)
	defer cancel()
	return query(queryCtx, limit)
}

func (scheduler *Scheduler) expireEnded(ctx context.Context) error {
	expired, err := discover(ctx, scheduler.options.TriggerBatchSize, scheduler.dependencies.Repository.ExpireEnded)
	if err != nil {
		return err
	}
	scheduler.dependencies.Observer.ObserveScheduleEvents(EventExpired, len(expired))
	for _, key := range expired {
		slog.InfoContext(ctx, "schedule expired", "tenant_id", key.TenantID, "schedule_id", key.ID)
	}
	return nil
}

func (scheduler *Scheduler) sampleActive(ctx context.Context) error {
	countCtx, cancel := context.WithTimeout(ctx, discoveryTimeout)
	defer cancel()
	count, err := scheduler.dependencies.Repository.CountActive(countCtx)
	if err == nil {
		scheduler.dependencies.Observer.ObserveActiveSchedules(count)
	}
	return err
}

func (scheduler *Scheduler) trigger(ctx context.Context, key Key) {
	triggerCtx, cancel := context.WithTimeout(ctx, transitionTimeout)
	defer cancel()
	candidate, err := scheduler.dependencies.Repository.GetDue(triggerCtx, key)
	if errors.Is(err, ErrNotFound) || ctx.Err() != nil {
		return
	}
	if err != nil {
		scheduler.reportFailure(ctx, key, "schedule loading failed", err)
		return
	}
	result, attempted, committed, err := scheduler.attemptTrigger(triggerCtx, candidate)
	switch {
	case err != nil && ctx.Err() != nil:
		return
	case err != nil:
		scheduler.deferTrigger(ctx, attempted, err)
	case committed:
		scheduler.dependencies.Observer.ObserveScheduleTrigger(result)
		logTrigger(ctx, key, result)
	}
}

// attemptTrigger also returns the state it acted on. That is the locked row
// once the lock is held, because another replica may have deferred the candidate.
func (scheduler *Scheduler) attemptTrigger(ctx context.Context, candidate Schedule) (Trigger, Schedule, bool, error) {
	// Resolve definitions and validate input before taking the row lock. The
	// transition discards this work if the schedule was retargeted meanwhile.
	admission, prepareErr := scheduler.dependencies.Runs.Prepare(ctx, tenant.TenantContext{TenantID: candidate.TenantID},
		workflowrun.PrepareRequest{Definition: candidate.Definition, Input: candidate.Input})
	var result Trigger
	attempted := candidate
	committed, err := scheduler.dependencies.Repository.TryChange(ctx, candidate.Key,
		func(ctx context.Context, tx ITransaction, current Schedule, now time.Time) (Schedule, bool, error) {
			if !current.targets(candidate.Definition, candidate.Input) {
				return current, false, nil
			}
			attempted = current
			next, evaluated, err := scheduler.evaluateTrigger(ctx, tx, current, now, admission, prepareErr)
			result = evaluated
			return next, evaluated.Outcome != "", err
		})
	return result, attempted, committed, err
}

// evaluateTrigger runs under the schedule's lock. The run, its dispatches and
// the advanced schedule state share the caller's transaction.
func (scheduler *Scheduler) evaluateTrigger(ctx context.Context, tx ITransaction, current Schedule, now time.Time, admission workflowrun.Admission, prepareErr error) (Schedule, Trigger, error) {
	due, err := scheduler.timetable.decide(current, now, scheduler.options.MisfireGrace)
	if errors.Is(err, ErrInvalidCron) {
		return scheduler.pauseAfterFailure(current, now, FailureInvalidCron)
	}
	if err != nil || due.action == actionNone {
		return current, Trigger{}, err
	}
	result := Trigger{Lag: now.Sub(due.scheduledAt), Misfired: due.misfired}
	advanced := current
	advanced.NextRunAt = due.next
	if due.action == actionSkipMisfire {
		result.Outcome = OutcomeMisfireSkipped
		return advanced, result, nil
	}
	if current.Type == TypeCron && current.Cron.Overlap == OverlapSkip {
		active, err := tx.HasActiveRun(ctx)
		if err != nil {
			return current, Trigger{}, err
		}
		if active {
			result.Outcome = OutcomeOverlapSkipped
			return advanced, result, nil
		}
	}
	if code, permanent := permanentFailure(prepareErr); permanent {
		return scheduler.pauseAfterFailure(current, now, code)
	}
	if prepareErr != nil {
		return current, Trigger{}, prepareErr
	}

	admission.Run.Schedule = &workflowrun.ScheduleOrigin{ScheduleID: current.ID, ScheduledAt: due.scheduledAt}
	runID, created, err := tx.AdmitRun(ctx, admission)
	if err != nil {
		return current, Trigger{}, err
	}
	result.RunID, result.Outcome = runID, OutcomeDuplicate
	if created {
		result.Outcome = OutcomeCreated
	}
	advanced.LastRunID = runID
	return advanced, result, nil
}

func (scheduler *Scheduler) pauseAfterFailure(current Schedule, now time.Time, code FailureCode) (Schedule, Trigger, error) {
	return scheduler.timetable.pause(current, now, code), Trigger{Outcome: OutcomePausedByFailure, Failure: code}, nil
}

// permanentFailure recognizes configuration that retrying cannot repair.
func permanentFailure(err error) (FailureCode, bool) {
	switch {
	case errors.Is(err, workflowrun.ErrInvalidInput), errors.Is(err, workflowrun.ErrTooLarge):
		return FailureInvalidInput, true
	case errors.Is(err, workflowdefinition.ErrNotFound), errors.Is(err, taskdefinition.ErrNotFound):
		return FailureWorkflowNotFound, true
	case errors.Is(err, taskpolicy.ErrInvalidPolicy):
		return FailureInvalidPolicy, true
	default:
		return "", false
	}
}

// deferTrigger keeps the due time and moves the schedule behind healthy ones.
// A failure superseded by newer state is neither recorded nor reported.
func (scheduler *Scheduler) deferTrigger(ctx context.Context, attempted Schedule, cause error) {
	// A cron occurrence needs several attempts before it becomes a misfire.
	longest := min(retryCap, scheduler.options.MisfireGrace/2)
	delay := backoff.Delay(min(retryBase, longest).Milliseconds(), longest.Milliseconds(),
		int(min(attempted.FailureCount, 63))+1, rand.Int64N)
	deferCtx, cancel := context.WithTimeout(ctx, discoveryTimeout)
	defer cancel()
	recorded, err := scheduler.dependencies.Repository.DeferTrigger(deferCtx, attempted, delay)
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		slog.WarnContext(ctx, "schedule retry recording failed", "tenant_id", attempted.TenantID, "schedule_id", attempted.ID,
			"error", failureCategory(err))
	} else if !recorded {
		return
	}
	if errors.Is(cause, workflowrun.ErrAdmissionLimited) {
		scheduler.dependencies.Observer.ObserveScheduleEvents(EventAdmissionDeferred, 1)
		return
	}
	scheduler.reportFailure(ctx, attempted.Key, "schedule trigger failed", cause)
}

func (scheduler *Scheduler) reconcile(ctx context.Context, key Key) {
	transitionCtx, cancel := context.WithTimeout(ctx, transitionTimeout)
	defer cancel()
	changed, err := scheduler.dependencies.Repository.TryChange(transitionCtx, key, scheduler.restartInterval)
	switch {
	case err != nil && ctx.Err() == nil:
		scheduler.reportFailure(ctx, key, "schedule reconciliation failed", err)
	case changed:
		scheduler.dependencies.Observer.ObserveScheduleEvents(EventIntervalCompleted, 1)
	}
}

func (scheduler *Scheduler) restartInterval(ctx context.Context, tx ITransaction, current Schedule, _ time.Time) (Schedule, bool, error) {
	if !current.waitingForRun() {
		return current, false, nil
	}
	finishedAt, err := tx.LastRunFinishedAt(ctx)
	if err != nil || finishedAt == nil {
		return current, false, err
	}
	return scheduler.timetable.startInterval(current, *finishedAt), true, nil
}

func (scheduler *Scheduler) reportFailure(ctx context.Context, key Key, message string, err error) {
	category := failureCategory(err)
	scheduler.dependencies.Observer.ObserveScheduleFailure(category)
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

func logTrigger(ctx context.Context, key Key, result Trigger) {
	fields := []any{
		"tenant_id", key.TenantID, "schedule_id", key.ID, "outcome", result.Outcome, "lag_ms", result.Lag.Milliseconds(),
	}
	if result.RunID != "" {
		fields = append(fields, "workflow_run_id", result.RunID)
	}
	if result.Outcome == OutcomePausedByFailure {
		slog.WarnContext(ctx, "schedule paused after permanent failure", append(fields, "error", result.Failure)...)
		return
	}
	slog.InfoContext(ctx, "schedule occurrence evaluated", fields...)
}
