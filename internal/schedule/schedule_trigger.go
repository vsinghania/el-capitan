package schedule

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/vsinghania/el-capitan/internal/platform/backoff"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

const (
	triggerLoopName = "trigger"
	retryBase       = time.Second
	retryCap        = 30 * time.Second

	EventExpired           = "expired"
	EventAdmissionDeferred = "admission_deferred"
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

// Trigger describes a committed decision for observers. Lag is the time from
// the intended occurrence to the decision.
type Trigger struct {
	Outcome  Outcome
	Failure  FailureCode
	RunID    string
	Lag      time.Duration
	Misfired bool
}

// triggerLoop creates runs for due schedules and expires ended ones.
type triggerLoop struct {
	dependencies SchedulerDependencies
	timetable    timetable
	options      SchedulerOptions
}

func (loop *triggerLoop) run(ctx context.Context) {
	runPolls(ctx, loop.options.TriggerInterval, loop.poll)
}

// poll expires ended schedules, then evaluates one bounded batch of due
// schedules. Each schedule has its own transaction.
func (loop *triggerLoop) poll(ctx context.Context) {
	started := time.Now()
	expiryErr := loop.expireEnded(ctx)
	due, discoveryErr := discover(ctx, loop.options.TriggerBatchSize, loop.dependencies.Repository.DiscoverDue)
	for _, key := range due {
		if ctx.Err() != nil {
			return
		}
		loop.trigger(ctx, key)
	}
	finishPoll(ctx, loop.dependencies.Observer, triggerLoopName, started, errors.Join(expiryErr, discoveryErr))
}

func (loop *triggerLoop) expireEnded(ctx context.Context) error {
	expired, err := discover(ctx, loop.options.TriggerBatchSize, loop.dependencies.Repository.ExpireEnded)
	if err != nil {
		return err
	}
	loop.dependencies.Observer.ObserveScheduleEvents(EventExpired, len(expired))
	for _, key := range expired {
		slog.InfoContext(ctx, "schedule expired", "tenant_id", key.TenantID, "schedule_id", key.ID)
	}
	return nil
}

func (loop *triggerLoop) trigger(ctx context.Context, key Key) {
	triggerCtx, cancel := context.WithTimeout(ctx, transitionTimeout)
	defer cancel()
	candidate, err := loop.dependencies.Repository.GetDue(triggerCtx, key)
	if errors.Is(err, ErrNotFound) || ctx.Err() != nil {
		return
	}
	if err != nil {
		reportFailure(ctx, loop.dependencies.Observer, key, "schedule loading failed", err)
		return
	}
	result, attempted, committed, err := loop.attemptTrigger(triggerCtx, candidate)
	switch {
	case err != nil && ctx.Err() != nil:
		return
	case errors.Is(err, tenant.ErrSuspended):
		// The occurrence stays due and records no backoff. Discovery finds it
		// again once the tenant is active.
		slog.DebugContext(ctx, "schedule trigger skipped for suspended tenant", "tenant_id", key.TenantID, "schedule_id", key.ID)
	case err != nil:
		loop.deferTrigger(ctx, attempted, err)
	case committed:
		loop.dependencies.Observer.ObserveScheduleTrigger(result)
		logTrigger(ctx, key, result)
	}
}

// attemptTrigger also returns the state it acted on. That is the locked row
// once the lock is held, because another replica may have deferred the candidate.
func (loop *triggerLoop) attemptTrigger(ctx context.Context, candidate Schedule) (Trigger, Schedule, bool, error) {
	// Resolve definitions and validate input before taking the row lock. The
	// transition discards this work if the schedule was retargeted meanwhile.
	admission, prepareErr := loop.dependencies.Runs.Prepare(ctx, tenant.TenantContext{TenantID: candidate.TenantID},
		workflowrun.PrepareRequest{Definition: candidate.Definition, Input: candidate.Input})
	var result Trigger
	attempted := candidate
	committed, err := loop.dependencies.Repository.TryTrigger(ctx, candidate.Key,
		func(ctx context.Context, tx ITransaction, current Schedule, now time.Time) (Schedule, bool, error) {
			if !current.targets(candidate.Definition, candidate.Input) {
				return current, false, nil
			}
			attempted = current
			next, evaluated, err := loop.evaluateTrigger(ctx, tx, current, now, admission, prepareErr)
			result = evaluated
			return next, evaluated.Outcome != "", err
		})
	return result, attempted, committed, err
}

// evaluateTrigger runs under the schedule's lock. The run, its dispatches and
// the advanced schedule state share the caller's transaction.
func (loop *triggerLoop) evaluateTrigger(ctx context.Context, tx ITransaction, current Schedule, now time.Time, admission workflowrun.Admission, prepareErr error) (Schedule, Trigger, error) {
	due, err := loop.timetable.decide(current, now, loop.options.MisfireGrace)
	if errors.Is(err, ErrInvalidCron) {
		return loop.pauseAfterFailure(current, now, FailureInvalidCron)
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
		return loop.pauseAfterFailure(current, now, code)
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
	if advanced.Type == TypeOnce {
		// The schedule's work ends with admission, whatever the run's outcome.
		advanced.Status = StatusCompleted
	}
	return advanced, result, nil
}

func (loop *triggerLoop) pauseAfterFailure(current Schedule, now time.Time, code FailureCode) (Schedule, Trigger, error) {
	return loop.timetable.pause(current, now, code), Trigger{Outcome: OutcomePausedByFailure, Failure: code}, nil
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
func (loop *triggerLoop) deferTrigger(ctx context.Context, attempted Schedule, cause error) {
	// A cron occurrence needs several attempts before it becomes a misfire.
	longest := min(retryCap, loop.options.MisfireGrace/2)
	delay := backoff.Delay(min(retryBase, longest).Milliseconds(), longest.Milliseconds(),
		int(min(attempted.FailureCount, 63))+1, rand.Int64N)
	deferCtx, cancel := context.WithTimeout(ctx, discoveryTimeout)
	defer cancel()
	recorded, err := loop.dependencies.Repository.DeferTrigger(deferCtx, attempted, delay)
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
		loop.dependencies.Observer.ObserveScheduleEvents(EventAdmissionDeferred, 1)
		return
	}
	reportFailure(ctx, loop.dependencies.Observer, attempted.Key, "schedule trigger failed", cause)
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
