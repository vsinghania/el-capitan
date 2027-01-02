package schedule

import (
	"fmt"
	"time"
)

type action int

const (
	actionNone action = iota
	actionFire
	actionSkipMisfire
)

// decision is the outcome of evaluating one due time. Next is nil when an
// interval schedule must wait for the run it creates, and for a one-time
// schedule, which has no other occurrence.
type decision struct {
	action      action
	scheduledAt time.Time
	next        *time.Time
	misfired    bool
}

// timetable computes schedule state from an authoritative current time. It
// performs no I/O, so every transition can run under the schedule's row lock.
type timetable struct {
	parseCron ParseCron
}

// scheduleOnce fixes the run time of a new one-time schedule. A delay is
// resolved here only, so a later replay or edit never moves it.
func (table timetable) scheduleOnce(draft Schedule, delay *time.Duration, now time.Time) (Schedule, error) {
	if delay != nil {
		draft.RunAt = new(now.Add(*delay))
	}
	if err := draft.validate(); err != nil {
		return Schedule{}, err
	}
	if !draft.RunAt.After(now) {
		return Schedule{}, ErrInvalidRequest
	}
	return table.activate(draft, now)
}

// activate starts a new schedule, resumes a cron or one-time schedule, or gives
// an interval schedule the first activation it never reached. A one-time
// schedule keeps its run time, so one that is overdue fires on the next poll.
func (table timetable) activate(schedule Schedule, now time.Time) (Schedule, error) {
	schedule.Status = StatusActive
	schedule.LastError = ""
	switch schedule.Type {
	case TypeCron:
		return table.scheduleUpcoming(schedule, now)
	case TypeInterval:
		schedule.ActivatedAt = new(notBefore(now, schedule.StartsAt))
		schedule.NextRunAt = new(schedule.ActivatedAt.Add(schedule.Interval.InitialDelay))
		return schedule, nil
	case TypeOnce:
		schedule.NextRunAt = new(*schedule.RunAt)
		return schedule, nil
	default:
		return Schedule{}, ErrInvalidRequest
	}
}

// resume restarts an activated interval from now, or keeps waiting for a run
// that is still in flight. Time spent paused is never treated as a misfire.
func (table timetable) resume(schedule Schedule, now time.Time, lastRunActive bool) (Schedule, error) {
	if schedule.Type != TypeInterval || schedule.ActivatedAt == nil {
		return table.activate(schedule, now)
	}
	schedule.Status = StatusActive
	schedule.LastError = ""
	schedule.NextRunAt = nil
	if !lastRunActive {
		schedule.NextRunAt = new(notBefore(now.Add(schedule.Interval.Every), schedule.StartsAt))
	}
	return schedule, nil
}

func (table timetable) pause(schedule Schedule, now time.Time, failure FailureCode) Schedule {
	schedule.Status = StatusPaused
	schedule.LastError = failure
	schedule.NextRunAt = nil
	if !schedule.activated(now) {
		schedule.ActivatedAt = nil
	}
	return schedule
}

// revise recomputes the due time that a configuration change invalidates.
// lastFinishedAt is the terminal time of a run that an interval schedule still
// waits for, or nil if that run is nonterminal or the interval is unchanged.
func (table timetable) revise(before, after Schedule, now time.Time, lastFinishedAt *time.Time) (Schedule, error) {
	if after.EndsAt != nil && !after.EndsAt.After(now) {
		return Schedule{}, ErrInvalidRequest
	}
	if before.activated(now) && before.Interval.InitialDelay != after.Interval.InitialDelay {
		return Schedule{}, ErrActivated
	}
	if after.Type == TypeCron {
		return table.reviseCron(before, after, now)
	}
	if after.Type == TypeOnce {
		return reviseOnce(before, after, now)
	}
	if after.Status != StatusActive {
		return after, nil
	}
	return table.reviseInterval(before, after, now, lastFinishedAt)
}

// reviseCron rejects an unusable expression in every state. A paused schedule
// keeps no due time, so resume computes the next occurrence.
func (table timetable) reviseCron(before, after Schedule, now time.Time) (Schedule, error) {
	if before.Cron.Expression == after.Cron.Expression && before.Cron.Timezone == after.Cron.Timezone &&
		sameTime(before.StartsAt, after.StartsAt) {
		return after, nil
	}
	upcoming, err := table.scheduleUpcoming(after, now)
	if err != nil {
		return Schedule{}, err
	}
	if after.Status != StatusActive {
		return after, nil
	}
	return upcoming, nil
}

// reviseOnce accepts only a future time when the time changes. Any other change
// keeps the intended time, even when it is overdue.
func reviseOnce(before, after Schedule, now time.Time) (Schedule, error) {
	if !sameTime(before.RunAt, after.RunAt) && !after.RunAt.After(now) {
		return Schedule{}, ErrInvalidRequest
	}
	if after.Status == StatusActive {
		after.NextRunAt = new(*after.RunAt)
	}
	return after, nil
}

func (table timetable) reviseInterval(before, after Schedule, now time.Time, lastFinishedAt *time.Time) (Schedule, error) {
	if !before.activated(now) {
		return table.activate(after, now)
	}
	if after.waitingForRun() {
		if lastFinishedAt == nil || !changesAwaitedInterval(before, after) {
			return after, nil
		}
		// Reconciliation has not observed this completion. The new interval
		// starts at the update, or at a completion that raced past it.
		return table.startInterval(after, notBefore(now, lastFinishedAt)), nil
	}
	next := *after.NextRunAt
	restarted := now.Add(after.Interval.Every)
	initialDue := before.ActivatedAt.Add(before.Interval.InitialDelay)
	if before.LastRunID != "" || !next.Equal(initialDue) {
		// The initial run is no longer pending, so the interval governs.
		if before.Interval.Every != after.Interval.Every {
			next = restarted
		} else if !sameTime(before.StartsAt, after.StartsAt) && restarted.Before(next) {
			// Moving the start earlier releases a due time it had held back.
			next = restarted
		}
	}
	after.NextRunAt = new(notBefore(next, after.StartsAt))
	return after, nil
}

// changesAwaitedInterval reports an update whose timing depends on whether the
// last run has finished. A missing due time does not answer that by itself.
func changesAwaitedInterval(before, after Schedule) bool {
	return before.waitingForRun() && before.Interval.Every != after.Interval.Every
}

// startInterval measures the fixed delay from an instant. A completed run
// supplies its persisted terminal time, however late it is observed.
func (table timetable) startInterval(schedule Schedule, from time.Time) Schedule {
	schedule.NextRunAt = new(notBefore(from.Add(schedule.Interval.Every), schedule.StartsAt))
	return schedule
}

// decide evaluates the due time once. An occurrence is timely while its lag is
// at most misfireGrace. Later occurrences that are already due coalesce
// into the most recent one, so an outage never produces a backlog. Only cron
// occurrences can misfire. The others fire however late they are.
func (table timetable) decide(schedule Schedule, now time.Time, misfireGrace time.Duration) (decision, error) {
	if !schedule.eligible(now) {
		return decision{}, nil
	}
	due := *schedule.NextRunAt
	if schedule.Type != TypeCron {
		return decision{action: actionFire, scheduledAt: due}, nil
	}
	expression, err := table.expression(schedule)
	if err != nil {
		return decision{}, err
	}
	next := expression.Next(now)
	if next.IsZero() {
		return decision{}, ErrInvalidCron
	}
	misfired := now.Sub(due) > misfireGrace
	if misfired && schedule.Cron.Misfire == MisfireSkip {
		return decision{action: actionSkipMisfire, scheduledAt: due, next: &next, misfired: true}, nil
	}
	return decision{
		action: actionFire, scheduledAt: latestOccurrence(expression, due, now), next: &next, misfired: misfired,
	}, nil
}

func (table timetable) scheduleUpcoming(schedule Schedule, now time.Time) (Schedule, error) {
	expression, err := table.expression(schedule)
	if err != nil {
		return Schedule{}, err
	}
	after := now
	if schedule.StartsAt != nil && schedule.StartsAt.After(now) {
		// Occurrences are strictly later than their argument and the start is inclusive.
		after = schedule.StartsAt.Add(-time.Nanosecond)
	}
	next := expression.Next(after)
	if next.IsZero() {
		return Schedule{}, ErrInvalidCron
	}
	schedule.NextRunAt = &next
	return schedule, nil
}

func (table timetable) expression(schedule Schedule) (ICronExpression, error) {
	expression, err := table.parseCron(schedule.Cron.Expression, schedule.Cron.Timezone)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidCron, err)
	}
	return expression, nil
}

// latestOccurrence finds the last occurrence in [due, now]. Doubling the
// lookback avoids walking every occurrence missed during a long outage.
func latestOccurrence(expression ICronExpression, due, now time.Time) time.Time {
	latest := due
	for lookback := time.Minute; now.Add(-lookback).After(due); lookback *= 2 {
		if first := expression.Next(now.Add(-lookback)); !first.IsZero() && !first.After(now) {
			latest = first
			break
		}
	}
	for next := expression.Next(latest); !next.IsZero() && !next.After(now); next = expression.Next(latest) {
		latest = next
	}
	return latest
}

func notBefore(value time.Time, boundary *time.Time) time.Time {
	if boundary != nil && boundary.After(value) {
		return *boundary
	}
	return value
}

func sameTime(first, second *time.Time) bool {
	if first == nil || second == nil {
		return first == second
	}
	return first.Equal(*second)
}
