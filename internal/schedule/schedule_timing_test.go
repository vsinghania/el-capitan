package schedule

import (
	"errors"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/platform/cronexpr"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

const testMisfireGrace = time.Minute

var base = time.Date(2026, time.March, 2, 10, 0, 30, 0, time.UTC)

func parseTestCron(expression, timezone string) (ICronExpression, error) {
	return cronexpr.Parse(expression, timezone)
}

func testTimetable() timetable {
	return timetable{parseCron: parseTestCron}
}

func cronSchedule(expression string) Schedule {
	return Schedule{
		Name:       "cron",
		Definition: workflowrun.DefinitionReference{Name: "flow"},
		Input:      []byte("{}"),
		Type:       TypeCron,
		Status:     StatusActive,
		Cron:       CronTiming{Expression: expression, Timezone: DefaultTimezone, Overlap: OverlapSkip, Misfire: MisfireSkip},
	}
}

func intervalSchedule(every, initialDelay time.Duration) Schedule {
	return Schedule{
		Name:       "interval",
		Definition: workflowrun.DefinitionReference{Name: "flow"},
		Input:      []byte("{}"),
		Type:       TypeInterval,
		Status:     StatusActive,
		Interval:   IntervalTiming{Every: every, InitialDelay: initialDelay},
	}
}

func mustSchedule(t *testing.T) func(Schedule, error) Schedule {
	return func(item Schedule, err error) Schedule {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return item
	}
}

func assertNext(t *testing.T, item Schedule, want time.Time) {
	t.Helper()
	if item.NextRunAt == nil || !item.NextRunAt.Equal(want) {
		t.Fatalf("next run at %v, want %v", item.NextRunAt, want)
	}
}

func TestCronActivationHonorsWindowAndTimezone(t *testing.T) {
	table := testTimetable()
	item := cronSchedule("0 * * * *")
	assertNext(t, mustSchedule(t)(table.activate(item, base)), base.Truncate(time.Hour).Add(time.Hour))

	// The start is inclusive, including when it is itself an occurrence.
	item.StartsAt = new(time.Date(2026, time.March, 3, 12, 0, 0, 0, time.UTC))
	assertNext(t, mustSchedule(t)(table.activate(item, base)), *item.StartsAt)
	item.StartsAt = new(item.StartsAt.Add(time.Microsecond))
	assertNext(t, mustSchedule(t)(table.activate(item, base)), time.Date(2026, time.March, 3, 13, 0, 0, 0, time.UTC))

	item = cronSchedule("0 9 * * *")
	item.Cron.Timezone = "Asia/Kolkata"
	assertNext(t, mustSchedule(t)(table.activate(item, base)), time.Date(2026, time.March, 3, 3, 30, 0, 0, time.UTC))

	if _, err := table.activate(cronSchedule("0 0 30 2 *"), base); !errors.Is(err, ErrInvalidCron) {
		t.Fatalf("unsatisfiable cron: %v", err)
	}
}

func TestCronDecisionAppliesGraceAndMisfirePolicy(t *testing.T) {
	due := time.Date(2026, time.March, 2, 10, 0, 0, 0, time.UTC)
	tests := []struct {
		name       string
		expression string
		misfire    MisfirePolicy
		lag        time.Duration
		action     action
		scheduled  time.Time
		next       time.Time
		misfired   bool
	}{
		{"early", "0 * * * *", MisfireSkip, -time.Microsecond, actionNone, time.Time{}, time.Time{}, false},
		{"on time", "0 * * * *", MisfireSkip, 0, actionFire, due, due.Add(time.Hour), false},
		{"grace boundary is timely", "0 * * * *", MisfireSkip, time.Minute, actionFire, due, due.Add(time.Hour), false},
		{"just past grace", "0 * * * *", MisfireSkip, time.Minute + time.Microsecond, actionSkipMisfire, due, due.Add(time.Hour), true},
		{"skip long outage", "*/5 * * * *", MisfireSkip, 26 * time.Hour, actionSkipMisfire, due, due.Add(26*time.Hour + 5*time.Minute), true},
		{"fire most recent once", "*/5 * * * *", MisfireFireOnce, 26*time.Hour + 7*time.Minute, actionFire,
			due.Add(26*time.Hour + 5*time.Minute), due.Add(26*time.Hour + 10*time.Minute), true},
		{"fire single missed occurrence", "0 10 * * *", MisfireFireOnce, 3 * time.Hour, actionFire, due, due.Add(24 * time.Hour), true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			item := cronSchedule(test.expression)
			item.Cron.Misfire = test.misfire
			item.NextRunAt = &due
			got, err := testTimetable().decide(item, due.Add(test.lag), testMisfireGrace)
			if err != nil || got.action != test.action || !got.scheduledAt.Equal(test.scheduled) || got.misfired != test.misfired {
				t.Fatalf("decision: %+v, %v", got, err)
			}
			if test.action == actionNone {
				return
			}
			if got.next == nil || !got.next.Equal(test.next) {
				t.Fatalf("next %v, want %v", got.next, test.next)
			}
		})
	}
}

func TestLatestOccurrenceMatchesExhaustiveWalk(t *testing.T) {
	for _, expression := range []string{"* * * * *", "*/7 3-5 * * *", "0 0 1 1 *", "30 1 * * 1", "* * 1 3 *", "15 2 29 2 *"} {
		parsed, err := parseTestCron(expression, "America/New_York")
		if err != nil {
			t.Fatal(err)
		}
		due := parsed.Next(base)
		for _, outage := range []time.Duration{0, time.Minute, 90 * time.Minute, 50 * time.Hour, 40 * 24 * time.Hour} {
			now := due.Add(outage)
			want := due
			for next := parsed.Next(due); !next.IsZero() && !next.After(now); next = parsed.Next(next) {
				want = next
			}
			if got := latestOccurrence(parsed, due, now); !got.Equal(want) {
				t.Errorf("%q after %v: got %v, want %v", expression, outage, got, want)
			}
		}
	}
}

func TestDecisionsRespectStatusAndWindow(t *testing.T) {
	due := base.Add(-time.Second)
	tests := []struct {
		name   string
		change func(*Schedule)
		want   action
	}{
		{"active", func(*Schedule) {}, actionFire},
		{"paused", func(item *Schedule) { item.Status = StatusPaused }, actionNone},
		{"expired", func(item *Schedule) { item.Status = StatusExpired }, actionNone},
		{"waiting", func(item *Schedule) { item.NextRunAt = nil }, actionNone},
		{"end is exclusive", func(item *Schedule) { item.EndsAt = new(base) }, actionNone},
		{"before end", func(item *Schedule) { item.EndsAt = new(base.Add(time.Microsecond)) }, actionFire},
		{"start is inclusive", func(item *Schedule) { item.StartsAt = new(base) }, actionFire},
		{"before start", func(item *Schedule) { item.StartsAt = new(base.Add(time.Microsecond)) }, actionNone},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			item := intervalSchedule(time.Minute, 0)
			item.NextRunAt = &due
			test.change(&item)
			if got, err := testTimetable().decide(item, base, testMisfireGrace); err != nil || got.action != test.want {
				t.Fatalf("decision: %+v, %v", got, err)
			}
		})
	}
}

func TestDecisionsWaitForRetryBackoff(t *testing.T) {
	table := testTimetable()
	interval := mustSchedule(t)(table.activate(intervalSchedule(time.Hour, 0), base))
	cron := cronSchedule("0 * * * *")
	cron.NextRunAt = new(base.Truncate(time.Hour))
	for _, item := range []Schedule{interval, cron} {
		item.RetryAt, item.FailureCount = new(base.Add(5*time.Second)), 2
		if early, err := table.decide(item, item.RetryAt.Add(-time.Microsecond), testMisfireGrace); err != nil || early.action != actionNone {
			t.Fatalf("%s decision during backoff: %+v, %v", item.Type, early, err)
		}
		due, err := table.decide(item, *item.RetryAt, testMisfireGrace)
		if err != nil || due.action != actionFire || !due.scheduledAt.Equal(*item.NextRunAt) {
			t.Fatalf("%s decision after backoff: %+v, %v", item.Type, due, err)
		}
	}
}

func TestIntervalLifecycle(t *testing.T) {
	table := testTimetable()
	item := mustSchedule(t)(table.activate(intervalSchedule(10*time.Minute, 5*time.Minute), base))
	assertNext(t, item, base.Add(5*time.Minute))

	// An overdue interval fires once and then waits for its run.
	fired, err := table.decide(item, base.Add(3*time.Hour), testMisfireGrace)
	if err != nil || fired.action != actionFire || fired.next != nil || !fired.scheduledAt.Equal(base.Add(5*time.Minute)) || fired.misfired {
		t.Fatalf("overdue interval: %+v, %v", fired, err)
	}
	item.LastRunID, item.NextRunAt = "run", nil
	finished := base.Add(4 * time.Hour)
	assertNext(t, table.startInterval(item, finished), finished.Add(10*time.Minute))
	item.StartsAt = new(finished.Add(time.Hour))
	assertNext(t, table.startInterval(item, finished), *item.StartsAt)
}

func TestIntervalPauseAndResume(t *testing.T) {
	table := testTimetable()
	future := intervalSchedule(10*time.Minute, 5*time.Minute)
	future.StartsAt = new(base.Add(time.Hour))
	future = mustSchedule(t)(table.activate(future, base))
	assertNext(t, future, base.Add(65*time.Minute))

	// A schedule paused before activation still owes its initial delay.
	paused := table.pause(future, base.Add(time.Minute), "")
	if paused.ActivatedAt != nil || paused.NextRunAt != nil || paused.Status != StatusPaused {
		t.Fatalf("paused before activation: %+v", paused)
	}
	resumedAt := base.Add(2 * time.Hour)
	assertNext(t, mustSchedule(t)(table.resume(paused, resumedAt, false)), resumedAt.Add(5*time.Minute))

	// After activation, resume restarts the interval without the initial delay.
	paused = table.pause(future, base.Add(61*time.Minute), FailureInvalidInput)
	if paused.ActivatedAt == nil || paused.LastError != FailureInvalidInput {
		t.Fatalf("paused after activation: %+v", paused)
	}
	resumed := mustSchedule(t)(table.resume(paused, resumedAt, false))
	assertNext(t, resumed, resumedAt.Add(10*time.Minute))
	if resumed.LastError != "" || resumed.Status != StatusActive {
		t.Fatalf("resumed: %+v", resumed)
	}
	paused.LastRunID = "run"
	if waiting := mustSchedule(t)(table.resume(paused, resumedAt, true)); !waiting.waitingForRun() {
		t.Fatalf("resume with an active run: %+v", waiting)
	}
}

func TestCronResumeSkipsPausedOccurrences(t *testing.T) {
	table := testTimetable()
	item := cronSchedule("0 * * * *")
	item.Cron.Misfire = MisfireFireOnce
	item = mustSchedule(t)(table.activate(item, base))
	resumed := mustSchedule(t)(table.resume(table.pause(item, base, ""), base.Add(5*time.Hour), false))
	assertNext(t, resumed, base.Truncate(time.Hour).Add(6*time.Hour))
}

func TestRevisionRecomputesOnlyInvalidatedTiming(t *testing.T) {
	table := testTimetable()
	later := base.Add(20 * time.Minute)
	cron := mustSchedule(t)(table.activate(cronSchedule("0 * * * *"), base))
	pendingInitial := mustSchedule(t)(table.activate(intervalSchedule(10*time.Minute, time.Hour), base))
	repeating := pendingInitial
	repeating.LastRunID, repeating.NextRunAt = "run", new(later.Add(3*time.Minute))
	waiting := repeating
	waiting.NextRunAt = nil
	future := intervalSchedule(10*time.Minute, 0)
	future.StartsAt = new(base.Add(2 * time.Hour))
	future = mustSchedule(t)(table.activate(future, base))

	tests := []struct {
		name   string
		before Schedule
		change func(*Schedule)
		want   *time.Time
	}{
		{"cron policy keeps timing", cron, func(item *Schedule) { item.Cron.Overlap = OverlapAllow }, cron.NextRunAt},
		{"cron input keeps timing", cron, func(item *Schedule) { item.Input = []byte("1") }, cron.NextRunAt},
		{"cron expression", cron, func(item *Schedule) { item.Cron.Expression = "30 * * * *" }, new(base.Truncate(time.Hour).Add(30 * time.Minute))},
		{"cron later start", cron, func(item *Schedule) { item.StartsAt = new(base.Add(3 * time.Hour)) }, new(base.Truncate(time.Hour).Add(4 * time.Hour))},
		{"interval restarts from update", repeating, func(item *Schedule) { item.Interval.Every = time.Hour }, new(later.Add(time.Hour))},
		{"interval input keeps timing", repeating, func(item *Schedule) { item.Input = []byte("1") }, repeating.NextRunAt},
		{"interval waits for its run", waiting, func(item *Schedule) { item.Interval.Every = time.Hour }, nil},
		{"pending initial run is preserved", pendingInitial, func(item *Schedule) { item.Interval.Every = time.Hour }, pendingInitial.NextRunAt},
		{"later start holds an interval", repeating, func(item *Schedule) { item.StartsAt = new(base.Add(2 * time.Hour)) }, new(base.Add(2 * time.Hour))},
		{"initial delay before activation", future, func(item *Schedule) { item.Interval.InitialDelay = time.Minute }, new(base.Add(121 * time.Minute))},
		{"earlier start re-anchors activation", future, func(item *Schedule) { item.StartsAt = nil }, &later},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			after := test.before
			test.change(&after)
			got := mustSchedule(t)(table.revise(test.before, after, later, nil))
			if !sameTime(got.NextRunAt, test.want) {
				t.Fatalf("next run at %v, want %v", got.NextRunAt, test.want)
			}
		})
	}

	held := repeating
	held.StartsAt, held.NextRunAt = new(base.Add(2*time.Hour)), new(base.Add(2*time.Hour))
	released := held
	released.StartsAt = nil
	assertNext(t, mustSchedule(t)(table.revise(held, released, later, nil)), later.Add(10*time.Minute))

	delayed := repeating
	delayed.Interval.InitialDelay = 0
	if _, err := table.revise(repeating, delayed, later, nil); !errors.Is(err, ErrActivated) {
		t.Fatalf("initial delay after activation: %v", err)
	}
	ended := cron
	ended.EndsAt = &later
	if _, err := table.revise(cron, ended, later, nil); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("end at the current time: %v", err)
	}
	paused := table.pause(cron, later, "")
	changed := paused
	changed.Cron.Expression = "* * * * *"
	if got := mustSchedule(t)(table.revise(paused, changed, later, nil)); got.NextRunAt != nil || got.Status != StatusPaused {
		t.Fatalf("paused update became eligible: %+v", got)
	}
}

func TestCronRevisionIsValidatedInEveryState(t *testing.T) {
	table := testTimetable()
	active := mustSchedule(t)(table.activate(cronSchedule("0 * * * *"), base))
	for _, before := range []Schedule{active, table.pause(active, base, "")} {
		for _, cron := range []CronTiming{
			{Expression: "0 0 * *", Timezone: "UTC"},
			{Expression: "@daily", Timezone: "UTC"},
			{Expression: "0 9 30 2 *", Timezone: "UTC"},
			{Expression: "0 * * * *", Timezone: "Mars/Olympus"},
		} {
			after := before
			after.Cron.Expression, after.Cron.Timezone = cron.Expression, cron.Timezone
			if _, err := table.revise(before, after, base, nil); !errors.Is(err, ErrInvalidCron) {
				t.Errorf("%s schedule accepted %+v: %v", before.Status, cron, err)
			}
		}
	}

	// Edits that leave the timing alone cannot be blocked by an expression
	// that already paused the schedule.
	exhausted := table.pause(cronSchedule("0 9 30 2 *"), base, FailureInvalidCron)
	renamed := exhausted
	renamed.Name = "renamed"
	if got := mustSchedule(t)(table.revise(exhausted, renamed, base, nil)); got.LastError != FailureInvalidCron || got.Name != "renamed" {
		t.Fatalf("unrelated update: %+v", got)
	}
}

func TestIntervalRevisionObservesTheAwaitedRun(t *testing.T) {
	table := testTimetable()
	waiting := intervalSchedule(time.Hour, 0)
	waiting.ActivatedAt, waiting.LastRunID = &base, "run"
	finished := base.Add(2 * time.Hour)
	later := finished.Add(10 * time.Minute)
	raced := later.Add(time.Second)
	held := waiting
	held.StartsAt = new(later.Add(time.Hour))
	shorten := func(item *Schedule) { item.Interval.Every = 5 * time.Minute }

	for _, test := range []struct {
		name       string
		before     Schedule
		change     func(*Schedule)
		finishedAt *time.Time
		want       *time.Time
	}{
		{"nonterminal run keeps waiting", waiting, shorten, nil, nil},
		{"terminal run restarts from the update", waiting, shorten, &finished, new(later.Add(5 * time.Minute))},
		{"completion after the update time", waiting, shorten, &raced, new(raced.Add(5 * time.Minute))},
		{"start boundary still applies", held, shorten, &finished, held.StartsAt},
		{"other changes leave reconciliation alone", waiting, func(item *Schedule) { item.Input = []byte("1") }, &finished, nil},
		{"paused schedule stays ineligible", table.pause(waiting, later, ""), shorten, &finished, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			after := test.before
			test.change(&after)
			got := mustSchedule(t)(table.revise(test.before, after, later, test.finishedAt))
			if !sameTime(got.NextRunAt, test.want) {
				t.Fatalf("next run at %v, want %v", got.NextRunAt, test.want)
			}
		})
	}
}
