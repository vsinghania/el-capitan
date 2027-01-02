package schedule

import (
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

var testOwner = tenant.TenantContext{TenantID: "tenant"}

func onceSchedule(runAt time.Time) Schedule {
	return Schedule{
		Key:        Key{TenantID: "tenant", ID: "schedule"},
		Name:       "once",
		Definition: workflowrun.DefinitionReference{Name: "flow"},
		Input:      []byte("{}"),
		Type:       TypeOnce,
		Status:     StatusActive,
		RunAt:      &runAt,
		NextRunAt:  new(runAt),
	}
}

func onceCreation(timing Timing) CreateRequest {
	return CreateRequest{
		Name:       "once",
		Definition: workflowrun.DefinitionReference{Name: "flow"},
		Input:      []byte("{}"),
		Type:       TypeOnce,
		Timing:     timing,
	}
}

func TestOnceCreationRequiresOneValidRunTime(t *testing.T) {
	for name, request := range map[string]CreateRequest{
		"neither":               onceCreation(Timing{}),
		"both":                  onceCreation(Timing{RunAt: &base, Delay: new(time.Minute)}),
		"zero delay":            onceCreation(Timing{Delay: new(time.Duration(0))}),
		"negative delay":        onceCreation(Timing{Delay: new(-time.Minute)}),
		"subsecond delay":       onceCreation(Timing{Delay: new(999 * time.Millisecond)}),
		"fractional delay":      onceCreation(Timing{Delay: new(time.Second + time.Microsecond)}),
		"unrepresentable time":  onceCreation(Timing{RunAt: new(time.Date(9999, time.December, 31, 23, 0, 0, 0, time.FixedZone("", -2*60*60)))}),
		"cron field":            onceCreation(Timing{RunAt: &base, Timezone: new("UTC")}),
		"misfire policy":        onceCreation(Timing{RunAt: &base, Misfire: new(MisfireSkip)}),
		"interval field":        onceCreation(Timing{RunAt: &base, InitialDelay: new(time.Duration(0))}),
		"run time on cron":      {Name: "n", Definition: workflowrun.DefinitionReference{Name: "flow"}, Input: []byte("{}"), Type: TypeCron, Timing: Timing{CronExpression: new("0 9 * * *"), RunAt: &base}},
		"delay on interval":     {Name: "n", Definition: workflowrun.DefinitionReference{Name: "flow"}, Input: []byte("{}"), Type: TypeInterval, Timing: Timing{Interval: new(time.Minute), Delay: new(time.Minute)}},
		"start of a window":     withWindow(onceCreation(Timing{RunAt: &base}), &base, nil),
		"end of a window":       withWindow(onceCreation(Timing{Delay: new(time.Minute)}), nil, &base),
		"unknown schedule type": {Name: "n", Definition: workflowrun.DefinitionReference{Name: "flow"}, Input: []byte("{}"), Type: "later", Timing: Timing{RunAt: &base}},
	} {
		if _, err := newDraft(testOwner, request); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func withWindow(request CreateRequest, startsAt, endsAt *time.Time) CreateRequest {
	request.StartsAt, request.EndsAt = startsAt, endsAt
	return request
}

func TestOnceScheduleResolvesItsRunTime(t *testing.T) {
	table := testTimetable()
	resolve := func(timing Timing, now time.Time) (Schedule, error) {
		t.Helper()
		draft, err := newDraft(testOwner, onceCreation(timing))
		if err != nil {
			t.Fatal(err)
		}
		return table.scheduleOnce(draft, timing.Delay, now)
	}

	item := mustSchedule(t)(resolve(Timing{Delay: new(30 * time.Minute)}, base))
	assertNext(t, item, base.Add(30*time.Minute))
	if item.Status != StatusActive || !item.RunAt.Equal(*item.NextRunAt) || item.RunAt == item.NextRunAt || item.ActivatedAt != nil {
		t.Fatalf("delayed schedule: %+v", item)
	}

	local := time.Date(2026, time.March, 3, 0, 0, 0, 1_999, time.FixedZone("IST", 19_800))
	item = mustSchedule(t)(resolve(Timing{RunAt: &local}, base))
	if want := time.Date(2026, time.March, 2, 18, 30, 0, 1_000, time.UTC); *item.RunAt != want {
		t.Fatalf("normalized run time %v, want %v", item.RunAt, want)
	}

	// Truncation to microseconds can turn a barely future time into the present.
	for name, runAt := range map[string]time.Time{"past": base.Add(-time.Microsecond), "present": base, "truncated": base.Add(time.Nanosecond)} {
		if _, err := resolve(Timing{RunAt: &runAt}, base); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("%s run time: %v", name, err)
		}
	}
	lastYear := time.Date(9999, time.December, 31, 0, 0, 0, 0, time.UTC)
	longest := time.Duration(math.MaxInt64).Truncate(time.Millisecond)
	if _, err := resolve(Timing{Delay: &longest}, lastYear); !errors.Is(err, ErrInvalidRequest) {
		t.Errorf("unrepresentable delay: %v", err)
	}
}

func TestOnceLifecycleKeepsTheRunTime(t *testing.T) {
	table := testTimetable()
	due := base.Add(time.Hour)
	paused := table.pause(onceSchedule(due), base, FailureInvalidInput)
	if paused.NextRunAt != nil || !paused.RunAt.Equal(due) || paused.LastError != FailureInvalidInput {
		t.Fatalf("paused schedule: %+v", paused)
	}
	for name, now := range map[string]time.Time{"before due": base, "after due": due.Add(48 * time.Hour)} {
		resumed := mustSchedule(t)(table.resume(paused, now, false))
		if resumed.Status != StatusActive || resumed.LastError != "" || !resumed.NextRunAt.Equal(due) || !resumed.RunAt.Equal(due) {
			t.Errorf("resumed %s: %+v", name, resumed)
		}
	}
}

func TestOnceRevision(t *testing.T) {
	table := testTimetable()
	due := base.Add(time.Hour)
	overdue := due.Add(24 * time.Hour)
	revise := func(before Schedule, now time.Time, update Update) (Schedule, error) {
		t.Helper()
		after, err := update.applyTo(before)
		if err != nil {
			return Schedule{}, err
		}
		return table.revise(before, after, now, nil)
	}
	active, paused := onceSchedule(due), table.pause(onceSchedule(due), base, "")

	renamed := mustSchedule(t)(revise(active, overdue, Update{Name: new("renamed")}))
	assertNext(t, renamed, due)
	moved := overdue.Add(time.Minute)
	item := mustSchedule(t)(revise(active, overdue, Update{Timing: Timing{RunAt: &moved}}))
	assertNext(t, item, moved)
	if !item.RunAt.Equal(moved) || !active.RunAt.Equal(due) {
		t.Fatalf("moved %+v from %+v", item, active)
	}
	if item = mustSchedule(t)(revise(paused, overdue, Update{Timing: Timing{RunAt: &moved}})); item.NextRunAt != nil || !item.RunAt.Equal(moved) {
		t.Fatalf("moved while paused: %+v", item)
	}

	for name, update := range map[string]Update{
		"past time":      {Timing: Timing{RunAt: new(overdue.Add(-time.Second))}},
		"present time":   {Timing: Timing{RunAt: &overdue}},
		"delay":          {Timing: Timing{Delay: new(time.Hour)}},
		"cron field":     {Timing: Timing{CronExpression: new("0 9 * * *")}},
		"interval field": {Timing: Timing{Interval: new(time.Hour)}},
		"window":         {EndsAt: Boundary{Supplied: true, Time: &moved}},
		"cleared window": {StartsAt: Boundary{Supplied: true}},
	} {
		for _, before := range []Schedule{active, paused} {
			if _, err := revise(before, overdue, update); !errors.Is(err, ErrInvalidRequest) {
				t.Errorf("%s on %s schedule: %v", name, before.Status, err)
			}
		}
	}
	for _, recurring := range []Schedule{cronSchedule("0 9 * * *"), intervalSchedule(time.Hour, 0)} {
		for _, timing := range []Timing{{RunAt: &moved}, {Delay: new(time.Hour)}} {
			if _, err := (Update{Timing: timing}).applyTo(recurring); !errors.Is(err, ErrInvalidRequest) {
				t.Errorf("one-time field on %s: %v", recurring.Type, err)
			}
		}
	}
}

func TestOnceFiresOnceAndCompletes(t *testing.T) {
	for name, lag := range map[string]time.Duration{"on time": 0, "far beyond the misfire grace": 90 * 24 * time.Hour} {
		t.Run(name, func(t *testing.T) {
			store := &memoryStore{item: onceSchedule(base), now: base.Add(-time.Microsecond), activeRun: true}
			scheduler, observed := newTestScheduler(t, store, nil)
			scheduler.PollTriggers(t.Context())
			if len(store.admitted) != 0 {
				t.Fatal("fired before the run time")
			}
			store.now = base.Add(lag)
			for range 3 {
				scheduler.PollTriggers(t.Context())
				scheduler.PollReconciliation(t.Context())
				store.now = store.now.Add(time.Hour)
				store.finishedAt = &store.now
			}
			if len(store.admitted) != 1 || !store.admitted[0].ScheduledAt.Equal(base) || store.admitted[0].ScheduleID != "schedule" {
				t.Fatalf("admitted %+v", store.admitted)
			}
			if item := store.item; item.Status != StatusCompleted || item.LastRunID != "run" || item.NextRunAt != nil || !item.RunAt.Equal(base) {
				t.Fatalf("completed schedule: %+v", item)
			}
			if len(observed.triggers) != 1 || observed.triggers[0].Outcome != OutcomeCreated || observed.triggers[0].Misfired ||
				observed.triggers[0].Lag != lag {
				t.Fatalf("triggers: %+v", observed.triggers)
			}
		})
	}
}

func TestOnceFailuresKeepTheOccurrence(t *testing.T) {
	store := &memoryStore{item: onceSchedule(base), now: base, admitErr: workflowrun.ErrAdmissionLimited}
	scheduler, observed := newTestScheduler(t, store, nil)
	scheduler.PollTriggers(t.Context())
	assertNext(t, store.item, base)
	if store.item.Status != StatusActive || store.item.FailureCount != 1 || !slices.Contains(observed.events, EventAdmissionDeferred) {
		t.Fatalf("deferred schedule: %+v", store.item)
	}
	store.now, store.admitErr = base.Add(time.Hour), nil
	scheduler.PollTriggers(t.Context())
	if store.item.Status != StatusCompleted || len(store.admitted) != 1 || !store.admitted[0].ScheduledAt.Equal(base) {
		t.Fatalf("recovered schedule: %+v, admitted %+v", store.item, store.admitted)
	}

	store = &memoryStore{item: onceSchedule(base), now: base}
	scheduler, _ = newTestScheduler(t, store, workflowrun.ErrInvalidInput)
	scheduler.PollTriggers(t.Context())
	if item := store.item; item.Status != StatusPaused || item.LastError != FailureInvalidInput || item.NextRunAt != nil || !item.RunAt.Equal(base) {
		t.Fatalf("permanent failure: %+v", item)
	}
}

func TestCompletedScheduleRejectsChanges(t *testing.T) {
	item := onceSchedule(base)
	if err := item.requireChangeable(base.Add(time.Hour)); err != nil {
		t.Fatalf("overdue schedule: %v", err)
	}
	item.Status = StatusCompleted
	if err := item.requireChangeable(base); !errors.Is(err, ErrCompleted) {
		t.Fatalf("completed schedule: %v", err)
	}
}

func fingerprint(t *testing.T, request CreateRequest) string {
	t.Helper()
	draft, err := newDraft(testOwner, request)
	if err != nil {
		t.Fatal(err)
	}
	result, err := creationFingerprint(draft, request.Timing.Delay)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

// The expected values come from the release before one-time schedules. Stored
// creation keys stop replaying if they change.
func TestRecurringFingerprintsStayCompatible(t *testing.T) {
	startsAt := time.Date(2030, time.January, 1, 5, 30, 0, 1_500, time.FixedZone("", 19_800))
	for want, request := range map[string]CreateRequest{
		"0d7feb83e27bb15a3b8dad6097fedf7d123dcd7c698496c05737bd56c28d04f1": {
			Name: "daily", Definition: workflowrun.DefinitionReference{Name: "flow"}, Input: []byte(`{"b":1,"a":2}`),
			Type: TypeCron, Timing: Timing{CronExpression: new("0 9 * * *")},
		},
		"9c6c7c606cb4178cdfbcbfca738da023ed60ff1eb0d139109ab63df5b43c066c": {
			Name: "sync", Definition: workflowrun.DefinitionReference{Name: "flow", Version: 3}, Input: []byte("null"),
			Type: TypeInterval, Timing: Timing{Interval: new(30 * time.Minute), InitialDelay: new(5 * time.Minute)}, StartsAt: &startsAt,
		},
	} {
		if got := fingerprint(t, request); got != want {
			t.Errorf("%s fingerprint %s, want %s", request.Type, got, want)
		}
	}
}

func TestOnceFingerprintIdentifiesTheRequestedTiming(t *testing.T) {
	runAt := base.Add(time.Hour)
	absolute := fingerprint(t, onceCreation(Timing{RunAt: &runAt}))
	relative := fingerprint(t, onceCreation(Timing{Delay: new(time.Hour)}))
	if got := fingerprint(t, onceCreation(Timing{RunAt: new(runAt.In(time.FixedZone("IST", 19_800)).Add(time.Nanosecond))})); got != absolute {
		t.Error("the same instant in another offset did not match")
	}
	distinct := []string{
		absolute, relative,
		fingerprint(t, onceCreation(Timing{RunAt: new(runAt.Add(time.Microsecond))})),
		fingerprint(t, onceCreation(Timing{Delay: new(time.Hour + time.Millisecond)})),
	}
	slices.Sort(distinct)
	if len(slices.Compact(distinct)) != 4 {
		t.Error("different timing produced the same fingerprint")
	}
}
