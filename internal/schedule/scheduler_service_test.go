package schedule

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

type preparerFunc func(workflowrun.PrepareRequest) (workflowrun.Admission, error)

func (prepare preparerFunc) Prepare(_ context.Context, _ tenant.TenantContext, request workflowrun.PrepareRequest) (workflowrun.Admission, error) {
	return prepare(request)
}

// memoryStore evaluates transitions against one schedule. Transactional and
// locking guarantees are covered with PostgreSQL.
type memoryStore struct {
	item       Schedule
	now        time.Time
	activeRun  bool
	finishedAt *time.Time
	admitErr   error
	admitted   []workflowrun.ScheduleOrigin
	delays     []time.Duration
	superseded bool
	polls      map[string]int
	mutex      sync.Mutex
}

func (store *memoryStore) record(operation string) {
	store.mutex.Lock()
	defer store.mutex.Unlock()
	if store.polls == nil {
		store.polls = make(map[string]int)
	}
	store.polls[operation]++
}

func (store *memoryStore) DiscoverDue(context.Context, int) ([]Key, error) {
	store.record("due")
	return []Key{store.item.Key}, nil
}

func (store *memoryStore) DiscoverFinished(context.Context, int) ([]Key, error) {
	store.record("finished")
	return []Key{store.item.Key}, nil
}

func (store *memoryStore) ExpireEnded(context.Context, int) ([]Key, error) {
	return nil, errors.New("expiry storage failed")
}

func (store *memoryStore) CountActive(context.Context) (int, error) { return 1, nil }

func (store *memoryStore) GetDue(context.Context, Key) (Schedule, error) { return store.item, nil }

func (store *memoryStore) TryChange(ctx context.Context, _ Key, transition Transition) (bool, error) {
	next, changed, err := transition(ctx, store, store.item, store.now)
	if err != nil {
		return false, err
	}
	if changed {
		store.item = next
	}
	return changed, nil
}

func (store *memoryStore) TryTrigger(ctx context.Context, key Key, transition Transition) (bool, error) {
	return store.TryChange(ctx, key, transition)
}

func (store *memoryStore) DeferTrigger(_ context.Context, attempted Schedule, delay time.Duration) (bool, error) {
	if store.superseded {
		return false, nil
	}
	store.delays = append(store.delays, delay)
	store.item.RetryAt = new(store.now.Add(delay))
	store.item.FailureCount = attempted.FailureCount + 1
	return true, nil
}

func (store *memoryStore) HasActiveRun(context.Context) (bool, error) { return store.activeRun, nil }

func (store *memoryStore) LastRunFinishedAt(context.Context) (*time.Time, error) {
	return store.finishedAt, nil
}

func (store *memoryStore) AdmitRun(_ context.Context, admission workflowrun.Admission) (string, bool, error) {
	if store.admitErr != nil {
		return "", false, store.admitErr
	}
	store.admitted = append(store.admitted, *admission.Run.Schedule)
	return "run", true, nil
}

type observations struct {
	triggers []Trigger
	failures []string
	events   []string
}

func (observed *observations) ObserveScheduleTrigger(trigger Trigger) {
	observed.triggers = append(observed.triggers, trigger)
}
func (observed *observations) ObserveScheduleFailure(category string) {
	observed.failures = append(observed.failures, category)
}
func (observed *observations) ObserveScheduleEvents(event string, _ int) {
	observed.events = append(observed.events, event)
}
func (*observations) ObserveSchedulePoll(string, time.Duration, bool) {}
func (*observations) ObserveActiveSchedules(int)                      {}

func newTestScheduler(t *testing.T, store *memoryStore, prepareErr error) (*Scheduler, *observations) {
	t.Helper()
	observed := &observations{}
	scheduler, err := NewScheduler(SchedulerDependencies{
		Repository: store,
		ParseCron:  parseTestCron,
		Observer:   observed,
		Runs: preparerFunc(func(workflowrun.PrepareRequest) (workflowrun.Admission, error) {
			return workflowrun.Admission{}, prepareErr
		}),
	}, DefaultSchedulerOptions())
	if err != nil {
		t.Fatal(err)
	}
	return scheduler, observed
}

func dueCron(overlap OverlapPolicy, misfire MisfirePolicy) Schedule {
	item := cronSchedule("0 * * * *")
	item.Key = Key{TenantID: "tenant", ID: "schedule"}
	item.Cron.Overlap, item.Cron.Misfire = overlap, misfire
	item.NextRunAt = new(base.Truncate(time.Hour))
	return item
}

func TestTriggerPolicies(t *testing.T) {
	hour := base.Truncate(time.Hour)
	tests := []struct {
		name      string
		item      Schedule
		now       time.Time
		active    bool
		outcome   Outcome
		scheduled []time.Time
		next      time.Time
	}{
		{"timely", dueCron(OverlapSkip, MisfireSkip), base, false, OutcomeCreated, []time.Time{hour}, hour.Add(time.Hour)},
		{"overlap skip", dueCron(OverlapSkip, MisfireSkip), base, true, OutcomeOverlapSkipped, nil, hour.Add(time.Hour)},
		{"overlap allow", dueCron(OverlapAllow, MisfireSkip), base, true, OutcomeCreated, []time.Time{hour}, hour.Add(time.Hour)},
		{"misfire skip", dueCron(OverlapAllow, MisfireSkip), base.Add(3 * time.Hour), false, OutcomeMisfireSkipped, nil, hour.Add(4 * time.Hour)},
		{"misfire fire once", dueCron(OverlapSkip, MisfireFireOnce), base.Add(3 * time.Hour), false, OutcomeCreated,
			[]time.Time{hour.Add(3 * time.Hour)}, hour.Add(4 * time.Hour)},
		{"catch-up overlap", dueCron(OverlapSkip, MisfireFireOnce), base.Add(3 * time.Hour), true, OutcomeOverlapSkipped, nil, hour.Add(4 * time.Hour)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := &memoryStore{item: test.item, now: test.now, activeRun: test.active}
			scheduler, observed := newTestScheduler(t, store, nil)
			scheduler.PollTriggers(t.Context())
			var scheduled []time.Time
			for _, origin := range store.admitted {
				scheduled = append(scheduled, origin.ScheduledAt)
			}
			if len(observed.triggers) != 1 || observed.triggers[0].Outcome != test.outcome || !slices.Equal(scheduled, test.scheduled) {
				t.Fatalf("triggers %+v, admitted %v", observed.triggers, scheduled)
			}
			assertNext(t, store.item, test.next)
			scheduler.PollTriggers(t.Context())
			if len(observed.triggers) != 1 {
				t.Fatal("the same occurrence was evaluated twice")
			}
		})
	}
}

func TestTriggerFailureClassification(t *testing.T) {
	storage := errors.New("connection reset")
	tests := []struct {
		name       string
		prepareErr error
		admitErr   error
		code       FailureCode
		deferred   string
		category   string
	}{
		{"invalid input", workflowrun.ErrInvalidInput, nil, FailureInvalidInput, "", ""},
		{"missing version", workflowdefinition.ErrNotFound, nil, FailureWorkflowNotFound, "", ""},
		{"unavailable definition", workflowdefinition.ErrUnavailable, nil, "", "", "storage_unavailable"},
		{"unknown error is transient", storage, nil, "", "", "internal_error"},
		{"failed admission", nil, storage, "", "", "internal_error"},
		{"admission limit", nil, workflowrun.ErrAdmissionLimited, "", EventAdmissionDeferred, ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := &memoryStore{item: dueCron(OverlapSkip, MisfireSkip), now: base, admitErr: test.admitErr}
			due := *store.item.NextRunAt
			scheduler, observed := newTestScheduler(t, store, test.prepareErr)
			scheduler.PollTriggers(t.Context())
			if test.code != "" {
				if store.item.Status != StatusPaused || store.item.LastError != test.code || store.item.NextRunAt != nil || len(store.delays) != 0 {
					t.Fatalf("permanent failure: %+v, delays %v", store.item, store.delays)
				}
				return
			}
			assertNext(t, store.item, due)
			if store.item.Status != StatusActive || len(store.delays) != 1 || store.delays[0] > retryCap || len(observed.triggers) != 0 {
				t.Fatalf("transient failure: %+v, delays %v", store.item, store.delays)
			}
			if (test.deferred != "") != slices.Contains(observed.events, EventAdmissionDeferred) ||
				(test.category != "") != slices.Contains(observed.failures, test.category) {
				t.Fatalf("events %v, failures %v", observed.events, observed.failures)
			}
		})
	}
}

func TestSupersededFailureIsNotReported(t *testing.T) {
	for _, cause := range []error{errors.New("connection reset"), workflowrun.ErrAdmissionLimited} {
		store := &memoryStore{item: dueCron(OverlapSkip, MisfireSkip), now: base, admitErr: cause, superseded: true}
		scheduler, observed := newTestScheduler(t, store, nil)
		scheduler.PollTriggers(t.Context())
		if len(observed.failures) != 0 || len(observed.events) != 0 || len(observed.triggers) != 0 {
			t.Fatalf("superseded failure was observed: %+v", observed)
		}
	}
}

func TestDeferredOccurrenceBecomesAMisfire(t *testing.T) {
	store := &memoryStore{item: dueCron(OverlapSkip, MisfireSkip), now: base, admitErr: workflowrun.ErrAdmissionLimited}
	scheduler, observed := newTestScheduler(t, store, nil)
	scheduler.PollTriggers(t.Context())
	store.now, store.admitErr = base.Add(time.Minute), nil
	scheduler.PollTriggers(t.Context())
	if len(observed.triggers) != 1 || observed.triggers[0].Outcome != OutcomeMisfireSkipped || len(store.admitted) != 0 {
		t.Fatalf("stale deferred occurrence: %+v", observed.triggers)
	}
}

func TestReconciliationUsesTerminalTime(t *testing.T) {
	item := intervalSchedule(time.Minute, 0)
	item.LastRunID = "run"
	store := &memoryStore{item: item, now: base.Add(time.Hour)}
	scheduler, _ := newTestScheduler(t, store, nil)
	scheduler.PollReconciliation(t.Context())
	if store.item.NextRunAt != nil {
		t.Fatal("an unfinished run ended the wait")
	}
	store.finishedAt = &base
	scheduler.PollReconciliation(t.Context())
	assertNext(t, store.item, base.Add(time.Minute))
	store.finishedAt = new(base.Add(time.Hour))
	scheduler.PollReconciliation(t.Context())
	assertNext(t, store.item, base.Add(time.Minute))
}

func TestSchedulerRunsIndependentLoopsUntilCancelled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		item := dueCron(OverlapSkip, MisfireSkip)
		item.Status = StatusPaused
		store := &memoryStore{item: item, now: base}
		scheduler, _ := newTestScheduler(t, store, nil)
		scheduler.reconciliation.options.ReconcileInterval = 5 * time.Second
		ctx, cancel := context.WithCancel(t.Context())
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			scheduler.Run(ctx)
		}()
		// Every expiry scan fails, which must not stop due work.
		time.Sleep(10*time.Second + time.Millisecond)
		synctest.Wait()
		cancel()
		<-stopped
		if store.polls["due"] != 11 || store.polls["finished"] != 3 {
			t.Fatalf("polls by loop: %v", store.polls)
		}
	})
}
