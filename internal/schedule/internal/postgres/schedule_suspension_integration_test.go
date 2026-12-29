//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/schedule"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

func TestSuspendedTenantKeepsItsDueOccurrence(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	item := fixture.create(t, cronRequest("suspended", schedule.OverlapSkip, schedule.MisfireSkip))
	unrelated, _, err := fixture.service.Create(t.Context(), fixture.other, cronRequest("unrelated", schedule.OverlapSkip, schedule.MisfireSkip))
	if err != nil {
		t.Fatal(err)
	}
	fixture.setOwnerStatus(t, tenant.StatusSuspended)
	due := fixture.makeDue(t, item.ID, time.Second)
	fixture.makeDue(t, unrelated.ID, time.Second)
	scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
	scheduler.PollTriggers(t.Context())
	if runs := fixture.history(t, item.ID); len(runs) != 0 || !fixture.get(t, item.ID).NextRunAt.Equal(due) {
		t.Fatalf("suspended tenant started %d runs", len(runs))
	}
	other, err := fixture.runs.ListRuns(t.Context(), fixture.other, workflowrun.RunQuery{ScheduleID: unrelated.ID})
	if err != nil || len(other.Items) != 1 {
		t.Fatalf("unrelated tenant started %d runs, %v", len(other.Items), err)
	}

	// The occurrence is still within its grace period, so it starts once.
	fixture.setOwnerStatus(t, tenant.StatusActive)
	scheduler.PollTriggers(t.Context())
	scheduler.PollTriggers(t.Context())
	if runs := fixture.history(t, item.ID); len(runs) != 1 || !runs[0].Schedule.ScheduledAt.Equal(due) {
		t.Fatalf("reactivated tenant started %d runs", len(runs))
	}
}

func TestReactivationAppliesTheMisfirePolicy(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	skipped := fixture.create(t, cronRequest("skipped", schedule.OverlapSkip, schedule.MisfireSkip))
	once := fixture.create(t, cronRequest("once", schedule.OverlapSkip, schedule.MisfireFireOnce))
	fixture.setOwnerStatus(t, tenant.StatusSuspended)
	// Several monthly occurrences pass during the suspension.
	for _, id := range []string{skipped.ID, once.ID} {
		fixture.makeDue(t, id, 100*24*time.Hour)
	}
	scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
	scheduler.PollTriggers(t.Context())
	fixture.setOwnerStatus(t, tenant.StatusActive)
	for range 3 {
		scheduler.PollTriggers(t.Context())
	}
	if first, second := len(fixture.history(t, skipped.ID)), len(fixture.history(t, once.ID)); first != 0 || second != 1 {
		t.Fatalf("skip started %d runs and fire_once started %d", first, second)
	}
}

// The suspension commits after discovery and preparation. No decision may be
// taken for the occurrence, whether or not it would have created a run.
func TestSuspensionAfterDiscoveryDefersWithoutBackoff(t *testing.T) {
	const onTime, missed = time.Second, 100 * 24 * time.Hour
	for _, test := range []struct {
		name       string
		misfire    schedule.MisfirePolicy
		late       time.Duration
		activeRun  bool
		prepareErr error
		// afterwards is what the same occurrence leads to once reactivated.
		runs   int
		status schedule.Status
	}{
		{"creates a run", schedule.MisfireSkip, onTime, false, nil, 1, schedule.StatusActive},
		{"skips a misfire", schedule.MisfireSkip, missed, false, nil, 0, schedule.StatusActive},
		{"catches up a misfire", schedule.MisfireFireOnce, missed, false, nil, 1, schedule.StatusActive},
		{"skips an overlap", schedule.MisfireSkip, onTime, true, nil, 1, schedule.StatusActive},
		{"pauses after a permanent failure", schedule.MisfireSkip, onTime, false, workflowrun.ErrInvalidInput, 0, schedule.StatusPaused},
		{"defers after a transient failure", schedule.MisfireSkip, onTime, false, errors.New("definition storage failed"), 0, schedule.StatusActive},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := newFixture(t, schedule.DefaultServiceOptions())
			item := fixture.create(t, cronRequest("raced", schedule.OverlapSkip, test.misfire))
			if test.activeRun {
				fixture.makeDue(t, item.ID, onTime)
				fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions()).PollTriggers(t.Context())
			}
			before := len(fixture.history(t, item.ID))
			due := fixture.makeDue(t, item.ID, test.late)
			suspend := true
			scheduler := fixture.newScheduler(t, preparerFunc(func(ctx context.Context, owner tenant.TenantContext, request workflowrun.PrepareRequest) (workflowrun.Admission, error) {
				admission, err := fixture.runs.Prepare(ctx, owner, request)
				if suspend {
					fixture.setOwnerStatus(t, tenant.StatusSuspended)
				}
				if test.prepareErr != nil {
					err = test.prepareErr
				}
				return admission, err
			}), schedule.DefaultSchedulerOptions())
			scheduler.PollTriggers(t.Context())
			stored := fixture.get(t, item.ID)
			if runs := len(fixture.history(t, item.ID)); runs != before || stored.NextRunAt == nil || !stored.NextRunAt.Equal(due) ||
				stored.Status != schedule.StatusActive || stored.LastError != "" || fixture.retryState(t, item.ID) != (retryState{}) {
				t.Fatalf("raced suspension: %d runs, %+v", runs, stored)
			}

			// The occurrence is evaluated normally after reactivation, which also
			// shows that this case takes the decision it is named after.
			suspend = false
			fixture.setOwnerStatus(t, tenant.StatusActive)
			scheduler.PollTriggers(t.Context())
			stored = fixture.get(t, item.ID)
			if runs := len(fixture.history(t, item.ID)); runs != test.runs || stored.Status != test.status {
				t.Fatalf("after reactivation: %d runs, %+v", runs, stored)
			}
			if deferred := fixture.retryState(t, item.ID) != (retryState{}); deferred != (test.name == "defers after a transient failure") {
				t.Fatalf("after reactivation: deferred is %t", deferred)
			}
		})
	}
}

func TestSuspendedTenantCannotChangeSchedules(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	item := fixture.create(t, cronRequest("kept", schedule.OverlapSkip, schedule.MisfireSkip))
	fixture.setOwnerStatus(t, tenant.StatusSuspended)
	for name, change := range map[string]func() error{
		"create": func() error {
			_, _, err := fixture.service.Create(t.Context(), fixture.owner, cronRequest("new", schedule.OverlapSkip, schedule.MisfireSkip))
			return err
		},
		"update": func() error {
			_, err := fixture.service.Update(t.Context(), fixture.owner, item.ID, schedule.Update{Input: []byte(`{"new":1}`)})
			return err
		},
		"pause":  func() error { _, err := fixture.service.Pause(t.Context(), fixture.owner, item.ID); return err },
		"resume": func() error { _, err := fixture.service.Resume(t.Context(), fixture.owner, item.ID); return err },
		"delete": func() error { return fixture.service.Delete(t.Context(), fixture.owner, item.ID) },
	} {
		if err := change(); !errors.Is(err, tenant.ErrSuspended) {
			t.Errorf("%s returned %v", name, err)
		}
	}
	if stored := fixture.get(t, item.ID); stored.Status != schedule.StatusActive || !stored.NextRunAt.Equal(*item.NextRunAt) {
		t.Fatalf("schedule changed: %+v", stored)
	}
}
