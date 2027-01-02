//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/schedule"
	scheduleServiceFactory "github.com/vsinghania/el-capitan/internal/schedule/factory"
	"github.com/vsinghania/el-capitan/internal/schedule/internal/postgres"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

func TestOnceCreationUsesTheDatabaseClock(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	relative := fixture.create(t, delayedRequest("relative", 30*time.Minute))
	if !relative.RunAt.Equal(relative.CreatedAt.Add(30*time.Minute)) || !relative.NextRunAt.Equal(*relative.RunAt) ||
		relative.Status != schedule.StatusActive || relative.LastRunID != "" {
		t.Fatalf("delayed schedule: %+v", relative)
	}
	runAt := time.Date(2126, time.January, 3, 0, 0, 0, 1_234_567, time.FixedZone("IST", 19_800))
	absolute := fixture.create(t, onceRequest("absolute", schedule.Timing{RunAt: &runAt}))
	if want := runAt.UTC().Truncate(time.Microsecond); *absolute.RunAt != want || *absolute.NextRunAt != want {
		t.Fatalf("absolute schedule: %+v", absolute)
	}
	for _, item := range []schedule.Schedule{relative, absolute} {
		if stored := fixture.get(t, item.ID); !stored.RunAt.Equal(*item.RunAt) || !stored.NextRunAt.Equal(*item.RunAt) {
			t.Fatalf("stored schedule: %+v, want %+v", stored, item)
		}
	}
	past := integrationtest.DatabaseTime(t, fixture.database)
	if _, _, err := fixture.service.Create(t.Context(), fixture.owner, onceRequest("past", schedule.Timing{RunAt: &past})); !errors.Is(err, schedule.ErrInvalidRequest) {
		t.Fatalf("past run time: %v", err)
	}
	fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions()).PollTriggers(t.Context())
	if len(fixture.history(t, relative.ID))+len(fixture.history(t, absolute.ID)) != 0 {
		t.Fatal("a schedule fired before its run time")
	}
}

func TestOnceCreationReplaysInEveryState(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
	runAt := integrationtest.DatabaseTime(t, fixture.database).Add(time.Hour)
	for name, request := range map[string]schedule.CreateRequest{
		"relative": delayedRequest("relative", time.Hour),
		"absolute": onceRequest("absolute", schedule.Timing{RunAt: &runAt}),
	} {
		t.Run(name, func(t *testing.T) {
			item := fixture.create(t, request)
			if pending := fixture.replay(t, request); pending.ID != item.ID || !pending.RunAt.Equal(*item.RunAt) {
				t.Fatalf("pending replay: %+v", pending)
			}
			edited := item.RunAt.Add(time.Hour)
			if _, err := fixture.service.Update(t.Context(), fixture.owner, item.ID, schedule.Update{Timing: schedule.Timing{RunAt: &edited}}); err != nil {
				t.Fatal(err)
			}
			if replay := fixture.replay(t, request); !replay.RunAt.Equal(edited) {
				t.Fatalf("replay after an edit: %+v", replay)
			}
			due := fixture.makeDue(t, item.ID, 2*time.Hour)
			if overdue := fixture.replay(t, request); overdue.Status != schedule.StatusActive || !overdue.RunAt.Equal(due) {
				t.Fatalf("overdue replay: %+v", overdue)
			}
			scheduler.PollTriggers(t.Context())
			run := fixture.assertCompleted(t, item.ID, due)
			if replay := fixture.replay(t, request); replay.Status != schedule.StatusCompleted || replay.LastRunID != run.ID {
				t.Fatalf("completed replay: %+v", replay)
			}

			for conflict, timing := range map[string]schedule.Timing{
				"other delay": {Delay: new(2 * time.Hour)},
				"other time":  {RunAt: new(runAt.Add(time.Second))},
				"other mode":  map[string]schedule.Timing{"relative": {RunAt: item.RunAt}, "absolute": {Delay: new(time.Hour)}}[name],
			} {
				changed := request
				changed.Timing = timing
				if _, _, err := fixture.service.Create(t.Context(), fixture.owner, changed); !errors.Is(err, schedule.ErrConflict) {
					t.Errorf("%s: %v", conflict, err)
				}
			}

			// Deletion releases the key and keeps the run.
			if err := fixture.service.Delete(t.Context(), fixture.owner, item.ID); err != nil {
				t.Fatal(err)
			}
			if runs := fixture.history(t, item.ID); len(runs) != 1 {
				t.Fatalf("history after deletion: %+v", runs)
			}
			if again := fixture.create(t, request); again.ID == item.ID {
				t.Fatal("a released key returned the deleted schedule")
			}
		})
	}
}

func TestConcurrentOnceCreationResolvesOneTime(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	var created atomic.Int64
	resolved := make([]time.Time, 6)
	runConcurrently(len(resolved), func(index int) {
		item, inserted, err := fixture.service.Create(t.Context(), fixture.owner, delayedRequest("same", time.Hour))
		if err != nil {
			t.Error(err)
			return
		}
		resolved[index] = *item.RunAt
		if inserted {
			created.Add(1)
		}
	})
	if distinct := slices.CompactFunc(resolved, time.Time.Equal); created.Load() != 1 || len(distinct) != 1 {
		t.Fatalf("created %d schedules with run times %v", created.Load(), distinct)
	}
}

func TestReplicasCompleteAOnceScheduleWithOneRun(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	due := make(map[string]time.Time)
	for index := range 6 {
		item := fixture.create(t, delayedRequest(fmt.Sprintf("once-%d", index), time.Hour))
		// The largest lag is far beyond the cron misfire grace.
		due[item.ID] = fixture.makeDue(t, item.ID, time.Duration(index)*24*time.Hour)
	}
	poll := func() {
		runConcurrently(4, func(int) {
			scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
			for range 3 {
				scheduler.PollTriggers(t.Context())
				scheduler.PollReconciliation(t.Context())
			}
		})
	}
	poll()
	integrationtest.AssertDatabaseInvariants(t, fixture.database)
	now := integrationtest.DatabaseTime(t, fixture.database)
	outcome := workflowrun.Succeeded
	for id, runAt := range due {
		run := fixture.assertCompleted(t, id, runAt)
		if run.Status != workflowrun.Running {
			t.Fatalf("completion waited for the run: %+v", run)
		}
		fixture.finishRun(t, run.ID, outcome, now)
		outcome = workflowrun.Failed
	}
	poll()
	for id, runAt := range due {
		fixture.assertCompleted(t, id, runAt)
	}
}

func TestOnceCompletionRollsBackWithItsRun(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
	item := fixture.create(t, delayedRequest("rollback", time.Hour))
	due := fixture.makeDue(t, item.ID, time.Hour)

	// The run, node, task and dispatch inserts succeed before this rejects the
	// completion in the same transaction.
	integrationtest.ExecSQL(t, fixture.database, "ALTER TABLE workflow_schedules ADD CONSTRAINT reject_test_completion CHECK (status <> 'completed')")
	scheduler.PollTriggers(t.Context())
	var leftovers int
	if err := fixture.database.ORM().Raw("SELECT (SELECT count(*) FROM workflow_runs) + (SELECT count(*) FROM tasks) + (SELECT count(*) FROM outbox)").
		Row().Scan(&leftovers); err != nil {
		t.Fatal(err)
	}
	stored := fixture.get(t, item.ID)
	if leftovers != 0 || stored.Status != schedule.StatusActive || !stored.NextRunAt.Equal(due) || stored.LastRunID != "" || stored.FailureCount != 1 {
		t.Fatalf("rolled back completion left %d rows and %+v", leftovers, stored)
	}
	integrationtest.ExecSQL(t, fixture.database, "ALTER TABLE workflow_schedules DROP CONSTRAINT reject_test_completion")
	integrationtest.ExecSQL(t, fixture.database, "UPDATE workflow_schedules SET retry_at = clock_timestamp()")
	scheduler.PollTriggers(t.Context())
	fixture.assertCompleted(t, item.ID, due)
}

func TestOnceScheduleRecoversFromFailedAdmission(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
	deferred := fixture.create(t, delayedRequest("deferred", time.Hour))
	due := fixture.makeDue(t, deferred.ID, time.Hour)
	limited := fixture.newScheduler(t, preparerFunc(func(context.Context, tenant.TenantContext, workflowrun.PrepareRequest) (workflowrun.Admission, error) {
		return workflowrun.Admission{}, workflowrun.ErrAdmissionLimited
	}), schedule.DefaultSchedulerOptions())
	limited.PollTriggers(t.Context())
	attempted := fixture.get(t, deferred.ID)
	if attempted.Status != schedule.StatusActive || !attempted.RunAt.Equal(due) || !attempted.NextRunAt.Equal(due) || attempted.RetryAt == nil {
		t.Fatalf("deferred schedule: %+v", attempted)
	}
	integrationtest.ExecSQL(t, fixture.database, "UPDATE workflow_schedules SET retry_at = clock_timestamp()")
	scheduler.PollTriggers(t.Context())
	fixture.assertCompleted(t, deferred.ID, due)

	// A failure that lost the race cannot move the schedule out of completion.
	repository := postgres.NewSchedulerRepository(fixture.database.ORM(), nil)
	if recorded, err := repository.DeferTrigger(t.Context(), attempted, time.Hour); err != nil || recorded {
		t.Fatalf("stale failure: %t, %v", recorded, err)
	}
	fixture.assertCompleted(t, deferred.ID, due)

	rejected := fixture.create(t, delayedRequest("rejected", time.Hour))
	fixture.registerVersion(t, fixture.owner, "second", `{"type":"object","required":["id"]}`)
	due = fixture.makeDue(t, rejected.ID, time.Hour)
	scheduler.PollTriggers(t.Context())
	stored := fixture.get(t, rejected.ID)
	if stored.Status != schedule.StatusPaused || stored.LastError != schedule.FailureInvalidInput || stored.NextRunAt != nil || !stored.RunAt.Equal(due) {
		t.Fatalf("permanent failure: %+v", stored)
	}
	if corrected, err := fixture.service.Update(t.Context(), fixture.owner, rejected.ID, schedule.Update{Input: []byte(`{"id":1}`)}); err != nil ||
		corrected.LastError != "" || corrected.NextRunAt != nil || !corrected.RunAt.Equal(due) {
		t.Fatalf("corrected input: %+v, %v", corrected, err)
	}
	scheduler.PollTriggers(t.Context())
	if runs := fixture.history(t, rejected.ID); len(runs) != 0 {
		t.Fatalf("a correction fired without a resume: %+v", runs)
	}
	if resumed, err := fixture.service.Resume(t.Context(), fixture.owner, rejected.ID); err != nil || !resumed.NextRunAt.Equal(due) {
		t.Fatalf("resumed: %+v, %v", resumed, err)
	}
	scheduler.PollTriggers(t.Context())
	fixture.assertCompleted(t, rejected.ID, due)
}

func TestOnceManagementBeforeCompletion(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
	item := fixture.create(t, delayedRequest("managed", time.Hour))
	update := func(change schedule.Update) schedule.Schedule {
		t.Helper()
		changed, err := fixture.service.Update(t.Context(), fixture.owner, item.ID, change)
		if err != nil {
			t.Fatal(err)
		}
		return changed
	}
	change := func(operation func(context.Context, tenant.TenantContext, string) (schedule.Schedule, error)) schedule.Schedule {
		t.Helper()
		changed, err := operation(t.Context(), fixture.owner, item.ID)
		if err != nil {
			t.Fatal(err)
		}
		return changed
	}
	if paused := change(fixture.service.Pause); paused.NextRunAt != nil || !paused.RunAt.Equal(*item.RunAt) {
		t.Fatalf("paused: %+v", paused)
	}
	if resumed := change(fixture.service.Resume); !resumed.NextRunAt.Equal(*item.RunAt) {
		t.Fatalf("resumed before the run time: %+v", resumed)
	}
	moved := item.RunAt.Add(time.Hour)
	if active := update(schedule.Update{Timing: schedule.Timing{RunAt: &moved}}); !active.NextRunAt.Equal(moved) || !active.RunAt.Equal(moved) {
		t.Fatalf("moved: %+v", active)
	}
	change(fixture.service.Pause)
	moved = moved.Add(time.Hour)
	if paused := update(schedule.Update{Timing: schedule.Timing{RunAt: &moved}}); paused.NextRunAt != nil || !paused.RunAt.Equal(moved) {
		t.Fatalf("moved while paused: %+v", paused)
	}

	// The time passes while the schedule is paused.
	due := integrationtest.DatabaseTime(t, fixture.database).Add(-48 * time.Hour)
	integrationtest.ExecSQL(t, fixture.database, "UPDATE workflow_schedules SET run_at = ? WHERE id = ?", due, item.ID)
	scheduler.PollTriggers(t.Context())
	if runs := fixture.history(t, item.ID); len(runs) != 0 {
		t.Fatalf("fired while paused: %+v", runs)
	}
	past := due.Add(time.Hour)
	if _, err := fixture.service.Update(t.Context(), fixture.owner, item.ID, schedule.Update{Timing: schedule.Timing{RunAt: &past}}); !errors.Is(err, schedule.ErrInvalidRequest) {
		t.Fatalf("moved to the past: %v", err)
	}
	if resumed := change(fixture.service.Resume); !resumed.NextRunAt.Equal(due) {
		t.Fatalf("resumed after the run time: %+v", resumed)
	}
	if edited := update(schedule.Update{Name: new("renamed"), Input: []byte(`{"edited":true}`)}); !edited.RunAt.Equal(due) || !edited.NextRunAt.Equal(due) {
		t.Fatalf("configuration change moved an overdue time: %+v", edited)
	}
	scheduler.PollTriggers(t.Context())
	summary := fixture.assertCompleted(t, item.ID, due)
	if run, err := fixture.runs.GetRun(t.Context(), fixture.owner, summary.ID); err != nil || string(run.Input) != `{"edited":true}` {
		t.Fatalf("run: %+v, %v", run, err)
	}

	future := integrationtest.DatabaseTime(t, fixture.database).Add(time.Hour)
	for name, err := range map[string]error{
		"pause":      second(fixture.service.Pause(t.Context(), fixture.owner, item.ID)),
		"resume":     second(fixture.service.Resume(t.Context(), fixture.owner, item.ID)),
		"rename":     second(fixture.service.Update(t.Context(), fixture.owner, item.ID, schedule.Update{Name: new("late")})),
		"reschedule": second(fixture.service.Update(t.Context(), fixture.owner, item.ID, schedule.Update{Timing: schedule.Timing{RunAt: &future}})),
		"retarget":   second(fixture.service.Update(t.Context(), fixture.owner, item.ID, schedule.Update{Input: []byte(`{"late":1}`)})),
	} {
		if !errors.Is(err, schedule.ErrCompleted) {
			t.Errorf("%s after completion: %v", name, err)
		}
	}
	fixture.assertCompleted(t, item.ID, due)
}

// A stale candidate can act only on the state it finds under the lock.
func TestOnceChangesAfterDiscoveryWin(t *testing.T) {
	for name, change := range map[string]func(fixture, *testing.T, string) error{
		"paused": func(fixture fixture, t *testing.T, id string) error {
			return second(fixture.service.Pause(t.Context(), fixture.owner, id))
		},
		"moved": func(fixture fixture, t *testing.T, id string) error {
			return second(fixture.service.Update(t.Context(), fixture.owner, id,
				schedule.Update{Timing: schedule.Timing{RunAt: new(integrationtest.DatabaseTime(t, fixture.database).Add(time.Hour))}}))
		},
		"deleted": func(fixture fixture, t *testing.T, id string) error {
			return fixture.service.Delete(t.Context(), fixture.owner, id)
		},
	} {
		t.Run(name, func(t *testing.T) {
			fixture := newFixture(t, schedule.DefaultServiceOptions())
			item := fixture.create(t, delayedRequest("raced", time.Hour))
			fixture.makeDue(t, item.ID, time.Hour)
			changed := false
			scheduler := fixture.newScheduler(t, preparerFunc(func(ctx context.Context, owner tenant.TenantContext, request workflowrun.PrepareRequest) (workflowrun.Admission, error) {
				changed = true
				if err := change(fixture, t, item.ID); err != nil {
					t.Error(err)
				}
				return fixture.runs.Prepare(ctx, owner, request)
			}), schedule.DefaultSchedulerOptions())
			scheduler.PollTriggers(t.Context())
			if runs := fixture.history(t, item.ID); !changed || len(runs) != 0 {
				t.Fatalf("a stale candidate created %+v", runs)
			}
		})
	}
}

func TestConcurrentOnceManagementAndTriggersCreateOneRun(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	for attempt := range 5 {
		item := fixture.create(t, delayedRequest(fmt.Sprintf("busy-%d", attempt), time.Hour))
		fixture.makeDue(t, item.ID, time.Minute)
		ctx := t.Context()
		runConcurrently(6, func(index int) {
			scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
			for round := range 8 {
				var err error
				switch index {
				case 0:
					_, err = fixture.service.Pause(ctx, fixture.owner, item.ID)
				case 1:
					_, err = fixture.service.Resume(ctx, fixture.owner, item.ID)
				case 2:
					_, err = fixture.service.Update(ctx, fixture.owner, item.ID, schedule.Update{Name: new(fmt.Sprintf("round %d", round))})
				default:
					scheduler.PollTriggers(ctx)
				}
				if err != nil && !errors.Is(err, schedule.ErrCompleted) {
					t.Errorf("operation %d: %v", index, err)
				}
			}
		})
		stored, runs := fixture.get(t, item.ID), fixture.history(t, item.ID)
		if completed := stored.Status == schedule.StatusCompleted; len(runs) > 1 || completed != (len(runs) == 1) {
			t.Fatalf("interleaved history %+v of %+v", runs, stored)
		}
	}

	for attempt := range 5 {
		item := fixture.create(t, delayedRequest(fmt.Sprintf("deleted-%d", attempt), time.Hour))
		fixture.makeDue(t, item.ID, time.Minute)
		runConcurrently(3, func(index int) {
			if index > 0 {
				fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions()).PollTriggers(t.Context())
				return
			}
			if err := fixture.service.Delete(t.Context(), fixture.owner, item.ID); err != nil {
				t.Error(err)
			}
		})
		before := len(fixture.history(t, item.ID))
		fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions()).PollTriggers(t.Context())
		if after := len(fixture.history(t, item.ID)); before > 1 || after != before {
			t.Fatalf("deletion raced with %d runs, then %d", before, after)
		}
	}
	integrationtest.AssertDatabaseInvariants(t, fixture.database)
}

func TestSuspendedTenantKeepsItsOnceSchedule(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
	item := fixture.create(t, delayedRequest("suspended", time.Hour))
	fixture.setOwnerStatus(t, tenant.StatusSuspended)
	due := fixture.makeDue(t, item.ID, 100*24*time.Hour)
	scheduler.PollTriggers(t.Context())
	if runs := fixture.history(t, item.ID); len(runs) != 0 {
		t.Fatalf("suspended tenant started %+v", runs)
	}
	fixture.setOwnerStatus(t, tenant.StatusActive)
	scheduler.PollTriggers(t.Context())
	scheduler.PollTriggers(t.Context())
	fixture.assertCompleted(t, item.ID, due)
}

func TestCompletedSchedulesCountAndListWithOtherTypes(t *testing.T) {
	options := schedule.DefaultServiceOptions()
	options.MaxPerTenant = 3
	fixture := newFixture(t, options)
	once := fixture.create(t, delayedRequest("once", time.Hour))
	cron := fixture.create(t, cronRequest("cron", schedule.OverlapSkip, schedule.MisfireSkip))
	interval := fixture.create(t, intervalRequest("interval", time.Hour))
	fixture.makeDue(t, once.ID, time.Hour)
	fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions()).PollTriggers(t.Context())

	listed := make(map[string]schedule.Schedule)
	query := schedule.Query{Limit: 1}
	for range 3 {
		page, err := fixture.service.List(t.Context(), fixture.owner, query)
		if err != nil || len(page.Items) != 1 {
			t.Fatalf("page: %+v, %v", page, err)
		}
		listed[page.Items[0].ID] = page.Items[0]
		query.AfterID = page.NextAfterID
	}
	if query.AfterID != "" || listed[once.ID].Status != schedule.StatusCompleted || listed[once.ID].RunAt == nil ||
		listed[cron.ID].RunAt != nil || listed[interval.ID].RunAt != nil || len(listed) != 3 {
		t.Fatalf("listed schedules: %+v", listed)
	}
	if _, _, err := fixture.service.Create(t.Context(), fixture.owner, delayedRequest("fourth", time.Hour)); !errors.Is(err, schedule.ErrLimitReached) {
		t.Fatalf("a completed schedule left the quota: %v", err)
	}
	if _, err := fixture.service.Get(t.Context(), fixture.other, once.ID); !errors.Is(err, schedule.ErrNotFound) {
		t.Fatalf("foreign read: %v", err)
	}
	if err := fixture.service.Delete(t.Context(), fixture.owner, once.ID); err != nil {
		t.Fatal(err)
	}
	fixture.create(t, delayedRequest("fourth", time.Hour))
}

// A terminal schedule reports its state even if the requested target is invalid,
// also when it becomes terminal while the target is being resolved.
func TestTerminalStatePrecedesTargetErrors(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
	targets := map[string]schedule.Update{
		"unavailable version": {Definition: &workflowrun.DefinitionReference{Name: workflowName, Version: 99}},
		"incompatible input":  {Input: []byte("[]")},
		"valid input":         {Input: []byte(`{"late":true}`)},
	}
	retarget := func(t *testing.T, id string, update schedule.Update, prepare preparerFunc) error {
		t.Helper()
		service, err := scheduleServiceFactory.NewPostgresService(fixture.database, prepare, schedule.DefaultServiceOptions())
		if err != nil {
			t.Fatal(err)
		}
		return second(service.Update(t.Context(), fixture.owner, id, update))
	}
	unused := func(context.Context, tenant.TenantContext, workflowrun.PrepareRequest) (workflowrun.Admission, error) {
		t.Error("resolved a target for a terminal schedule")
		return workflowrun.Admission{}, nil
	}

	completed := fixture.create(t, delayedRequest("completed", time.Hour))
	due := fixture.makeDue(t, completed.ID, time.Second)
	scheduler.PollTriggers(t.Context())
	fixture.assertCompleted(t, completed.ID, due)
	expired := fixture.create(t, intervalRequest("expired", time.Hour))
	integrationtest.ExecSQL(t, fixture.database, "UPDATE workflow_schedules SET ends_at = clock_timestamp() WHERE id = ?", expired.ID)
	pending := fixture.create(t, delayedRequest("ppending", time.Hour))

	for name, update := range targets {
		t.Run(name, func(t *testing.T) {
			if err := retarget(t, completed.ID, update, unused); !errors.Is(err, schedule.ErrCompleted) {
				t.Errorf("completed schedule: %v", err)
			}
			// The end has passed, but the scheduler has not stored it.
			if err := retarget(t, expired.ID, update, fixture.runs.Prepare); !errors.Is(err, schedule.ErrExpired) {
				t.Errorf("ended schedule: %v", err)
			}

			racing := fixture.create(t, delayedRequest(strings.ReplaceAll("racing "+name, " ", "-"), time.Hour))
			due := fixture.makeDue(t, racing.ID, time.Second)
			err := retarget(t, racing.ID, update, func(ctx context.Context, owner tenant.TenantContext, request workflowrun.PrepareRequest) (workflowrun.Admission, error) {
				scheduler.PollTriggers(ctx)
				return fixture.runs.Prepare(ctx, owner, request)
			})
			if !errors.Is(err, schedule.ErrCompleted) {
				t.Errorf("completed during the update: %v", err)
			}
			fixture.assertCompleted(t, racing.ID, due)
		})
	}

	// A schedule that can still change keeps the target's own error.
	if err := retarget(t, pending.ID, targets["unavailable version"], fixture.runs.Prepare); !errors.Is(err, workflowdefinition.ErrNotFound) {
		t.Errorf("ppending schedule: %v", err)
	}
	if stored := fixture.get(t, pending.ID); !reflect.DeepEqual(stored, pending) {
		t.Errorf("a rejected target changed the schedule: %+v", stored)
	}
}
