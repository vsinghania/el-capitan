//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/schedule"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

func TestReplicasCreateOneRunPerOccurrence(t *testing.T) {
	options := schedule.DefaultSchedulerOptions()
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	due := make(map[string]time.Time)
	for index := range 6 {
		cron := fixture.create(t, cronRequest(fmt.Sprintf("cron-%d", index), schedule.OverlapAllow, schedule.MisfireSkip))
		due[cron.ID] = fixture.makeDue(t, cron.ID, time.Second)
		interval := fixture.create(t, intervalRequest(fmt.Sprintf("interval-%d", index), time.Hour))
		due[interval.ID] = *interval.NextRunAt
	}
	runConcurrently(4, func(int) {
		scheduler := fixture.newScheduler(t, fixture.runs, options)
		for range 3 {
			scheduler.PollTriggers(t.Context())
			scheduler.PollReconciliation(t.Context())
		}
	})
	for id, scheduledAt := range due {
		runs, stored := fixture.history(t, id), fixture.get(t, id)
		if len(runs) != 1 || runs[0].Schedule == nil || !runs[0].Schedule.ScheduledAt.Equal(scheduledAt) ||
			runs[0].Schedule.ScheduleID != id || stored.LastRunID != runs[0].ID {
			t.Fatalf("occurrence %v: runs %+v, schedule %+v", scheduledAt, runs, stored)
		}
		if waiting := stored.NextRunAt == nil; waiting != (stored.Type == schedule.TypeInterval) {
			t.Fatalf("advanced schedule: %+v", stored)
		}
	}
	integrationtest.AssertDatabaseInvariants(t, fixture.database)
}

func TestTriggerRollsBackRunWithScheduleAdvancement(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
	item := fixture.create(t, cronRequest("rollback", schedule.OverlapSkip, schedule.MisfireSkip))
	due := fixture.makeDue(t, item.ID, time.Second)

	// The run, node, task and dispatch inserts succeed before this rejects
	// the schedule update in the same transaction.
	integrationtest.ExecSQL(t, fixture.database, "ALTER TABLE workflow_schedules ADD CONSTRAINT reject_test_advance CHECK (last_run_id IS NULL)")
	scheduler.PollTriggers(t.Context())
	var runs, tasks, dispatches int
	countRows := func() {
		t.Helper()
		err := fixture.database.ORM().Raw("SELECT (SELECT count(*) FROM workflow_runs), (SELECT count(*) FROM tasks), (SELECT count(*) FROM outbox)").
			Row().Scan(&runs, &tasks, &dispatches)
		if err != nil {
			t.Fatal(err)
		}
	}
	countRows()
	stored := fixture.get(t, item.ID)
	if runs+tasks+dispatches != 0 || !stored.NextRunAt.Equal(due) || stored.LastRunID != "" || stored.FailureCount != 1 {
		t.Fatalf("rolled back trigger left %d runs, %d tasks, %d dispatches and %+v", runs, tasks, dispatches, stored)
	}

	integrationtest.ExecSQL(t, fixture.database, "ALTER TABLE workflow_schedules DROP CONSTRAINT reject_test_advance")
	integrationtest.ExecSQL(t, fixture.database, "UPDATE workflow_schedules SET retry_at = clock_timestamp()")
	scheduler.PollTriggers(t.Context())
	countRows()
	if stored = fixture.get(t, item.ID); runs != 1 || tasks != 1 || dispatches != 1 || stored.LastRunID == "" || stored.FailureCount != 0 {
		t.Fatalf("retry committed %d runs, %d tasks, %d dispatches and %+v", runs, tasks, dispatches, stored)
	}

	// A repeated occurrence resolves to the committed run.
	integrationtest.ExecSQL(t, fixture.database, "UPDATE workflow_runs SET status = 'failed', error_code = 'task_failed', finished_at = clock_timestamp()")
	integrationtest.ExecSQL(t, fixture.database, "UPDATE workflow_schedules SET next_run_at = ?", due)
	scheduler.PollTriggers(t.Context())
	countRows()
	if repeated := fixture.get(t, item.ID); runs != 1 || repeated.LastRunID != stored.LastRunID || !repeated.NextRunAt.After(due) {
		t.Fatalf("duplicate occurrence: %d runs, %+v", runs, repeated)
	}
}

func TestOverlapConsidersEveryRunOfTheSchedule(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
	item := fixture.create(t, cronRequest("overlap", schedule.OverlapAllow, schedule.MisfireSkip))
	trigger := func() int {
		t.Helper()
		fixture.makeDue(t, item.ID, time.Second)
		scheduler.PollTriggers(t.Context())
		return len(fixture.history(t, item.ID))
	}
	if trigger() != 1 || trigger() != 2 {
		t.Fatal("overlap allow did not create concurrent runs")
	}
	if _, err := fixture.service.Update(t.Context(), fixture.owner, item.ID, schedule.Update{Timing: schedule.Timing{Overlap: new(schedule.OverlapSkip)}}); err != nil {
		t.Fatal(err)
	}
	now := integrationtest.DatabaseTime(t, fixture.database)
	fixture.finishRun(t, fixture.get(t, item.ID).LastRunID, workflowrun.Succeeded, now)
	if trigger() != 2 {
		t.Fatal("an older active run did not cause an overlap skip")
	}
	for _, run := range fixture.history(t, item.ID) {
		if run.Status == workflowrun.Running {
			fixture.finishRun(t, run.ID, workflowrun.Failed, now)
		}
	}

	// Manual runs and other schedules of the same workflow do not overlap.
	manual, _, err := fixture.runs.Submit(t.Context(), fixture.owner, workflowrun.SubmitRequest{
		Key:        "manual",
		Definition: &workflowrun.DefinitionReference{Name: workflowName, Version: 1},
		Input:      []byte("{}"),
	})
	if err != nil || manual.Schedule != nil {
		t.Fatalf("manual run: %+v, %v", manual, err)
	}
	fixture.create(t, intervalRequest("other-schedule", time.Hour))
	if trigger() != 3 {
		t.Fatal("an unrelated run caused an overlap skip")
	}
}

func TestVersionSelectionAndPermanentFailureRecovery(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
	latest := fixture.create(t, cronRequest("latest", schedule.OverlapAllow, schedule.MisfireSkip))
	pinnedRequest := cronRequest("pinned", schedule.OverlapAllow, schedule.MisfireSkip)
	pinnedRequest.Definition.Version = 1
	pinned := fixture.create(t, pinnedRequest)
	triggerBoth := func() {
		t.Helper()
		fixture.makeDue(t, pinned.ID, time.Second)
		if fixture.get(t, latest.ID).Status == schedule.StatusActive {
			fixture.makeDue(t, latest.ID, time.Second)
		}
		scheduler.PollTriggers(t.Context())
	}
	triggerBoth()
	fixture.registerVersion(t, fixture.owner, "second", `true`)
	triggerBoth()
	versions := func(id string) (selected []int64) {
		for _, run := range fixture.history(t, id) {
			selected = append(selected, run.Definition.Version)
		}
		return selected
	}
	if got := fmt.Sprint(versions(latest.ID), versions(pinned.ID)); got != "[1 2] [1 1]" {
		t.Fatalf("resolved versions: %s", got)
	}

	fixture.registerVersion(t, fixture.owner, "third", `{"type":"object","required":["id"]}`)
	triggerBoth()
	stored := fixture.get(t, latest.ID)
	if stored.Status != schedule.StatusPaused || stored.LastError != schedule.FailureInvalidInput || stored.NextRunAt != nil || len(versions(latest.ID)) != 2 {
		t.Fatalf("permanent failure: %+v", stored)
	}
	if len(versions(pinned.ID)) != 3 {
		t.Fatal("one schedule's failure blocked another")
	}
	corrected, err := fixture.service.Update(t.Context(), fixture.owner, latest.ID, schedule.Update{Input: []byte(`{"id":1}`)})
	if err != nil || corrected.Status != schedule.StatusPaused || corrected.LastError != "" {
		t.Fatalf("corrected input: %+v, %v", corrected, err)
	}
	if _, err := fixture.service.Resume(t.Context(), fixture.owner, latest.ID); err != nil {
		t.Fatal(err)
	}
	triggerBoth()
	runs := fixture.history(t, latest.ID)
	first, err := fixture.runs.GetRun(t.Context(), fixture.owner, runs[0].ID)
	if err != nil || len(runs) != 3 || runs[2].Definition.Version != 3 || string(first.Input) != "{}" {
		t.Fatalf("recovered schedule: %+v, first run %+v, %v", runs, first, err)
	}
}

func TestIntervalWaitsForEachTerminalOutcome(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
	item := fixture.create(t, intervalRequest("interval", time.Hour))
	for index, status := range []workflowrun.Status{workflowrun.Succeeded, workflowrun.Failed} {
		scheduler.PollTriggers(t.Context())
		scheduler.PollReconciliation(t.Context())
		stored := fixture.get(t, item.ID)
		if stored.NextRunAt != nil || len(fixture.history(t, item.ID)) != index+1 {
			t.Fatalf("active run %d: %+v", index, stored)
		}

		// Observed two hours late, the next run is already overdue. It is due
		// from the terminal time and fires once.
		finishedAt := integrationtest.DatabaseTime(t, fixture.database).Add(-2 * time.Hour)
		fixture.finishRun(t, stored.LastRunID, status, finishedAt)
		runConcurrently(3, func(int) { scheduler.PollReconciliation(t.Context()) })
		if stored = fixture.get(t, item.ID); !stored.NextRunAt.Equal(finishedAt.Add(time.Hour)) || stored.Status != schedule.StatusActive {
			t.Fatalf("reconciled %s run: %+v", status, stored)
		}
	}
	scheduler.PollTriggers(t.Context())
	scheduler.PollTriggers(t.Context())
	if runs := fixture.history(t, item.ID); len(runs) != 3 {
		t.Fatalf("overdue interval created %d runs", len(runs))
	}
}

func TestPauseAndResumeAroundAnActiveIntervalRun(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
	item := fixture.create(t, intervalRequest("pause", time.Hour))
	scheduler.PollTriggers(t.Context())
	pause := func() {
		t.Helper()
		if _, err := fixture.service.Pause(t.Context(), fixture.owner, item.ID); err != nil {
			t.Fatal(err)
		}
	}
	pause()
	if runs := fixture.history(t, item.ID); len(runs) != 1 || runs[0].Status != workflowrun.Running {
		t.Fatalf("pause changed the active run: %+v", runs)
	}
	if resumed, err := fixture.service.Resume(t.Context(), fixture.owner, item.ID); err != nil || resumed.NextRunAt != nil {
		t.Fatalf("resume with an active run: %+v, %v", resumed, err)
	}
	pause()
	finishedAt := integrationtest.DatabaseTime(t, fixture.database).Add(-3 * time.Hour)
	fixture.finishRun(t, fixture.get(t, item.ID).LastRunID, workflowrun.Succeeded, finishedAt)
	scheduler.PollReconciliation(t.Context())
	if stored := fixture.get(t, item.ID); stored.Status != schedule.StatusPaused || stored.NextRunAt != nil {
		t.Fatalf("reconciliation changed a paused schedule: %+v", stored)
	}
	resumed, err := fixture.service.Resume(t.Context(), fixture.owner, item.ID)
	if err != nil || !resumed.NextRunAt.Equal(resumed.UpdatedAt.Add(time.Hour)) {
		t.Fatalf("resume after completion: %+v, %v", resumed, err)
	}
}

func TestSchedulerSkipsALockedScheduleAndHonorsTheCommittedPause(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
	locked := fixture.create(t, intervalRequest("locked", time.Hour))
	free := fixture.create(t, intervalRequest("free", time.Hour))

	transaction := fixture.database.ORM().WithContext(t.Context()).Begin()
	defer transaction.Rollback()
	if err := transaction.Exec("UPDATE workflow_schedules SET status = 'paused', next_run_at = NULL WHERE id = ?", locked.ID).Error; err != nil {
		t.Fatal(err)
	}
	scheduler.PollTriggers(t.Context())
	if len(fixture.history(t, free.ID)) != 1 || len(fixture.history(t, locked.ID)) != 0 {
		t.Fatal("a locked schedule was triggered or blocked another schedule")
	}
	if err := transaction.Commit().Error; err != nil {
		t.Fatal(err)
	}
	scheduler.PollTriggers(t.Context())
	if len(fixture.history(t, locked.ID)) != 0 {
		t.Fatal("a paused schedule was triggered")
	}
}

func TestConcurrentLifecycleAndTriggersKeepOneSerialHistory(t *testing.T) {
	options := schedule.DefaultSchedulerOptions()
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	item := fixture.create(t, cronRequest("busy", schedule.OverlapSkip, schedule.MisfireFireOnce))
	ctx := t.Context()
	runConcurrently(6, func(index int) {
		scheduler := fixture.newScheduler(t, fixture.runs, options)
		for round := range 15 {
			var err error
			switch index {
			case 0:
				_, err = fixture.service.Pause(ctx, fixture.owner, item.ID)
			case 1:
				_, err = fixture.service.Resume(ctx, fixture.owner, item.ID)
			case 2:
				_, err = fixture.service.Update(ctx, fixture.owner, item.ID, schedule.Update{Input: fmt.Appendf(nil, `{"round":%d}`, round)})
			case 3:
				err = fixture.database.ORM().WithContext(ctx).
					Exec("UPDATE workflow_schedules SET next_run_at = clock_timestamp() WHERE id = ? AND status = 'active'", item.ID).Error
			default:
				scheduler.PollTriggers(ctx)
			}
			if err != nil {
				t.Errorf("operation %d: %v", index, err)
			}
		}
	})
	// The overlap policy permits one active run however transitions interleave.
	if runs := fixture.history(t, item.ID); len(runs) > 1 || len(runs) == 1 && fixture.get(t, item.ID).LastRunID != runs[0].ID {
		t.Fatalf("interleaved history: %+v", runs)
	}

	runConcurrently(2, func(index int) {
		if index == 0 {
			fixture.newScheduler(t, fixture.runs, options).PollTriggers(ctx)
			return
		}
		if err := fixture.service.Delete(ctx, fixture.owner, item.ID); err != nil {
			t.Error(err)
		}
	})
	integrationtest.AssertDatabaseInvariants(t, fixture.database)
}

func TestDeferredAdmissionRecoversWithoutStarvingOthers(t *testing.T) {
	options := schedule.DefaultSchedulerOptions()
	options.TriggerBatchSize = 1
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	limited := true
	runs := preparerFunc(func(ctx context.Context, owner tenant.TenantContext, request workflowrun.PrepareRequest) (workflowrun.Admission, error) {
		if limited && string(request.Input) == `{"limited":true}` {
			return workflowrun.Admission{}, workflowrun.ErrAdmissionLimited
		}
		return fixture.runs.Prepare(ctx, owner, request)
	})
	scheduler := fixture.newScheduler(t, runs, options)
	request := intervalRequest("limited", time.Hour)
	request.Input = []byte(`{"limited":true}`)
	first := fixture.create(t, request)
	second := fixture.create(t, intervalRequest("healthy", time.Hour))

	scheduler.PollTriggers(t.Context())
	scheduler.PollTriggers(t.Context())
	deferred := fixture.get(t, first.ID)
	if deferred.Status != schedule.StatusActive || !deferred.NextRunAt.Equal(*first.NextRunAt) || deferred.FailureCount == 0 {
		t.Fatalf("deferred schedule: %+v", deferred)
	}
	if len(fixture.history(t, second.ID)) != 1 {
		t.Fatal("a deferred schedule starved a healthy one")
	}

	limited = false
	integrationtest.ExecSQL(t, fixture.database, "UPDATE workflow_schedules SET retry_at = clock_timestamp() WHERE id = ?", first.ID)
	scheduler.PollTriggers(t.Context())
	recovered := fixture.history(t, first.ID)
	if len(recovered) != 1 || !recovered[0].Schedule.ScheduledAt.Equal(*first.NextRunAt) || fixture.get(t, first.ID).FailureCount != 0 {
		t.Fatalf("recovered schedule: %+v", recovered)
	}
}

func TestDeletionPreservesHistoryAndIntervalRunsCannotDisappear(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
	item := fixture.create(t, intervalRequest("history", time.Hour))
	scheduler.PollTriggers(t.Context())

	// A bare run row isolates the schedule's reference from its graph.
	integrationtest.ExecSQL(t, fixture.database, `
		INSERT INTO workflow_runs (id, tenant_id, submission_key, submission_fingerprint, definition_version_id, definition_content_hash,
		    input, input_schema, output_schema, output_mapping, status, correlation_id, created_at, updated_at)
		SELECT 'bare-run', tenant_id, 'bare', repeat('a', 64), definition_version_id, definition_content_hash,
		    input, input_schema, output_schema, output_mapping, status, correlation_id, created_at, updated_at
		FROM workflow_runs`)
	original := fixture.get(t, item.ID).LastRunID
	integrationtest.ExecSQL(t, fixture.database, "UPDATE workflow_schedules SET last_run_id = 'bare-run'")
	err := fixture.database.ORM().Exec("DELETE FROM workflow_runs WHERE id = 'bare-run'").Error
	var rejected *pgconn.PgError
	if !errors.As(err, &rejected) || rejected.Code != "23503" || rejected.TableName != "workflow_schedules" {
		t.Fatalf("deleting a referenced run: %v", err)
	}

	if err := fixture.service.Delete(t.Context(), fixture.owner, item.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.service.Get(t.Context(), fixture.owner, item.ID); !errors.Is(err, schedule.ErrNotFound) {
		t.Fatalf("get deleted schedule: %v", err)
	}
	runs := fixture.history(t, item.ID)
	if len(runs) != 1 || runs[0].ID != original || runs[0].Status != workflowrun.Running || runs[0].Schedule.ScheduleID != item.ID {
		t.Fatalf("history after deletion: %+v", runs)
	}
	integrationtest.ExecSQL(t, fixture.database, "DELETE FROM workflow_runs WHERE id = 'bare-run'")
}
