//go:build integration

package postgres_test

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/schedule"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

func TestIntervalUpdateRestartsFromAnUnreconciledCompletion(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
	item := fixture.create(t, intervalRequest("unreconciled", time.Hour))
	scheduler.PollTriggers(t.Context())
	finishedAt := integrationtest.DatabaseTime(t, fixture.database).Add(-10 * time.Minute)
	fixture.finishRun(t, fixture.get(t, item.ID).LastRunID, workflowrun.Succeeded, finishedAt)

	// Other edits leave the completed run for reconciliation.
	renamed, err := fixture.service.Update(t.Context(), fixture.owner, item.ID, schedule.Update{
		Name:   new("renamed"),
		Input:  []byte(`{"a":1}`),
		Timing: schedule.Timing{Interval: new(time.Hour)},
	})
	if err != nil || renamed.NextRunAt != nil {
		t.Fatalf("configuration update: %+v, %v", renamed, err)
	}

	changed, err := fixture.service.Update(t.Context(), fixture.owner, item.ID, schedule.Update{Timing: schedule.Timing{Interval: new(5 * time.Minute)}})
	if err != nil {
		t.Fatal(err)
	}
	scheduler.PollReconciliation(t.Context())
	scheduler.PollTriggers(t.Context())
	stored := fixture.get(t, item.ID)
	if stored.NextRunAt == nil || !stored.NextRunAt.Equal(changed.UpdatedAt.Add(5*time.Minute)) || len(fixture.history(t, item.ID)) != 1 {
		t.Fatalf("next run after an update at %v: %+v", changed.UpdatedAt, stored)
	}
}

func TestIntervalConfigurationUpdateKeepsTheCompletionTime(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
	item := fixture.create(t, intervalRequest("configuration", time.Hour))
	scheduler.PollTriggers(t.Context())
	finishedAt := integrationtest.DatabaseTime(t, fixture.database).Add(-10 * time.Minute)
	fixture.finishRun(t, fixture.get(t, item.ID).LastRunID, workflowrun.Failed, finishedAt)
	if _, err := fixture.service.Update(t.Context(), fixture.owner, item.ID, schedule.Update{Name: new("renamed")}); err != nil {
		t.Fatal(err)
	}
	scheduler.PollReconciliation(t.Context())
	if stored := fixture.get(t, item.ID); !stored.NextRunAt.Equal(finishedAt.Add(time.Hour)) {
		t.Fatalf("a name change moved the delay: %+v", stored)
	}
}

// A completion that commits after the update is measured from its terminal time.
func TestIntervalUpdateWaitsForAnUncommittedCompletion(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
	item := fixture.create(t, intervalRequest("uncommitted", time.Hour))
	scheduler.PollTriggers(t.Context())

	completion := fixture.database.ORM().WithContext(t.Context()).Begin()
	defer completion.Rollback()
	var finishedAt time.Time
	err := completion.Raw(`
		UPDATE workflow_runs
		SET status = 'succeeded', result = 'null', finished_at = clock_timestamp(), updated_at = clock_timestamp()
		WHERE id = ?
		RETURNING finished_at
	`, fixture.get(t, item.ID).LastRunID).Row().Scan(&finishedAt)
	if err != nil {
		t.Fatal(err)
	}
	waiting, err := fixture.service.Update(t.Context(), fixture.owner, item.ID, schedule.Update{Timing: schedule.Timing{Interval: new(2 * time.Hour)}})
	if err != nil || waiting.NextRunAt != nil {
		t.Fatalf("update during a completion: %+v, %v", waiting, err)
	}
	if err := completion.Commit().Error; err != nil {
		t.Fatal(err)
	}
	scheduler.PollReconciliation(t.Context())
	if stored := fixture.get(t, item.ID); !stored.NextRunAt.Equal(finishedAt.Add(2 * time.Hour)) {
		t.Fatalf("delay after a run finished at %v: %+v", finishedAt, stored)
	}
}

func TestIntervalUpdateAndReconciliationCommute(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
	item := fixture.create(t, intervalRequest("commute", time.Hour))
	for round := range 12 {
		if round > 0 {
			fixture.makeDue(t, item.ID, time.Second)
		}
		scheduler.PollTriggers(t.Context())
		finishedAt := integrationtest.DatabaseTime(t, fixture.database).Add(-10 * time.Minute)
		fixture.finishRun(t, fixture.get(t, item.ID).LastRunID, workflowrun.Succeeded, finishedAt)

		every := time.Duration(round+2) * time.Hour
		var updated schedule.Schedule
		runConcurrently(3, func(index int) {
			if index != 0 {
				scheduler.PollReconciliation(t.Context())
				return
			}
			var err error
			if updated, err = fixture.service.Update(t.Context(), fixture.owner, item.ID, schedule.Update{Timing: schedule.Timing{Interval: &every}}); err != nil {
				t.Error(err)
			}
		})
		scheduler.PollReconciliation(t.Context())
		stored := fixture.get(t, item.ID)
		if stored.NextRunAt == nil || !stored.NextRunAt.Equal(updated.UpdatedAt.Add(every)) || len(fixture.history(t, item.ID)) != round+1 {
			t.Fatalf("round %d updated at %v: %+v", round, updated.UpdatedAt, stored)
		}
	}
}

func TestIntervalUpdateReportsAMissingRunAsAnIntegrityError(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
	item := fixture.create(t, intervalRequest("missing-run", time.Hour))
	scheduler.PollTriggers(t.Context())
	integrationtest.ExecSQL(t, fixture.database, "ALTER TABLE workflow_schedules DROP CONSTRAINT workflow_schedules_tenant_id_last_run_id_fkey")
	integrationtest.ExecSQL(t, fixture.database, "UPDATE workflow_schedules SET last_run_id = 'missing'")
	before := fixture.get(t, item.ID)
	_, err := fixture.service.Update(t.Context(), fixture.owner, item.ID, schedule.Update{Timing: schedule.Timing{Interval: new(time.Minute)}})
	if err == nil || errors.Is(err, schedule.ErrNotFound) {
		t.Fatalf("update with a missing run: %v", err)
	}
	if stored := fixture.get(t, item.ID); !reflect.DeepEqual(stored, before) {
		t.Fatalf("a rejected update changed the schedule: %+v", stored)
	}
}
