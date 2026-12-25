//go:build integration

package postgres_test

import (
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/schedule"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

func TestScheduleCreationReplayAndTenantIsolation(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	request := cronRequest("same-key", schedule.OverlapSkip, schedule.MisfireSkip)
	item := fixture.create(t, request)
	if item.Status != schedule.StatusActive || item.Cron.Timezone != "UTC" || item.NextRunAt == nil || item.LastRunID != "" {
		t.Fatalf("created schedule: %+v", item)
	}

	// Defaults resolve before comparison, so omitting them is the same request.
	request.Timing.Overlap, request.Timing.Misfire = nil, nil
	if replay, created, err := fixture.service.Create(t.Context(), fixture.owner, request); err != nil || created || replay.ID != item.ID {
		t.Fatalf("replay: %+v, %t, %v", replay, created, err)
	}
	request.Name = "different"
	if _, _, err := fixture.service.Create(t.Context(), fixture.owner, request); !errors.Is(err, schedule.ErrConflict) {
		t.Fatalf("conflicting replay: %v", err)
	}
	if foreign, created, err := fixture.service.Create(t.Context(), fixture.other, request); err != nil || !created || foreign.ID == item.ID {
		t.Fatalf("same key for another tenant: %+v, %t, %v", foreign, created, err)
	}

	for name, err := range map[string]error{
		"get":    second(fixture.service.Get(t.Context(), fixture.other, item.ID)),
		"update": second(fixture.service.Update(t.Context(), fixture.other, item.ID, schedule.Update{Name: new("stolen")})),
		"pause":  second(fixture.service.Pause(t.Context(), fixture.other, item.ID)),
		"resume": second(fixture.service.Resume(t.Context(), fixture.other, item.ID)),
		"delete": fixture.service.Delete(t.Context(), fixture.other, item.ID),
	} {
		if !errors.Is(err, schedule.ErrNotFound) {
			t.Errorf("cross-tenant %s: %v", name, err)
		}
	}

	missing := request
	missing.Key, missing.Definition.Version = "missing-version", 9
	if _, _, err := fixture.service.Create(t.Context(), fixture.owner, missing); !errors.Is(err, workflowdefinition.ErrNotFound) {
		t.Fatalf("missing version: %v", err)
	}
	invalid := request
	invalid.Key, invalid.Input = "invalid-input", []byte("[]")
	if _, _, err := fixture.service.Create(t.Context(), fixture.owner, invalid); !errors.Is(err, workflowrun.ErrInvalidInput) {
		t.Fatalf("invalid input: %v", err)
	}
	invalid.Input, invalid.EndsAt = []byte("{}"), new(time.Now().Add(-time.Hour))
	if _, _, err := fixture.service.Create(t.Context(), fixture.owner, invalid); !errors.Is(err, schedule.ErrInvalidRequest) {
		t.Fatalf("ended window: %v", err)
	}
}

func second[T any](_ T, err error) error { return err }

func TestSchedulePagination(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	for index := range 3 {
		fixture.create(t, intervalRequest(fmt.Sprintf("page-%d", index), time.Hour))
	}
	first, err := fixture.service.List(t.Context(), fixture.owner, schedule.Query{Limit: 2})
	if err != nil || len(first.Items) != 2 || first.NextAfterID != first.Items[1].ID {
		t.Fatalf("first page: %+v, %v", first, err)
	}
	last, err := fixture.service.List(t.Context(), fixture.owner, schedule.Query{AfterID: first.NextAfterID})
	if err != nil || len(last.Items) != 1 || last.NextAfterID != "" {
		t.Fatalf("last page: %+v, %v", last, err)
	}
	if foreign, err := fixture.service.List(t.Context(), fixture.other, schedule.Query{}); err != nil || len(foreign.Items) != 0 {
		t.Fatalf("foreign page: %+v, %v", foreign, err)
	}
}

func TestConcurrentCreationCannotExceedTenantLimit(t *testing.T) {
	options := schedule.DefaultServiceOptions()
	options.MaxPerTenant = 3
	fixture := newFixture(t, options)
	paused := fixture.create(t, intervalRequest("paused", time.Hour))
	if _, err := fixture.service.Pause(t.Context(), fixture.owner, paused.ID); err != nil {
		t.Fatal(err)
	}

	var created, limited atomic.Int64
	runConcurrently(8, func(index int) {
		_, inserted, err := fixture.service.Create(t.Context(), fixture.owner, intervalRequest(fmt.Sprintf("race-%d", index), time.Hour))
		switch {
		case err == nil && inserted:
			created.Add(1)
		case errors.Is(err, schedule.ErrLimitReached):
			limited.Add(1)
		default:
			t.Errorf("concurrent create: %t, %v", inserted, err)
		}
	})
	if created.Load() != 2 || limited.Load() != 6 {
		t.Fatalf("created %d and limited %d", created.Load(), limited.Load())
	}
	if _, inserted, err := fixture.service.Create(t.Context(), fixture.owner, intervalRequest("paused", time.Hour)); err != nil || inserted {
		t.Fatalf("replay at the limit: %t, %v", inserted, err)
	}
	if _, _, err := fixture.service.Create(t.Context(), fixture.other, intervalRequest("other", time.Hour)); err != nil {
		t.Fatalf("another tenant at the limit: %v", err)
	}
	if err := fixture.service.Delete(t.Context(), fixture.owner, paused.ID); err != nil {
		t.Fatal(err)
	}
	fixture.create(t, intervalRequest("replacement", time.Hour))
}

func TestConcurrentReplayCreatesOneSchedule(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	var created atomic.Int64
	runConcurrently(6, func(int) {
		_, inserted, err := fixture.service.Create(t.Context(), fixture.owner, intervalRequest("same", time.Hour))
		if err != nil {
			t.Error(err)
		}
		if inserted {
			created.Add(1)
		}
	})
	if created.Load() != 1 {
		t.Fatalf("created %d schedules for one key", created.Load())
	}
}

func TestScheduleUpdatesAndIdempotentLifecycle(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	fixture.registerVersion(t, fixture.owner, "second", `{"type":"object","required":["id"]}`)
	request := intervalRequest("update", time.Hour)
	request.Definition.Version = 1
	request.Timing.InitialDelay = new(30 * time.Minute)
	item := fixture.create(t, request)

	update := func(change schedule.Update) (schedule.Schedule, error) {
		return fixture.service.Update(t.Context(), fixture.owner, item.ID, change)
	}
	if _, err := update(schedule.Update{Definition: &workflowrun.DefinitionReference{Name: workflowName}}); !errors.Is(err, workflowrun.ErrInvalidInput) {
		t.Fatalf("retarget without matching input: %v", err)
	}
	changed, err := update(schedule.Update{Definition: &workflowrun.DefinitionReference{Name: workflowName}, Input: []byte(`{"id":1}`)})
	if err != nil || changed.Definition.Version != workflowrun.LatestVersion || !changed.NextRunAt.Equal(*item.NextRunAt) {
		t.Fatalf("retarget: %+v, %v", changed, err)
	}
	if stored := fixture.get(t, item.ID); string(stored.Input) != `{"id":1}` || stored.Definition != changed.Definition {
		t.Fatalf("stored update: %+v", stored)
	}
	for name, change := range map[string]schedule.Update{
		"workflow name": {Definition: &workflowrun.DefinitionReference{Name: "another.flow"}},
		"cron field":    {Timing: schedule.Timing{Timezone: new("UTC")}},
		"short":         {Timing: schedule.Timing{Interval: new(time.Millisecond)}},
	} {
		if _, err := update(change); !errors.Is(err, schedule.ErrInvalidRequest) {
			t.Errorf("%s update: %v", name, err)
		}
	}
	if _, err := update(schedule.Update{Timing: schedule.Timing{InitialDelay: new(time.Duration(0))}}); !errors.Is(err, schedule.ErrActivated) {
		t.Fatalf("initial delay after activation: %v", err)
	}

	paused, err := fixture.service.Pause(t.Context(), fixture.owner, item.ID)
	if err != nil || paused.Status != schedule.StatusPaused || paused.NextRunAt != nil {
		t.Fatalf("pause: %+v, %v", paused, err)
	}
	if again, err := fixture.service.Pause(t.Context(), fixture.owner, item.ID); err != nil || !again.UpdatedAt.Equal(paused.UpdatedAt) {
		t.Fatalf("repeated pause: %+v, %v", again, err)
	}
	if still, err := update(schedule.Update{Timing: schedule.Timing{Interval: new(2 * time.Hour)}}); err != nil || still.NextRunAt != nil {
		t.Fatalf("update while paused: %+v, %v", still, err)
	}
	resumed, err := fixture.service.Resume(t.Context(), fixture.owner, item.ID)
	if err != nil || resumed.Status != schedule.StatusActive || !resumed.NextRunAt.Equal(resumed.UpdatedAt.Add(2*time.Hour)) {
		t.Fatalf("resume: %+v, %v", resumed, err)
	}
	if again, err := fixture.service.Resume(t.Context(), fixture.owner, item.ID); err != nil || !again.NextRunAt.Equal(*resumed.NextRunAt) {
		t.Fatalf("repeated resume: %+v, %v", again, err)
	}
}

func TestEndedSchedulesExpireInEveryState(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
	end := func(key string) schedule.Schedule {
		request := intervalRequest(key, time.Hour)
		request.EndsAt = new(time.Now().Add(time.Hour))
		return fixture.create(t, request)
	}
	waiting := end("waiting")
	scheduler.PollTriggers(t.Context())
	due, paused := end("due"), end("paused")
	if _, err := fixture.service.Pause(t.Context(), fixture.owner, paused.ID); err != nil {
		t.Fatal(err)
	}
	integrationtest.ExecSQL(t, fixture.database, "UPDATE workflow_schedules SET ends_at = clock_timestamp()")

	// The boundary applies before the scheduler persists the expired status.
	if _, err := fixture.service.Resume(t.Context(), fixture.owner, paused.ID); !errors.Is(err, schedule.ErrExpired) {
		t.Fatalf("resume at the end boundary: %v", err)
	}
	scheduler.PollTriggers(t.Context())
	for _, item := range []schedule.Schedule{waiting, due, paused} {
		stored := fixture.get(t, item.ID)
		if stored.Status != schedule.StatusExpired || stored.NextRunAt != nil {
			t.Errorf("ended schedule: %+v", stored)
		}
		if _, err := fixture.service.Update(t.Context(), fixture.owner, item.ID, schedule.Update{EndsAt: schedule.Boundary{Supplied: true}}); !errors.Is(err, schedule.ErrExpired) {
			t.Errorf("revived expired schedule: %v", err)
		}
	}
	if runs := fixture.history(t, waiting.ID); len(runs) != 1 || runs[0].Status != workflowrun.Running {
		t.Fatalf("expiry changed an active run: %+v", runs)
	}
	if runs := fixture.history(t, due.ID); len(runs) != 0 {
		t.Fatalf("triggered after the end: %+v", runs)
	}
	if err := fixture.service.Delete(t.Context(), fixture.owner, due.ID); err != nil {
		t.Fatalf("delete expired schedule: %v", err)
	}
}

func TestPausedCronUpdatesValidateTiming(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	scheduler := fixture.newScheduler(t, fixture.runs, schedule.DefaultSchedulerOptions())
	item := fixture.create(t, cronRequest("paused-cron", schedule.OverlapSkip, schedule.MisfireFireOnce))
	if _, err := fixture.service.Pause(t.Context(), fixture.owner, item.ID); err != nil {
		t.Fatal(err)
	}
	paused := fixture.get(t, item.ID)
	for name, timing := range map[string]schedule.Timing{
		"syntax":        {CronExpression: new("0 0 * *")},
		"descriptor":    {CronExpression: new("@daily")},
		"unsatisfiable": {CronExpression: new("0 9 30 2 *")},
		"timezone":      {Timezone: new("Mars/Olympus")},
	} {
		if _, err := fixture.service.Update(t.Context(), fixture.owner, item.ID, schedule.Update{Name: new("renamed"), Timing: timing}); !errors.Is(err, schedule.ErrInvalidCron) {
			t.Errorf("%s update: %v", name, err)
		}
		if stored := fixture.get(t, item.ID); !reflect.DeepEqual(stored, paused) {
			t.Errorf("%s update changed the schedule: %+v", name, stored)
		}
	}

	// Separate updates merge under the lock and take effect on resume.
	for _, timing := range []schedule.Timing{{CronExpression: new("30 6 * * *")}, {Timezone: new("Asia/Kolkata")}} {
		changed, err := fixture.service.Update(t.Context(), fixture.owner, item.ID, schedule.Update{Timing: timing})
		if err != nil || changed.Status != schedule.StatusPaused || changed.NextRunAt != nil {
			t.Fatalf("valid paused update: %+v, %v", changed, err)
		}
	}
	scheduler.PollTriggers(t.Context())
	if runs := fixture.history(t, item.ID); len(runs) != 0 {
		t.Fatalf("a paused update created runs: %+v", runs)
	}
	resumed, err := fixture.service.Resume(t.Context(), fixture.owner, item.ID)
	if err != nil || resumed.NextRunAt.Format("15:04:05") != "01:00:00" || !resumed.NextRunAt.After(resumed.UpdatedAt) ||
		resumed.NextRunAt.Sub(resumed.UpdatedAt) > 24*time.Hour {
		t.Fatalf("resumed schedule: %+v, %v", resumed, err)
	}
}
