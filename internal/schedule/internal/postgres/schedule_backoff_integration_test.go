//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/schedule"
	"github.com/vsinghania/el-capitan/internal/schedule/internal/postgres"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

func TestStaleCandidateHonorsAnotherReplicasBackoff(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	competitor := fixture.failingScheduler(t)
	item := fixture.create(t, cronRequest("stale", schedule.OverlapSkip, schedule.MisfireSkip))
	due := fixture.makeDue(t, item.ID, time.Second)

	compete := true
	scheduler := fixture.newScheduler(t, preparerFunc(func(ctx context.Context, owner tenant.TenantContext, request workflowrun.PrepareRequest) (workflowrun.Admission, error) {
		if compete {
			// The candidate is already discovered and loaded. Another replica
			// now fails the same occurrence and commits its backoff.
			competitor.PollTriggers(ctx)
			integrationtest.ExecSQL(t, fixture.database, "UPDATE workflow_schedules SET retry_at = clock_timestamp() + interval '1 hour'")
		}
		return fixture.runs.Prepare(ctx, owner, request)
	}), schedule.DefaultSchedulerOptions())
	scheduler.PollTriggers(t.Context())
	state, stored := fixture.retryState(t, item.ID), fixture.get(t, item.ID)
	if runs := fixture.history(t, item.ID); len(runs) != 0 || !stored.NextRunAt.Equal(due) || state.RetryAt == nil || state.TriggerFailureCount != 1 {
		t.Fatalf("trigger during backoff: runs %+v, schedule %+v, retry %+v", runs, stored, state)
	}

	compete = false
	scheduler.PollTriggers(t.Context())
	if runs := fixture.history(t, item.ID); len(runs) != 0 {
		t.Fatalf("rediscovered during backoff: %+v", runs)
	}
	integrationtest.ExecSQL(t, fixture.database, "UPDATE workflow_schedules SET retry_at = clock_timestamp()")
	scheduler.PollTriggers(t.Context())
	scheduler.PollTriggers(t.Context())
	runs, state := fixture.history(t, item.ID), fixture.retryState(t, item.ID)
	if len(runs) != 1 || !runs[0].Schedule.ScheduledAt.Equal(due) || state != (retryState{}) || !fixture.get(t, item.ID).NextRunAt.After(due) {
		t.Fatalf("trigger after backoff: runs %+v, retry %+v", runs, state)
	}
}

// A slow replica can lock an occurrence after another replica's backoff has
// already elapsed. Its own failure must extend the backoff it found.
func TestFailureAfterElapsedBackoffExtendsIt(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	competitor := fixture.failingScheduler(t)
	item := fixture.create(t, cronRequest("elapsed", schedule.OverlapSkip, schedule.MisfireSkip))
	fixture.makeDue(t, item.ID, time.Second)
	scheduler := fixture.newScheduler(t, preparerFunc(func(ctx context.Context, _ tenant.TenantContext, _ workflowrun.PrepareRequest) (workflowrun.Admission, error) {
		competitor.PollTriggers(ctx)
		integrationtest.ExecSQL(t, fixture.database, "UPDATE workflow_schedules SET retry_at = clock_timestamp()")
		return workflowrun.Admission{}, errors.New("connection reset")
	}), schedule.DefaultSchedulerOptions())
	scheduler.PollTriggers(t.Context())
	if state := fixture.retryState(t, item.ID); state.TriggerFailureCount != 2 {
		t.Fatalf("second failure was not recorded: %+v", state)
	}
}

func TestCandidateDeferredAfterDiscoveryIsNotPrepared(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	first := fixture.create(t, cronRequest("first", schedule.OverlapSkip, schedule.MisfireSkip))
	secondRequest := cronRequest("second", schedule.OverlapSkip, schedule.MisfireSkip)
	secondRequest.Input = []byte(`{"second":true}`)
	deferred := fixture.create(t, secondRequest)
	fixture.makeDue(t, first.ID, 2*time.Second)
	fixture.makeDue(t, deferred.ID, time.Second)

	var prepared []string
	scheduler := fixture.newScheduler(t, preparerFunc(func(ctx context.Context, owner tenant.TenantContext, request workflowrun.PrepareRequest) (workflowrun.Admission, error) {
		prepared = append(prepared, string(request.Input))
		integrationtest.ExecSQL(t, fixture.database, "UPDATE workflow_schedules SET retry_at = clock_timestamp() + interval '1 hour', trigger_failure_count = 1 WHERE id = ?", deferred.ID)
		return fixture.runs.Prepare(ctx, owner, request)
	}), schedule.DefaultSchedulerOptions())
	scheduler.PollTriggers(t.Context())
	if len(prepared) != 1 || prepared[0] != "{}" || len(fixture.history(t, first.ID)) != 1 || len(fixture.history(t, deferred.ID)) != 0 {
		t.Fatalf("prepared %v", prepared)
	}
}

func TestStaleFailureCannotReplaceNewerState(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	repository := postgres.NewSchedulerRepository(fixture.database.ORM(), nil)
	for name, supersede := range map[string]func(schedule.Schedule){
		"retargeted": func(item schedule.Schedule) {
			changed, err := fixture.service.Update(t.Context(), fixture.owner, item.ID, schedule.Update{Input: []byte(`{"new":1}`)})
			if err != nil || !changed.NextRunAt.Equal(*item.NextRunAt) {
				t.Fatalf("retarget: %+v, %v", changed, err)
			}
		},
		"newer failure": func(item schedule.Schedule) {
			if recorded, err := repository.DeferTrigger(t.Context(), item, time.Minute); err != nil || !recorded {
				t.Fatalf("first failure: %t, %v", recorded, err)
			}
		},
		"paused and resumed": func(item schedule.Schedule) {
			for _, change := range []func(context.Context, tenant.TenantContext, string) (schedule.Schedule, error){fixture.service.Pause, fixture.service.Resume} {
				if _, err := change(t.Context(), fixture.owner, item.ID); err != nil {
					t.Fatal(err)
				}
			}
		},
		"paused": func(item schedule.Schedule) {
			if _, err := fixture.service.Pause(t.Context(), fixture.owner, item.ID); err != nil {
				t.Fatal(err)
			}
		},
		"deleted": func(item schedule.Schedule) {
			if err := fixture.service.Delete(t.Context(), fixture.owner, item.ID); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			observed := fixture.get(t, fixture.create(t, cronRequest(name[:4]+"-defer-"+name[len(name)-3:], schedule.OverlapSkip, schedule.MisfireSkip)).ID)
			supersede(observed)
			newer := fixture.retryState(t, observed.ID)
			if recorded, err := repository.DeferTrigger(t.Context(), observed, time.Hour); err != nil || recorded {
				t.Fatalf("stale failure: %t, %v", recorded, err)
			}
			stored := fixture.retryState(t, observed.ID)
			if stored.TriggerFailureCount != newer.TriggerFailureCount || (stored.RetryAt == nil) != (newer.RetryAt == nil) ||
				stored.RetryAt != nil && !stored.RetryAt.Equal(*newer.RetryAt) {
				t.Fatalf("stale failure replaced %+v with %+v", newer, stored)
			}
		})
	}
}

func TestCompetingFailuresRecordOneBackoff(t *testing.T) {
	fixture := newFixture(t, schedule.DefaultServiceOptions())
	repository := postgres.NewSchedulerRepository(fixture.database.ORM(), nil)
	item := fixture.create(t, cronRequest("competing", schedule.OverlapSkip, schedule.MisfireSkip))
	due := fixture.makeDue(t, item.ID, time.Second)
	for failures := range int64(3) {
		attempted := fixture.get(t, item.ID)
		var recorded atomic.Int64
		runConcurrently(5, func(int) {
			first, err := repository.DeferTrigger(t.Context(), attempted, time.Hour)
			if err != nil {
				t.Error(err)
			}
			if first {
				recorded.Add(1)
			}
		})
		if state := fixture.retryState(t, item.ID); recorded.Load() != 1 || state.TriggerFailureCount != failures+1 {
			t.Fatalf("attempt %d recorded %d failures: %+v", failures, recorded.Load(), state)
		}
	}
	if stored := fixture.get(t, item.ID); !stored.NextRunAt.Equal(due) {
		t.Fatalf("backoff moved the occurrence: %+v", stored)
	}
}
