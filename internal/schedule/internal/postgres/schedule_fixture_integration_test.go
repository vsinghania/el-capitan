//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/integrationtest"
	platformpostgres "github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/el-capitan/internal/platform/telemetry"
	"github.com/vsinghania/el-capitan/internal/schedule"
	scheduleServiceFactory "github.com/vsinghania/el-capitan/internal/schedule/factory"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
	workflowDefinitionServiceFactory "github.com/vsinghania/el-capitan/internal/workflowdefinition/factory"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
	workflowRunServiceFactory "github.com/vsinghania/el-capitan/internal/workflowrun/factory"
)

const workflowName = "scheduled.flow"

type fixture struct {
	database  *platformpostgres.Database
	owner     tenant.TenantContext
	other     tenant.TenantContext
	workflows workflowdefinition.IService
	runs      workflowrun.IService
	service   schedule.IService
}

func newFixture(t *testing.T, options schedule.ServiceOptions) fixture {
	t.Helper()
	database, _ := postgrestest.New(t, true)
	taskDefinitions := integrationtest.DefinitionService(t, database)
	workflows, err := workflowDefinitionServiceFactory.NewPostgresService(database, taskDefinitions, taskpolicy.DefaultPolicyLimits())
	if err != nil {
		t.Fatal(err)
	}
	runs, err := workflowRunServiceFactory.NewPostgresService(database, workflows, taskDefinitions, taskpolicy.DefaultPolicyLimits())
	if err != nil {
		t.Fatal(err)
	}
	service, err := scheduleServiceFactory.NewPostgresService(database, runs, options)
	if err != nil {
		t.Fatal(err)
	}
	result := fixture{
		database:  database,
		workflows: workflows,
		runs:      runs,
		service:   service,
		owner:     integrationtest.NewActor(t, database, "schedule-owner").Scope,
		other:     integrationtest.NewActor(t, database, "schedule-other").Scope,
	}
	for _, scope := range []tenant.TenantContext{result.owner, result.other} {
		integrationtest.RegisterDefinition(t, taskDefinitions, scope, integrationtest.Contract{
			Name:         "scheduled.task",
			Policy:       taskpolicy.DefaultPolicy(),
			InputSchema:  []byte("true"),
			OutputSchema: []byte("true"),
		})
		result.registerVersion(t, scope, "first", `{"type":"object"}`)
	}
	return result
}

func (fixture fixture) registerVersion(t *testing.T, owner tenant.TenantContext, key, inputSchema string) {
	t.Helper()
	_, _, err := fixture.workflows.Register(t.Context(), owner, workflowdefinition.RegisterRequest{
		Key: key, Name: workflowName, Spec: workflowdefinition.Spec{
			InputSchema:  []byte(inputSchema),
			OutputSchema: []byte("true"),
			Output:       []byte("null"),
			Nodes: []workflowdefinition.NodeSpec{{
				Key:        "only",
				Kind:       "task",
				Input:      []byte("null"),
				Definition: taskdefinition.VersionReference{Name: "scheduled.task", Version: 1},
			}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
}

func (fixture fixture) newScheduler(t *testing.T, runs schedule.IRunPreparer, options schedule.SchedulerOptions) *schedule.Scheduler {
	t.Helper()
	scheduler, err := scheduleServiceFactory.NewPostgresScheduler(fixture.database, runs, telemetry.New(), options)
	if err != nil {
		t.Fatal(err)
	}
	return scheduler
}

func (fixture fixture) create(t *testing.T, request schedule.CreateRequest) schedule.Schedule {
	t.Helper()
	item, created, err := fixture.service.Create(t.Context(), fixture.owner, request)
	if err != nil || !created {
		t.Fatalf("create schedule: %+v, %t, %v", item, created, err)
	}
	return item
}

func (fixture fixture) get(t *testing.T, id string) schedule.Schedule {
	t.Helper()
	item, err := fixture.service.Get(t.Context(), fixture.owner, id)
	if err != nil {
		t.Fatal(err)
	}
	return item
}

// history lists a schedule's runs by intended occurrence.
func (fixture fixture) history(t *testing.T, id string) []workflowrun.Summary {
	t.Helper()
	page, err := fixture.runs.ListRuns(t.Context(), fixture.owner, workflowrun.RunQuery{ScheduleID: id, Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	// Pages follow run IDs, which carry no chronological order.
	slices.SortFunc(page.Items, func(first, second workflowrun.Summary) int {
		return first.Schedule.ScheduledAt.Compare(second.Schedule.ScheduledAt)
	})
	return page.Items
}

// makeDue moves the pending occurrence into the past without waiting for it.
func (fixture fixture) makeDue(t *testing.T, id string, lag time.Duration) time.Time {
	t.Helper()
	due := integrationtest.DatabaseTime(t, fixture.database).Add(-lag).Truncate(time.Microsecond)
	integrationtest.ExecSQL(t, fixture.database, `
		UPDATE workflow_schedules
		SET next_run_at = ?, retry_at = NULL, run_at = CASE WHEN schedule_type = 'once' THEN ?::timestamptz END
		WHERE id = ?`, due, due, id)
	return due
}

// finishRun commits a terminal run state without executing its task.
func (fixture fixture) finishRun(t *testing.T, id string, status workflowrun.Status, finishedAt time.Time) {
	t.Helper()
	if status == workflowrun.Succeeded {
		integrationtest.ExecSQL(t, fixture.database,
			"UPDATE workflow_runs SET status = 'succeeded', result = 'null', created_at = ?, updated_at = ?, finished_at = ? WHERE id = ?", finishedAt, finishedAt, finishedAt, id)
		return
	}
	integrationtest.ExecSQL(t, fixture.database,
		"UPDATE workflow_runs SET status = 'failed', error_code = 'task_failed', created_at = ?, updated_at = ?, finished_at = ? WHERE id = ?", finishedAt, finishedAt, finishedAt, id)
}

func (fixture fixture) retryState(t *testing.T, id string) retryState {
	t.Helper()
	var state retryState
	err := fixture.database.ORM().Raw("SELECT retry_at, trigger_failure_count FROM workflow_schedules WHERE id = ?", id).Scan(&state).Error
	if err != nil {
		t.Fatal(err)
	}
	return state
}

// failingScheduler loses every trigger to a transient error and records it.
func (fixture fixture) failingScheduler(t *testing.T) *schedule.Scheduler {
	t.Helper()
	return fixture.newScheduler(t, preparerFunc(func(context.Context, tenant.TenantContext, workflowrun.PrepareRequest) (workflowrun.Admission, error) {
		return workflowrun.Admission{}, errors.New("connection reset")
	}), schedule.DefaultSchedulerOptions())
}

type retryState struct {
	RetryAt             *time.Time
	TriggerFailureCount int64
}

func cronRequest(key string, overlap schedule.OverlapPolicy, misfire schedule.MisfirePolicy) schedule.CreateRequest {
	return schedule.CreateRequest{
		Key:        key,
		Name:       "nightly report",
		Type:       schedule.TypeCron,
		Input:      []byte("{}"),
		Definition: workflowrun.DefinitionReference{Name: workflowName},
		// Monthly occurrences keep real time from interfering with controlled ones.
		Timing: schedule.Timing{CronExpression: new("0 0 1 * *"), Overlap: &overlap, Misfire: &misfire},
	}
}

func intervalRequest(key string, every time.Duration) schedule.CreateRequest {
	return schedule.CreateRequest{
		Key:        key,
		Name:       "periodic sync",
		Type:       schedule.TypeInterval,
		Input:      []byte("{}"),
		Definition: workflowrun.DefinitionReference{Name: workflowName},
		Timing:     schedule.Timing{Interval: &every},
	}
}

func (fixture fixture) replay(t *testing.T, request schedule.CreateRequest) schedule.Schedule {
	t.Helper()
	item, created, err := fixture.service.Create(t.Context(), fixture.owner, request)
	if err != nil || created {
		t.Fatalf("replay: %+v, %t, %v", item, created, err)
	}
	return item
}

// assertCompleted requires one run for the planned time and nothing pending.
func (fixture fixture) assertCompleted(t *testing.T, id string, runAt time.Time) workflowrun.Summary {
	t.Helper()
	stored, runs := fixture.get(t, id), fixture.history(t, id)
	if len(runs) != 1 || runs[0].Schedule.ScheduleID != id || !runs[0].Schedule.ScheduledAt.Equal(runAt) {
		t.Fatalf("runs of the one-time schedule: %+v", runs)
	}
	if stored.Status != schedule.StatusCompleted || stored.LastRunID != runs[0].ID || stored.NextRunAt != nil ||
		!stored.RunAt.Equal(runAt) || stored.LastError != "" || fixture.retryState(t, id) != (retryState{}) {
		t.Fatalf("completed schedule: %+v", stored)
	}
	return runs[0]
}

func onceRequest(key string, timing schedule.Timing) schedule.CreateRequest {
	return schedule.CreateRequest{
		Key:        key,
		Name:       "one report",
		Type:       schedule.TypeOnce,
		Input:      []byte("{}"),
		Definition: workflowrun.DefinitionReference{Name: workflowName},
		Timing:     timing,
	}
}

func delayedRequest(key string, delay time.Duration) schedule.CreateRequest {
	return onceRequest(key, schedule.Timing{Delay: &delay})
}

type preparerFunc func(context.Context, tenant.TenantContext, workflowrun.PrepareRequest) (workflowrun.Admission, error)

func (prepare preparerFunc) Prepare(ctx context.Context, owner tenant.TenantContext, request workflowrun.PrepareRequest) (workflowrun.Admission, error) {
	return prepare(ctx, owner, request)
}

func runConcurrently(count int, operation func(index int)) {
	var group sync.WaitGroup
	start := make(chan struct{})
	for index := range count {
		group.Go(func() {
			<-start
			operation(index)
		})
	}
	close(start)
	group.Wait()
}

func (fixture fixture) setOwnerStatus(t *testing.T, status tenant.Status) {
	t.Helper()
	integrationtest.ExecSQL(t, fixture.database, "UPDATE tenants SET status = ? WHERE id = ?", status, fixture.owner.TenantID)
}
