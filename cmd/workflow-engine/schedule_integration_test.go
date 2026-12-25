//go:build integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	workflow "github.com/vsinghania/el-capitan/sdk/go"
)

const testSchedulesPath = "/v1/schedules"

type scheduleBody struct {
	ID         string
	Name       string
	Status     string
	Definition struct {
		Version int64
	}
	Timezone      string
	OverlapPolicy string `json:"overlap_policy"`
	MisfirePolicy string `json:"misfire_policy"`
	Interval      string
	InitialDelay  string     `json:"initial_delay"`
	StartsAt      *time.Time `json:"starts_at"`
	NextRunAt     *time.Time `json:"next_run_at"`
	LastRunID     string     `json:"last_run_id"`
	LastError     string     `json:"last_error"`
	UpdatedAt     time.Time  `json:"updated_at"`
	Input         json.RawMessage
}

func registerScheduleWorkflow(t *testing.T, client *workflow.Client, name string) workflow.DefinitionReference {
	t.Helper()
	task := registerRunTestTask(t, client, name+".task", "true")
	_, _, err := client.RegisterWorkflowDefinition(t.Context(), workflow.RegisterWorkflowDefinitionRequest{
		IdempotencyKey: name, Name: name, InputSchema: json.RawMessage(`{"type":"object"}`), Output: json.RawMessage("null"),
		Nodes: []workflow.WorkflowNode{runTestNode("only", task, "null")},
	})
	if err != nil {
		t.Fatal(err)
	}
	return task
}

// removeScheduleSchema returns a fixture seeded by the current adapters to its
// schema 13 shape. Migration 14 has no supported downgrade.
func removeScheduleSchema(t *testing.T, database *postgres.Database) {
	t.Helper()
	integrationtest.ExecSQL(t, database, "DROP TABLE workflow_schedules")
	// Dropping the columns also drops their indexes and origin constraint.
	integrationtest.ExecSQL(t, database, `
		ALTER TABLE workflow_runs
		    DROP COLUMN schedule_id,
		    DROP COLUMN scheduled_at,
		    ALTER COLUMN submission_key SET NOT NULL,
		    ALTER COLUMN submission_fingerprint SET NOT NULL
	`)
}

func TestScheduleAPIContract(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	owner := newIntegrationActor(t, database, "schedule-api")
	other := newIntegrationActor(t, database, "schedule-api-other")
	server := newWorkflowRunTestServer(t, database, taskpolicy.DefaultPolicyLimits())
	registerScheduleWorkflow(t, workflowRunTestClient(t, server.URL, owner), "api.flow")
	send := func(method, path, key, body string, status int, code string) scheduleBody {
		t.Helper()
		raw, _ := registryHTTP(t, server.URL, method, path, owner.key, key, body, status)
		if code != "" && !strings.Contains(raw, `"code":"`+code+`"`) {
			t.Fatalf("%s %s: got %s, want code %s", method, path, raw, code)
		}
		var decoded scheduleBody
		if status < 300 && status != http.StatusNoContent {
			if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
				t.Fatal(err)
			}
		}
		return decoded
	}

	const cron = `{"name":"daily report","definition":{"name":"api.flow"},"type":"cron","cron_expression":"0 9 * * *","timezone":"Asia/Kolkata","input":{}}`
	created := send(http.MethodPost, testSchedulesPath, "cron", cron, http.StatusCreated, "")
	if created.Status != "active" || created.Definition.Version != 0 || created.OverlapPolicy != "skip" || created.MisfirePolicy != "skip" ||
		created.NextRunAt == nil || created.NextRunAt.UTC().Format("15:04:05") != "03:30:00" || created.Interval != "" {
		t.Fatalf("created cron schedule: %+v", created)
	}
	if replay := send(http.MethodPost, testSchedulesPath, "cron", cron, http.StatusOK, ""); replay.ID != created.ID {
		t.Fatalf("replayed schedule: %+v", replay)
	}
	cronPath := testSchedulesPath + "/" + created.ID
	send(http.MethodPost, cronPath+"/pause", "", "", http.StatusOK, "")
	paused, _ := registryHTTP(t, server.URL, http.MethodGet, cronPath, owner.key, "", "", http.StatusOK)
	for _, body := range []string{`{"cron_expression":"@daily"}`, `{"cron_expression":"0 9 30 2 *"}`, `{"name":"changed","timezone":"Mars/Olympus"}`} {
		send(http.MethodPatch, cronPath, "", body, http.StatusBadRequest, "invalid_cron")
	}
	if stored, _ := registryHTTP(t, server.URL, http.MethodGet, cronPath, owner.key, "", "", http.StatusOK); stored != paused {
		t.Fatalf("a rejected update changed %s to %s", paused, stored)
	}
	send(http.MethodPost, testSchedulesPath, "cron", strings.Replace(cron, "daily", "weekly", 1), http.StatusConflict, "idempotency_conflict")
	send(http.MethodPost, testSchedulesPath, "", cron, http.StatusBadRequest, "invalid_input")

	for name, test := range map[string]struct {
		body   string
		status int
		code   string
	}{
		"unknown member":       {strings.Replace(cron, `"input"`, `"next_run_at":"2030-01-01T00:00:00Z","input"`, 1), 400, "invalid_input"},
		"seconds field":        {strings.Replace(cron, "0 9 * * *", "0 0 9 * * *", 1), 400, "invalid_cron"},
		"descriptor":           {strings.Replace(cron, "0 9 * * *", "@daily", 1), 400, "invalid_cron"},
		"never occurs":         {strings.Replace(cron, "0 9 * * *", "0 9 30 2 *", 1), 400, "invalid_cron"},
		"unknown timezone":     {strings.Replace(cron, "Asia/Kolkata", "Mars/Olympus", 1), 400, "invalid_cron"},
		"null timezone":        {strings.Replace(cron, `"Asia/Kolkata"`, "null", 1), 400, "invalid_input"},
		"interval on cron":     {strings.Replace(cron, `"timezone"`, `"interval":"1m","timezone"`, 1), 400, "invalid_input"},
		"missing input":        {strings.Replace(cron, `,"input":{}`, "", 1), 400, "invalid_input"},
		"mismatched input":     {strings.Replace(cron, `"input":{}`, `"input":[]`, 1), 422, "invalid_workflow_input"},
		"unknown workflow":     {strings.Replace(cron, "api.flow", "missing.flow", 1), 404, "not_found"},
		"unknown version":      {strings.Replace(cron, `"api.flow"`, `"api.flow","version":7`, 1), 404, "not_found"},
		"calendar duration":    {`{"name":"n","definition":{"name":"api.flow"},"type":"interval","interval":"1 month","input":{}}`, 400, "invalid_input"},
		"short interval":       {`{"name":"n","definition":{"name":"api.flow"},"type":"interval","interval":"999ms","input":{}}`, 400, "invalid_input"},
		"overflowing interval": {`{"name":"n","definition":{"name":"api.flow"},"type":"interval","interval":"9999999999h","input":{}}`, 400, "invalid_input"},
		"overlap on interval":  {`{"name":"n","definition":{"name":"api.flow"},"type":"interval","interval":"1m","overlap_policy":"skip","input":{}}`, 400, "invalid_input"},
	} {
		t.Run(name, func(t *testing.T) {
			raw, _ := registryHTTP(t, server.URL, http.MethodPost, testSchedulesPath, owner.key, "invalid", test.body, test.status)
			if !strings.Contains(raw, `"code":"`+test.code+`"`) {
				t.Fatalf("got %s, want code %s", raw, test.code)
			}
		})
	}

	interval := send(http.MethodPost, testSchedulesPath, "interval",
		`{"name":"sync","definition":{"name":"api.flow","version":1},"type":"interval","interval":"90m","initial_delay":"5m","starts_at":"2126-01-01T00:00:00+05:30","input":{"a":1}}`,
		http.StatusCreated, "")
	path := testSchedulesPath + "/" + interval.ID
	if interval.Interval != "1h30m" || interval.InitialDelay != "5m" || interval.Definition.Version != 1 ||
		!interval.NextRunAt.Equal(interval.StartsAt.Add(5*time.Minute)) {
		t.Fatalf("created interval schedule: %+v", interval)
	}
	for body, code := range map[string]string{
		"{}": "invalid_input", `{"type":"cron"}`: "invalid_input", `{"interval":null}`: "invalid_input",
		`{"definition":{"name":"other.flow"}}`: "invalid_input", `{"last_run_id":"x"}`: "invalid_input",
		`{"timezone":"UTC"}`: "invalid_input", `{"ends_at":"2020-01-01T00:00:00Z"}`: "invalid_input",
	} {
		send(http.MethodPatch, path, "", body, http.StatusBadRequest, code)
	}
	send(http.MethodPatch, path, "", `{"input":null}`, http.StatusUnprocessableEntity, "invalid_workflow_input")
	updated := send(http.MethodPatch, path, "", `{"name":"sync now","definition":{"name":"api.flow"},"starts_at":null}`, http.StatusOK, "")
	// Both times come from PostgreSQL's clock, which can differ from the host's.
	if updated.Name != "sync now" || updated.Definition.Version != 0 || updated.StartsAt != nil ||
		!updated.NextRunAt.Equal(updated.UpdatedAt.Add(5*time.Minute)) {
		t.Fatalf("updated schedule: %+v", updated)
	}
	if string(updated.Input) != `{"a":1}` {
		t.Fatalf("an omitted input changed: %s", updated.Input)
	}
	send(http.MethodPatch, path, "", `{"initial_delay":"1m"}`, http.StatusConflict, "schedule_activated")
	for _, action := range []string{"pause", "pause", "resume", "resume"} {
		item := send(http.MethodPost, path+"/"+action, "", "", http.StatusOK, "")
		if (action == "pause") != (item.Status == "paused" && item.NextRunAt == nil) {
			t.Fatalf("%s: %+v", action, item)
		}
	}

	raw, _ := registryHTTP(t, server.URL, http.MethodGet, testSchedulesPath+"?limit=1", owner.key, "", "", http.StatusOK)
	if !strings.Contains(raw, `"next_after_id"`) || strings.Contains(raw, `"input"`) {
		t.Fatalf("schedule page: %s", raw)
	}
	send(http.MethodGet, testSchedulesPath+"?status=active", "", "", http.StatusBadRequest, "invalid_input")
	registryHTTP(t, server.URL, http.MethodGet, path, other.key, "", "", http.StatusNotFound)
	registryHTTP(t, server.URL, http.MethodGet, path, "", "", "", http.StatusUnauthorized)

	integrationtest.ExecSQL(t, database, "UPDATE workflow_schedules SET ends_at = clock_timestamp() WHERE id = ?", interval.ID)
	send(http.MethodPost, path+"/resume", "", "", http.StatusConflict, "schedule_expired")
	send(http.MethodDelete, path, "", "", http.StatusNoContent, "")
	send(http.MethodDelete, path, "", "", http.StatusNotFound, "not_found")
}

// A real worker proves that suspension holds the interval, a failed run ends
// it, and neither needs scheduling support outside the scheduler.
func TestFixedDelayScheduleThroughWorkers(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	actor := newIntegrationActor(t, database, "schedule-worker")
	ctx, server := startWorkflowEngine(t, database, actor, 25*time.Second)
	client := workflowRunTestClient(t, server.URL, actor)
	task := registerScheduleWorkflow(t, client, "delayed.flow")

	var executions atomic.Int64
	integrationtest.StartWorker(t, ctx, workflow.WorkerOptions{
		ServiceURL: server.URL, APIKey: actor.key, BrokerURL: os.Getenv("TEST_BROKER_URL"), WorkerID: "schedule-worker",
		Handlers: map[workflow.DefinitionReference]workflow.HandlerRegistration{task: {
			Handler: func(_ context.Context, assignment workflow.Task) (workflow.HandlerResult, error) {
				execution := executions.Add(1)
				switch {
				case assignment.PendingResume != nil:
					return workflow.HandlerResult{}, workflow.Permanent(errors.New("rejected by test"))
				case execution == 1:
					return workflow.Suspend(workflow.Suspension{Checkpoint: json.RawMessage("null"), Request: json.RawMessage("null")}), nil
				}
				return workflow.Success(json.RawMessage("null")), nil
			},
		}},
	})
	raw, _ := registryHTTP(t, server.URL, http.MethodPost, testSchedulesPath, actor.key, "delayed",
		`{"name":"delayed","definition":{"name":"delayed.flow"},"type":"interval","interval":"1h","input":{}}`, http.StatusCreated)
	var item scheduleBody
	if err := json.Unmarshal([]byte(raw), &item); err != nil {
		t.Fatal(err)
	}
	history := func() []workflow.WorkflowRunSummary {
		page, err := client.ListWorkflowRuns(ctx, workflow.ListWorkflowRunsOptions{ScheduleID: item.ID})
		if err != nil {
			t.Fatal(err)
		}
		slices.SortFunc(page.Items, func(first, second workflow.WorkflowRunSummary) int {
			return first.ScheduledAt.Compare(*second.ScheduledAt)
		})
		return page.Items
	}

	var suspended workflow.TaskExecution
	awaitWorkerCondition(t, ctx, "scheduled task suspension", func() bool {
		tasks, err := client.ListTasks(ctx, workflow.ListTasksOptions{Status: "suspended"})
		if err != nil || len(tasks.Items) != 1 {
			return false
		}
		suspended = tasks.Items[0]
		return true
	})
	// A suspended run is nonterminal, so its shorter interval waits for it.
	// Several polls and more than one interval pass meanwhile.
	registryHTTP(t, server.URL, http.MethodPatch, testSchedulesPath+"/"+item.ID, actor.key, "", `{"interval":"1s"}`, http.StatusOK)
	time.Sleep(2500 * time.Millisecond)
	raw, _ = registryHTTP(t, server.URL, http.MethodGet, testSchedulesPath+"/"+item.ID, actor.key, "", "", http.StatusOK)
	if runs := history(); len(runs) != 1 || strings.Contains(raw, "next_run_at") || !strings.Contains(raw, runs[0].ID) {
		t.Fatalf("suspended interval run: %+v, schedule %s", runs, raw)
	}
	if _, err := client.ResumeTask(ctx, suspended.ID, suspended.ActiveSuspension.ID, workflow.ResumeTaskRequest{
		IdempotencyKey: "resume", Input: json.RawMessage("true"),
	}); err != nil {
		t.Fatal(err)
	}

	awaitWorkerCondition(t, ctx, "three scheduled runs", func() bool { return len(history()) >= 3 })
	registryHTTP(t, server.URL, http.MethodDelete, testSchedulesPath+"/"+item.ID, actor.key, "", "", http.StatusNoContent)
	runs := history()
	if runs[0].Status != workflow.WorkflowRunFailed || runs[1].Status != workflow.WorkflowRunSucceeded {
		t.Fatalf("scheduled outcomes: %+v", runs)
	}
	for index := range 2 {
		if want := runs[index].FinishedAt.Add(time.Second); !runs[index+1].ScheduledAt.Equal(want) || runs[index+1].CreatedAt.Before(want) {
			t.Fatalf("run %d was due at %v, want %v", index+1, runs[index+1].ScheduledAt, want)
		}
	}
	raw, _ = registryHTTP(t, server.URL, http.MethodGet, "/metrics", "", "", "", http.StatusOK)
	for _, sample := range []string{
		fmt.Sprintf(`workflow_schedule_decisions_total{outcome="run_created"} %d`, len(runs)),
		`workflow_schedule_poll_duration_seconds_count{loop="reconciliation"}`, "workflow_schedules_active",
	} {
		if !strings.Contains(raw, sample) {
			t.Errorf("metrics omitted %s", sample)
		}
	}
	if strings.Contains(raw, item.ID) || strings.Contains(raw, string(actor.scope.TenantID)) {
		t.Error("metrics exposed a tenant or schedule identifier")
	}
}
