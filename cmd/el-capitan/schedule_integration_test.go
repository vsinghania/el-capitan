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
	"github.com/vsinghania/el-capitan/sdk/go"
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
	RunAt         *time.Time `json:"run_at"`
	StartsAt      *time.Time `json:"starts_at"`
	NextRunAt     *time.Time `json:"next_run_at"`
	LastRunID     string     `json:"last_run_id"`
	LastError     string     `json:"last_error"`
	UpdatedAt     time.Time  `json:"updated_at"`
	Input         json.RawMessage
}

func registerScheduleWorkflow(t *testing.T, client *elcapitan.Client, name string) elcapitan.DefinitionReference {
	t.Helper()
	task := registerRunTestTask(t, client, name+".task", "true")
	_, _, err := client.RegisterWorkflowDefinition(t.Context(), elcapitan.RegisterWorkflowDefinitionRequest{
		IdempotencyKey: name, Name: name, InputSchema: json.RawMessage(`{"type":"object"}`), Output: json.RawMessage("null"),
		Nodes: []elcapitan.WorkflowNode{runTestNode("only", task, "null")},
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

func TestGoClientManagesSchedules(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	owner := newIntegrationActor(t, database, "schedule-sdk")
	other := newIntegrationActor(t, database, "schedule-sdk-other")
	server := newWorkflowRunTestServer(t, database, taskpolicy.DefaultPolicyLimits())
	client := workflowRunTestClient(t, server.URL, owner)
	registerScheduleWorkflow(t, client, "sdk.flow")
	ctx := t.Context()

	creation := elcapitan.CreateScheduleRequest{
		IdempotencyKey: "cron", Name: "daily", Type: elcapitan.CronSchedule, CronExpression: "0 9 * * *", Timezone: "Asia/Kolkata",
		Definition: elcapitan.ScheduleDefinitionReference{Name: "sdk.flow"}, Input: json.RawMessage(`{"a":1}`),
	}
	cron, created, err := client.CreateSchedule(ctx, creation)
	if err != nil || !created || cron.Status != elcapitan.ScheduleActive || cron.Definition.Version != 0 || cron.NextRunAt == nil ||
		cron.OverlapPolicy != elcapitan.ScheduleOverlapSkip || cron.MisfirePolicy != elcapitan.ScheduleMisfireSkip {
		t.Fatalf("created cron schedule: %+v, created=%t, %v", cron, created, err)
	}
	if _, err := client.UpdateSchedule(ctx, cron.ID, elcapitan.UpdateScheduleRequest{Name: "renamed"}); err != nil {
		t.Fatal(err)
	}
	replay, created, err := client.CreateSchedule(ctx, creation)
	if err != nil || created || replay.ID != cron.ID || replay.Name != "renamed" {
		t.Fatalf("replayed creation: %+v, created=%t, %v", replay, created, err)
	}
	creation.CronExpression = "0 10 * * *"
	_, _, err = client.CreateSchedule(ctx, creation)
	integrationtest.CheckAPIError(t, err, http.StatusConflict, "idempotency_conflict")

	startsAt := time.Date(2126, time.January, 1, 0, 0, 0, 0, time.UTC)
	interval, created, err := client.CreateSchedule(ctx, elcapitan.CreateScheduleRequest{
		IdempotencyKey: "interval", Name: "sync", Type: elcapitan.IntervalSchedule, Input: json.RawMessage(`{"b":2}`),
		Definition: elcapitan.ScheduleDefinitionReference{Name: "sdk.flow", Version: 1},
		Interval:   (90 * time.Minute).String(), InitialDelay: "5m", StartsAt: &startsAt,
	})
	if err != nil || !created || interval.Interval != "1h30m" || interval.InitialDelay != "5m" || interval.Definition.Version != 1 ||
		interval.StartsAt == nil || !interval.StartsAt.Equal(startsAt) {
		t.Fatalf("created interval schedule: %+v, created=%t, %v", interval, created, err)
	}

	endsAt := startsAt.Add(time.Hour)
	bounded, err := client.UpdateSchedule(ctx, interval.ID, elcapitan.UpdateScheduleRequest{
		InitialDelay: "0s", EndsAt: elcapitan.SetScheduleBoundary(endsAt),
	})
	if err != nil || bounded.InitialDelay != "0s" || bounded.EndsAt == nil || !bounded.EndsAt.Equal(endsAt) ||
		bounded.StartsAt == nil || bounded.Definition.Version != 1 || string(bounded.Input) != `{"b":2}` {
		t.Fatalf("an update changed omitted fields: %+v, %v", bounded, err)
	}
	unbounded, err := client.UpdateSchedule(ctx, interval.ID, elcapitan.UpdateScheduleRequest{
		Definition: &elcapitan.ScheduleDefinitionReference{Name: "sdk.flow"}, EndsAt: elcapitan.ClearScheduleBoundary(),
	})
	if err != nil || unbounded.EndsAt != nil || unbounded.StartsAt == nil || unbounded.Definition.Version != 0 {
		t.Fatalf("cleared boundary: %+v, %v", unbounded, err)
	}
	_, err = client.UpdateSchedule(ctx, interval.ID, elcapitan.UpdateScheduleRequest{Input: json.RawMessage("null")})
	integrationtest.CheckAPIError(t, err, http.StatusUnprocessableEntity, "invalid_workflow_input")
	_, err = client.UpdateSchedule(ctx, interval.ID, elcapitan.UpdateScheduleRequest{})
	integrationtest.CheckAPIError(t, err, http.StatusBadRequest, "invalid_input")

	for range 2 {
		paused, err := client.PauseSchedule(ctx, interval.ID)
		if err != nil || paused.Status != elcapitan.SchedulePaused || paused.NextRunAt != nil {
			t.Fatalf("paused schedule: %+v, %v", paused, err)
		}
	}
	for range 2 {
		resumed, err := client.ResumeSchedule(ctx, interval.ID)
		if err != nil || resumed.Status != elcapitan.ScheduleActive || resumed.NextRunAt == nil {
			t.Fatalf("resumed schedule: %+v, %v", resumed, err)
		}
	}

	var listed []string
	options := elcapitan.ListSchedulesOptions{Limit: 1}
	for range 2 {
		page, err := client.ListSchedules(ctx, options)
		if err != nil || len(page.Items) != 1 {
			t.Fatalf("schedule page: %+v, %v", page, err)
		}
		listed = append(listed, page.Items[0].ID)
		options.AfterID = page.NextAfterID
	}
	if want := []string{cron.ID, interval.ID}; options.AfterID != "" || !slices.Contains(listed, want[0]) || !slices.Contains(listed, want[1]) {
		t.Fatalf("listed schedules %v, want %v", listed, want)
	}

	outsider := workflowRunTestClient(t, server.URL, other)
	_, err = outsider.GetSchedule(ctx, cron.ID)
	integrationtest.CheckAPIError(t, err, http.StatusNotFound, "not_found")
	integrationtest.CheckAPIError(t, outsider.DeleteSchedule(ctx, cron.ID), http.StatusNotFound, "not_found")

	integrationtest.ExecSQL(t, database, "UPDATE workflow_schedules SET starts_at = NULL, ends_at = clock_timestamp() WHERE id = ?", interval.ID)
	_, err = client.ResumeSchedule(ctx, interval.ID)
	integrationtest.CheckAPIError(t, err, http.StatusConflict, "schedule_expired")
	if err := client.DeleteSchedule(ctx, interval.ID); err != nil {
		t.Fatal(err)
	}
	_, err = client.GetSchedule(ctx, interval.ID)
	integrationtest.CheckAPIError(t, err, http.StatusNotFound, "not_found")
}

func TestOnceScheduleAPIContract(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	owner := newIntegrationActor(t, database, "once-api")
	server := newWorkflowRunTestServer(t, database, taskpolicy.DefaultPolicyLimits())
	registerScheduleWorkflow(t, workflowRunTestClient(t, server.URL, owner), "once.flow")
	send := func(t *testing.T, method, path, key, body string, status int, code string) scheduleBody {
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
	creation := func(members string) string {
		return `{"name":"once","definition":{"name":"once.flow"},"type":"once","input":{}` + members + `}`
	}

	for name, body := range map[string]string{
		"no run time":          creation(""),
		"both":                 creation(`,"run_at":"2126-01-01T00:00:00Z","delay":"30m"`),
		"null run time":        creation(`,"run_at":null`),
		"null delay":           creation(`,"delay":null`),
		"null beside delay":    creation(`,"run_at":null,"delay":"30m"`),
		"empty run time":       creation(`,"run_at":""`),
		"empty delay":          creation(`,"delay":""`),
		"missing offset":       creation(`,"run_at":"2126-01-01T00:00:00"`),
		"date only":            creation(`,"run_at":"2126-01-01"`),
		"numeric run time":     creation(`,"run_at":4922899200`),
		"past run time":        creation(`,"run_at":"2020-01-01T00:00:00Z"`),
		"unrepresentable time": creation(`,"run_at":"9999-12-31T23:30:00-01:00"`),
		"zero delay":           creation(`,"delay":"0s"`),
		"negative delay":       creation(`,"delay":"-30m"`),
		"subsecond delay":      creation(`,"delay":"999ms"`),
		"fractional delay":     creation(`,"delay":"1000.5ms"`),
		"calendar delay":       creation(`,"delay":"1 day"`),
		"overflowing delay":    creation(`,"delay":"9999999999h"`),
		"cron expression":      creation(`,"delay":"30m","cron_expression":"0 9 * * *"`),
		"timezone":             creation(`,"delay":"30m","timezone":"UTC"`),
		"overlap policy":       creation(`,"delay":"30m","overlap_policy":"skip"`),
		"misfire policy":       creation(`,"delay":"30m","misfire_policy":"fire_once"`),
		"interval":             creation(`,"delay":"30m","interval":"1m"`),
		"initial delay":        creation(`,"delay":"30m","initial_delay":"1m"`),
		"window start":         creation(`,"delay":"30m","starts_at":"2126-01-01T00:00:00Z"`),
		"null window start":    creation(`,"delay":"30m","starts_at":null`),
		"null window end":      creation(`,"delay":"30m","ends_at":null`),
		"run time on cron":     `{"name":"n","definition":{"name":"once.flow"},"type":"cron","cron_expression":"0 9 * * *","run_at":"2126-01-01T00:00:00Z","input":{}}`,
		"delay on interval":    `{"name":"n","definition":{"name":"once.flow"},"type":"interval","interval":"1m","delay":"1m","input":{}}`,
	} {
		t.Run(name, func(t *testing.T) {
			send(t, http.MethodPost, testSchedulesPath, "invalid", body, http.StatusBadRequest, "invalid_input")
		})
	}

	absolute := send(t, http.MethodPost, testSchedulesPath, "absolute", creation(`,"run_at":"2126-01-03T00:00:00.1234567+05:30"`), http.StatusCreated, "")
	if want := time.Date(2126, time.January, 2, 18, 30, 0, 123_456_000, time.UTC); !absolute.RunAt.Equal(want) || !absolute.NextRunAt.Equal(want) ||
		absolute.RunAt.Location() != time.UTC || absolute.Status != "active" {
		t.Fatalf("absolute schedule: %+v", absolute)
	}
	relativeBody := creation(`,"delay":"90m"`)
	relative := send(t, http.MethodPost, testSchedulesPath, "relative", relativeBody, http.StatusCreated, "")
	path := testSchedulesPath + "/" + relative.ID
	if !relative.RunAt.Equal(relative.UpdatedAt.Add(90*time.Minute)) || !relative.NextRunAt.Equal(*relative.RunAt) {
		t.Fatalf("relative schedule: %+v", relative)
	}
	raw, _ := registryHTTP(t, server.URL, http.MethodGet, path, owner.key, "", "", http.StatusOK)
	for _, member := range []string{`"delay"`, `"timezone"`, `"interval"`, `"initial_delay"`, `"starts_at"`} {
		if strings.Contains(raw, member) {
			t.Errorf("a one-time schedule returned %s: %s", member, raw)
		}
	}
	if replay := send(t, http.MethodPost, testSchedulesPath, "relative", strings.Replace(relativeBody, "90m", "1h30m0s", 1), http.StatusOK, ""); replay.ID != relative.ID ||
		!replay.RunAt.Equal(*relative.RunAt) {
		t.Fatalf("equivalent replay: %+v", replay)
	}
	send(t, http.MethodPost, testSchedulesPath, "relative", strings.Replace(relativeBody, "90m", "91m", 1), http.StatusConflict, "idempotency_conflict")
	send(t, http.MethodPost, testSchedulesPath, "relative", creation(`,"run_at":"`+relative.RunAt.Format(time.RFC3339Nano)+`"`), http.StatusConflict, "idempotency_conflict")

	for _, body := range []string{
		`{"delay":"1h"}`, `{"run_at":null}`, `{"run_at":"2020-01-01T00:00:00Z"}`, `{"run_at":"tomorrow"}`, `{"ends_at":null}`,
		`{"starts_at":"2126-01-01T00:00:00Z"}`, `{"interval":"1h"}`, `{"timezone":"UTC"}`, `{"type":"cron","cron_expression":"0 9 * * *"}`,
	} {
		send(t, http.MethodPatch, path, "", body, http.StatusBadRequest, "invalid_input")
	}
	moved := send(t, http.MethodPatch, path, "", `{"run_at":"2126-02-01T00:00:00+01:00","name":"moved"}`, http.StatusOK, "")
	if want := time.Date(2126, time.January, 31, 23, 0, 0, 0, time.UTC); !moved.RunAt.Equal(want) || !moved.NextRunAt.Equal(want) || moved.Name != "moved" {
		t.Fatalf("moved schedule: %+v", moved)
	}
	if paused := send(t, http.MethodPost, path+"/pause", "", "", http.StatusOK, ""); paused.NextRunAt != nil || !paused.RunAt.Equal(*moved.RunAt) {
		t.Fatalf("paused schedule: %+v", paused)
	}
	if resumed := send(t, http.MethodPost, path+"/resume", "", "", http.StatusOK, ""); !resumed.NextRunAt.Equal(*moved.RunAt) {
		t.Fatalf("resumed schedule: %+v", resumed)
	}

	cron := send(t, http.MethodPost, testSchedulesPath, "cron",
		`{"name":"c","definition":{"name":"once.flow"},"type":"cron","cron_expression":"0 9 * * *","input":{}}`, http.StatusCreated, "")
	send(t, http.MethodPost, testSchedulesPath, "interval",
		`{"name":"i","definition":{"name":"once.flow"},"type":"interval","interval":"1h","initial_delay":"1h","input":{}}`, http.StatusCreated, "")
	send(t, http.MethodPatch, testSchedulesPath+"/"+cron.ID, "", `{"run_at":"2126-01-01T00:00:00Z"}`, http.StatusBadRequest, "invalid_input")
	raw, _ = registryHTTP(t, server.URL, http.MethodGet, testSchedulesPath, owner.key, "", "", http.StatusOK)
	if strings.Count(raw, `"run_at"`) != 2 || !strings.Contains(raw, `"type":"cron"`) || !strings.Contains(raw, `"type":"interval"`) {
		t.Fatalf("list of all types: %s", raw)
	}
}

func TestOnceScheduleThroughWorkers(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	actor := newIntegrationActor(t, database, "once-worker")
	ctx, server := startWorkflowEngine(t, database, actor, 25*time.Second)
	client := workflowRunTestClient(t, server.URL, actor)
	task := registerScheduleWorkflow(t, client, "once.flow")
	release := make(chan struct{})
	var executions atomic.Int64
	integrationtest.StartWorker(t, ctx, elcapitan.WorkerOptions{
		ServiceURL: server.URL, APIKey: actor.key, BrokerURL: os.Getenv("TEST_BROKER_URL"), WorkerID: "once-worker",
		Handlers: []elcapitan.TaskHandler{integrationtest.NewHandler(task, func(ctx context.Context, _ elcapitan.Task) (elcapitan.HandlerResult, error) {
			executions.Add(1)
			select {
			case <-release:
				return elcapitan.HandlerResult{}, elcapitan.Permanent(errors.New("rejected by test"))
			case <-ctx.Done():
				return elcapitan.HandlerResult{}, ctx.Err()
			}
		})},
	})
	creation := elcapitan.CreateScheduleRequest{
		IdempotencyKey: "once", Name: "once", Type: elcapitan.OnceSchedule, Delay: (2 * time.Second).String(),
		Definition: elcapitan.ScheduleDefinitionReference{Name: "once.flow"}, Input: json.RawMessage(`{}`),
	}
	item, created, err := client.CreateSchedule(ctx, creation)
	if err != nil || !created || item.RunAt == nil || !item.RunAt.Equal(item.CreatedAt.Add(2*time.Second)) || item.Status != elcapitan.ScheduleActive {
		t.Fatalf("created schedule: %+v, created=%t, %v", item, created, err)
	}
	runAt := item.RunAt.Add(time.Second)
	if item, err = client.UpdateSchedule(ctx, item.ID, elcapitan.UpdateScheduleRequest{RunAt: &runAt}); err != nil || !item.NextRunAt.Equal(runAt) {
		t.Fatalf("moved schedule: %+v, %v", item, err)
	}

	// The schedule completes at admission, while its task still runs.
	awaitWorkerCondition(t, ctx, "one-time execution", func() bool { return executions.Load() == 1 })
	completed, err := client.GetSchedule(ctx, item.ID)
	if err != nil || completed.Status != elcapitan.ScheduleCompleted || completed.LastRunID == "" || completed.NextRunAt != nil || !completed.RunAt.Equal(runAt) {
		t.Fatalf("completed schedule: %+v, %v", completed, err)
	}
	run, err := client.GetWorkflowRun(ctx, completed.LastRunID)
	if err != nil || run.Status != elcapitan.WorkflowRunRunning || run.ScheduleID != item.ID || !run.ScheduledAt.Equal(runAt) || run.CreatedAt.Before(runAt) {
		t.Fatalf("scheduled run: %+v, %v", run, err)
	}
	close(release)
	awaitWorkerCondition(t, ctx, "failed one-time run", func() bool {
		run, err := client.GetWorkflowRun(ctx, completed.LastRunID)
		return err == nil && run.Status == elcapitan.WorkflowRunFailed
	})
	// Several polls of both loops pass without another run.
	time.Sleep(2500 * time.Millisecond)
	replay, created, err := client.CreateSchedule(ctx, creation)
	if err != nil || created || replay.ID != item.ID || replay.Status != elcapitan.ScheduleCompleted || !replay.UpdatedAt.Equal(completed.UpdatedAt) {
		t.Fatalf("completed replay: %+v, created=%t, %v", replay, created, err)
	}
	history, err := client.ListWorkflowRuns(ctx, elcapitan.ListWorkflowRunsOptions{ScheduleID: item.ID})
	if err != nil || len(history.Items) != 1 {
		t.Fatalf("history: %+v, %v", history, err)
	}

	later := time.Now().Add(time.Hour)
	for name, change := range map[string]func() error{
		"update": func() error {
			_, err := client.UpdateSchedule(ctx, item.ID, elcapitan.UpdateScheduleRequest{RunAt: &later})
			return err
		},
		"unavailable version": func() error {
			_, err := client.UpdateSchedule(ctx, item.ID, elcapitan.UpdateScheduleRequest{
				Definition: &elcapitan.ScheduleDefinitionReference{Name: item.Definition.Name, Version: 99},
			})
			return err
		},
		"pause":  func() error { _, err := client.PauseSchedule(ctx, item.ID); return err },
		"resume": func() error { _, err := client.ResumeSchedule(ctx, item.ID); return err },
	} {
		t.Run(name, func(t *testing.T) {
			integrationtest.CheckAPIError(t, change(), http.StatusConflict, "schedule_completed")
		})
	}
	registryHTTP(t, server.URL, http.MethodHead, testSchedulesPath+"/"+item.ID, actor.key, "", "", http.StatusOK)
	if page, err := client.ListSchedules(ctx, elcapitan.ListSchedulesOptions{}); err != nil || len(page.Items) != 1 || page.Items[0].Status != elcapitan.ScheduleCompleted {
		t.Fatalf("listed schedules: %+v, %v", page, err)
	}
	if err := client.DeleteSchedule(ctx, item.ID); err != nil {
		t.Fatal(err)
	}
	if history, err := client.ListWorkflowRuns(ctx, elcapitan.ListWorkflowRunsOptions{ScheduleID: item.ID}); err != nil || len(history.Items) != 1 {
		t.Fatalf("history after deletion: %+v, %v", history, err)
	}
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
	integrationtest.StartWorker(t, ctx, elcapitan.WorkerOptions{
		ServiceURL: server.URL, APIKey: actor.key, BrokerURL: os.Getenv("TEST_BROKER_URL"), WorkerID: "schedule-worker",
		Handlers: []elcapitan.TaskHandler{integrationtest.NewHandler(task, func(_ context.Context, assignment elcapitan.Task) (elcapitan.HandlerResult, error) {
			execution := executions.Add(1)
			switch {
			case assignment.PendingResume != nil:
				return elcapitan.HandlerResult{}, elcapitan.Permanent(errors.New("rejected by test"))
			case execution == 1:
				return elcapitan.Suspend(elcapitan.Suspension{Checkpoint: json.RawMessage("null"), Request: json.RawMessage("null")}), nil
			}
			return elcapitan.Success(json.RawMessage("null")), nil
		})},
	})
	raw, _ := registryHTTP(t, server.URL, http.MethodPost, testSchedulesPath, actor.key, "delayed",
		`{"name":"delayed","definition":{"name":"delayed.flow"},"type":"interval","interval":"1h","input":{}}`, http.StatusCreated)
	var item scheduleBody
	if err := json.Unmarshal([]byte(raw), &item); err != nil {
		t.Fatal(err)
	}
	history := func() []elcapitan.WorkflowRunSummary {
		page, err := client.ListWorkflowRuns(ctx, elcapitan.ListWorkflowRunsOptions{ScheduleID: item.ID})
		if err != nil {
			t.Fatal(err)
		}
		slices.SortFunc(page.Items, func(first, second elcapitan.WorkflowRunSummary) int {
			return first.ScheduledAt.Compare(*second.ScheduledAt)
		})
		return page.Items
	}

	var suspended elcapitan.TaskExecution
	awaitWorkerCondition(t, ctx, "scheduled task suspension", func() bool {
		tasks, err := client.ListTasks(ctx, elcapitan.ListTasksOptions{Status: "suspended"})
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
	if _, err := client.ResumeTask(ctx, suspended.ID, suspended.ActiveSuspension.ID, elcapitan.ResumeTaskRequest{
		IdempotencyKey: "resume", Input: json.RawMessage("true"),
	}); err != nil {
		t.Fatal(err)
	}

	awaitWorkerCondition(t, ctx, "three scheduled runs", func() bool { return len(history()) >= 3 })
	registryHTTP(t, server.URL, http.MethodDelete, testSchedulesPath+"/"+item.ID, actor.key, "", "", http.StatusNoContent)
	runs := history()
	if runs[0].Status != elcapitan.WorkflowRunFailed || runs[1].Status != elcapitan.WorkflowRunSucceeded {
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

func removeTenantProvisioningSchema(t *testing.T, database *postgres.Database) {
	t.Helper()
	integrationtest.ExecSQL(t, database, "DROP TABLE tenant_creations, tenant_broker_accounts")
	integrationtest.ExecSQL(t, database, "ALTER TABLE tenants DROP COLUMN status")
	integrationtest.ExecSQL(t, database, "ALTER TABLE api_keys DROP COLUMN IF EXISTS can_read_broker_credentials")
}

func removeDefinitionDisplayNames(t *testing.T, database *postgres.Database) {
	t.Helper()
	// Dropping the columns also drops their constraints.
	integrationtest.ExecSQL(t, database, "ALTER TABLE task_definitions DROP COLUMN display_name")
	integrationtest.ExecSQL(t, database, "ALTER TABLE workflow_definitions DROP COLUMN display_name")
}
