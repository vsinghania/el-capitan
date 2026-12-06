//go:build integration

package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/internal/health"
	"github.com/vsinghania/workflow-engine/internal/httpserver"
	httpHandlerFactory "github.com/vsinghania/workflow-engine/internal/httpserver/factory"
	"github.com/vsinghania/workflow-engine/internal/job"
	"github.com/vsinghania/workflow-engine/internal/platform/identity"
	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
	platformpostgres "github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/workflow-engine/internal/platform/telemetry"
	"github.com/vsinghania/workflow-engine/internal/task"
	taskServiceFactory "github.com/vsinghania/workflow-engine/internal/task/factory"
)

func registrarFor(t *testing.T, database *platformpostgres.Database) *task.Service {
	t.Helper()
	registrar, err := taskServiceFactory.NewPostgresService(database, task.DefaultPolicyLimits())
	if err != nil {
		t.Fatal(err)
	}
	return registrar
}

func integrationDefinition(name string) task.Definition {
	return task.Definition{
		Type:         name,
		InputSchema:  []byte(`{"type":"object","properties":{"number":{"type":"integer"}}}`),
		OutputSchema: []byte(`{"type":"integer"}`),
		Policy:       task.DefaultPolicy(),
	}
}

type testBroker struct {
	available atomic.Bool
}

func (broker *testBroker) Ready() bool {
	return broker.available.Load()
}

func admissionFor(
	t *testing.T,
	database *platformpostgres.Database,
	definitions []task.Definition,
	broker *testBroker,
) job.IService {
	t.Helper()
	inputs, err := taskServiceFactory.NewInputValidator(definitions)
	if err != nil {
		t.Fatal(err)
	}
	repository := NewRepository(database.ORM())
	submitter, err := job.NewService(job.Dependencies{
		SubmissionRepository: repository,
		InspectionRepository: repository,
		InputValidator:       inputs,
		Broker:               broker,
		CanonicalizeInput:    jsondocument.Canonicalize,
		NewDurableID:         identity.NewID,
		AcceptanceObserver:   telemetry.New(),
	}, job.Options{
		Definitions:  definitions,
		PolicyLimits: task.DefaultPolicyLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return submitter
}

func admissionFixture(t *testing.T) (
	*platformpostgres.Database, platformpostgres.Options, job.IService, *testBroker, []task.Definition,
) {
	t.Helper()
	database, options := postgrestest.New(t, true)
	definitions := []task.Definition{integrationDefinition("demo.test.v1")}
	if err := registrarFor(t, database).RegisterCatalog(t.Context(), definitions); err != nil {
		t.Fatal(err)
	}
	broker := &testBroker{}
	broker.available.Store(true)
	return database, options, admissionFor(t, database, definitions, broker), broker, definitions
}

func submission(key string) job.SubmitRequest {
	return job.SubmitRequest{Key: key, Type: "demo.test.v1", Input: []byte(`{"number":3}`)}
}

func assertAdmissionCounts(t *testing.T, database *platformpostgres.Database, expected int64) {
	t.Helper()
	for _, table := range []string{"jobs", "tasks", "outbox"} {
		var count int64
		if err := database.ORM().WithContext(t.Context()).Table(table).Count(&count).Error; err != nil {
			t.Fatal(err)
		}
		if count != expected {
			t.Fatalf("%s contains %d records; expected %d", table, count, expected)
		}
	}
}

func TestConcurrentSubmissionsResolveToOneDurableJob(t *testing.T) {
	database, _, submitter, _, _ := admissionFixture(t)
	const clients = 16
	start := make(chan struct{})
	results := make(chan job.Job, clients)
	errorsFound := make(chan error, clients)
	var acceptedCount atomic.Int64
	var callers sync.WaitGroup
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	for range clients {
		callers.Go(func() {
			<-start
			accepted, created, err := submitter.Submit(ctx, submission("concurrent_key"))
			if err != nil {
				errorsFound <- err
				return
			}
			if created {
				acceptedCount.Add(1)
			}
			results <- accepted
		})
	}
	close(start)
	callers.Wait()
	close(results)
	close(errorsFound)
	for err := range errorsFound {
		t.Fatal(err)
	}
	var id string
	for accepted := range results {
		if id != "" && id != accepted.ID {
			t.Fatal("duplicate key produced different job identities")
		}
		id = accepted.ID
	}
	if acceptedCount.Load() != 1 {
		t.Fatalf("expected exactly one newly accepted job, got %d", acceptedCount.Load())
	}
	assertAdmissionCounts(t, database, 1)

	conflicting := submission("concurrent_key")
	conflicting.Input = []byte(`{"number":4}`)
	if _, _, err := submitter.Submit(t.Context(), conflicting); !errors.Is(err, job.ErrSubmissionConflict) {
		t.Fatalf("changed content was not rejected: %v", err)
	}
}

func TestPolicySnapshotAndDuplicatesSurviveCatalogChanges(t *testing.T) {
	database, _, submitter, broker, definitions := admissionFixture(t)
	original, _, err := submitter.Submit(t.Context(), submission("original_key"))
	if err != nil {
		t.Fatal(err)
	}
	definitions[0].Policy.MaxAttempts = 1
	changed := admissionFor(t, database, definitions, broker)
	duplicate, created, err := changed.Submit(t.Context(), submission("original_key"))
	if err != nil || created || duplicate.Policy != original.Policy {
		t.Fatal("policy change altered accepted work")
	}
	fresh, _, err := changed.Submit(t.Context(), submission("new_policy_key"))
	if err != nil || fresh.Policy.MaxAttempts != 1 {
		t.Fatalf("new submission did not snapshot changed policy: %v", err)
	}

	broker.available.Store(false)
	removed := admissionFor(t, database, nil, broker)
	if _, _, err := removed.Submit(t.Context(), submission("original_key")); err != nil {
		t.Fatalf("catalog removal or broker outage hid an accepted job: %v", err)
	}
	_, _, err = changed.Submit(t.Context(), submission("outage_key"))
	if !errors.Is(err, job.ErrBrokerUnavailable) {
		t.Fatalf("new work was accepted during outage: %v", err)
	}
	assertAdmissionCounts(t, database, 2)
}

func TestCanonicalSubmissionIdentity(t *testing.T) {
	database, _, submitter, _, _ := admissionFixture(t)
	request := submission("canonical_key")
	request.Input = []byte(`{"number":1,"extra":[2,1]}`)
	original, _, err := submitter.Submit(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	request.Input = []byte(`{ "extra": [2,1], "number": 1 }`)
	duplicate, created, err := submitter.Submit(t.Context(), request)
	if err != nil || created || duplicate.ID != original.ID {
		t.Fatal("canonical equivalent requests did not resolve to the same job")
	}
	for _, changed := range []string{
		`{"number":1.0,"extra":[2,1]}`,
		`{"number":1,"extra":[1,2]}`,
	} {
		request.Input = []byte(changed)
		if _, _, err := submitter.Submit(t.Context(), request); !errors.Is(err, job.ErrSubmissionConflict) {
			t.Fatalf("content change did not conflict: %v", err)
		}
	}
	assertAdmissionCounts(t, database, 1)
}

func TestConcurrentConflictingContentHasOneWinner(t *testing.T) {
	database, _, submitter, _, _ := admissionFixture(t)
	start := make(chan struct{})
	results := make(chan error, 2)
	var callers sync.WaitGroup
	for _, input := range []string{`{"number":1}`, `{"number":2}`} {
		callers.Go(func() {
			<-start
			request := submission("conflicting_key")
			request.Input = []byte(input)
			_, _, err := submitter.Submit(t.Context(), request)
			results <- err
		})
	}
	close(start)
	callers.Wait()
	close(results)
	winners, conflicts := 0, 0
	for err := range results {
		switch {
		case err == nil:
			winners++
		case errors.Is(err, job.ErrSubmissionConflict):
			conflicts++
		default:
			t.Fatal(err)
		}
	}
	if winners != 1 || conflicts != 1 {
		t.Fatal("concurrent conflicting submissions did not resolve to one winner")
	}
	assertAdmissionCounts(t, database, 1)
}

func TestOutboxFailureRollsBackAcceptance(t *testing.T) {
	database, _, submitter, _, _ := admissionFixture(t)
	const failureTrigger = `
        CREATE FUNCTION reject_dispatch() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION 'test outbox insert failure';
        END;
        $$;
        CREATE TRIGGER reject_dispatch
        BEFORE INSERT ON outbox
        FOR EACH ROW EXECUTE FUNCTION reject_dispatch();
    `
	if err := database.ORM().WithContext(t.Context()).Exec(failureTrigger).Error; err != nil {
		t.Fatal(err)
	}
	if _, _, err := submitter.Submit(t.Context(), submission("rollback_key")); err == nil {
		t.Fatal("outbox failure was ignored")
	}
	assertAdmissionCounts(t, database, 0)
}

func TestAcceptedJobSurvivesRepositoryReopen(t *testing.T) {
	database, options, submitter, _, _ := admissionFixture(t)
	accepted, _, err := submitter.Submit(t.Context(), submission("retained_key"))
	if err != nil {
		t.Fatal(err)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := platformpostgres.Open(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	loaded, err := NewRepository(reopened.ORM()).GetJob(t.Context(), accepted.ID)
	if err != nil || loaded != accepted {
		t.Fatalf("durable job changed after reopen: %v", err)
	}
	assertAdmissionCounts(t, reopened, 1)
}

func TestHTTPAdmissionAndOutageContract(t *testing.T) {
	database, _, submitter, broker, _ := admissionFixture(t)
	metrics := telemetry.New()
	readiness, err := health.NewService(database, broker)
	if err != nil {
		t.Fatal(err)
	}
	handlerFactory := httpHandlerFactory.HandlerFactory{
		Jobs: httpHandlerFactory.JobHandlerDependencies{
			JobService: submitter,
		},
		Readiness: readiness,
		Options: httpserver.Options{
			RequestTimeout: 5 * time.Second,
			Metrics:        metrics,
		},
	}
	handler, err := handlerFactory.Build()
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()
	client := &http.Client{Timeout: 5 * time.Second}
	post := func(body, key, mediaType string) (int, []byte) {
		t.Helper()
		request, err := http.NewRequestWithContext(
			t.Context(), http.MethodPost, server.URL+"/v1/jobs", strings.NewReader(body),
		)
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Content-Type", mediaType)
		request.Header.Set("Idempotency-Key", key)
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		raw, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatal(err)
		}
		return response.StatusCode, raw
	}
	const body = `{"type":"demo.test.v1","input":{"number":3}}`
	status, raw := post(body, "http_key", "application/json; charset=utf-8")
	if status != http.StatusAccepted {
		t.Fatalf("submission status=%d, body=%s", status, raw)
	}
	var accepted struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(raw, &accepted); err != nil {
		t.Fatal(err)
	}
	const maxRequestBodyBytes = 256 * 1024 // Published HTTP request limit.
	for _, test := range []struct {
		body      string
		key       string
		mediaType string
		status    int
	}{
		{body, "http_key", "application/json", 200},
		{strings.Replace(body, ":3", ":4", 1), "http_key", "application/json", 409},
		{body, "", "application/json", 400},
		{body, "media_key", "text/plain", 415},
		{`{"type":"demo.test.v1","input":{"number":"bad"}}`, "bad_schema", "application/json", 400},
		{body + " {}", "trailing_key", "application/json", 400},
		{`{"type":"demo.test.v1","input":{},"extra":1}`, "extra_key", "application/json", 400},
		{`{"type":"demo.test.v1","input":{"number":1,"number":2}}`, "duplicate_json", "application/json", 400},
		{strings.Repeat(" ", maxRequestBodyBytes+1), "large_body", "application/json", 413},
		{`{"type":"demo.test.v1","input":{"padding":"` + strings.Repeat("x", job.MaxInputBytes) + `"}}`,
			"large_input", "application/json", 413},
	} {
		if status, _ := post(test.body, test.key, test.mediaType); status != test.status {
			t.Errorf("key %q: expected %d, got %d", test.key, test.status, status)
		}
	}
	broker.available.Store(false)
	if status, _ := post(body, "http_key", "application/json"); status != 200 {
		t.Fatal("outage prevented duplicate lookup")
	}
	if status, _ := post(body, "new_outage_key", "application/json"); status != 503 {
		t.Fatal("outage allowed new work")
	}

	for path, expected := range map[string]int{
		"/v1/jobs/" + accepted.ID: 200,
		"/v1/jobs/missing":        404,
		"/healthz":                200,
		"/readyz":                 503,
		"/metrics":                200,
	} {
		request, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+path, nil)
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		if response.StatusCode != expected {
			t.Errorf("%s returned %d, expected %d", path, response.StatusCode, expected)
		}
		result, _ := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if bytes.Contains(result, []byte("submission_key")) || bytes.Contains(result, []byte(`"input"`)) {
			t.Fatal("inspection exposed submission key or input payload")
		}
	}
	assertAdmissionCounts(t, database, 1)
}
