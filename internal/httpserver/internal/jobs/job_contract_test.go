package jobs_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/vsinghania/workflow-engine/internal/httpserver/internal/jobs"
	"github.com/vsinghania/workflow-engine/internal/job"
	"github.com/vsinghania/workflow-engine/internal/platform/jsondocument"
	"github.com/vsinghania/workflow-engine/internal/platform/telemetry"
	"github.com/vsinghania/workflow-engine/internal/task"
)

type repositoryStub struct {
	err   error
	found *job.Job
}

func (repository repositoryStub) FindSubmission(
	context.Context,
	string,
) (job.ExistingSubmission, bool, error) {
	return job.ExistingSubmission{}, false, repository.err
}

func (repositoryStub) Accept(context.Context, job.Submission) (job.Job, bool, error) {
	return job.Job{}, false, errors.New("unexpected acceptance")
}

func (repository repositoryStub) GetJob(context.Context, string) (job.Job, error) {
	if repository.found != nil {
		return *repository.found, nil
	}
	return job.Job{}, repository.err
}

type healthyDependencies struct{}

func (healthyDependencies) Ready() bool {
	return true
}

func (healthyDependencies) Ping(context.Context) error {
	return nil
}

func (healthyDependencies) ValidateInput(context.Context, string, []byte) error {
	return nil
}

func TestInternalErrorsAreSanitizedAndMatchContract(t *testing.T) {
	var logs bytes.Buffer
	previousLogger := slog.Default()
	// SetDefault also redirects the standard log package's output.
	previousLogOutput, previousLogFlags := log.Writer(), log.Flags()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() {
		slog.SetDefault(previousLogger)
		log.SetOutput(previousLogOutput)
		log.SetFlags(previousLogFlags)
	})

	repository := repositoryStub{err: errors.New("private diagnostic and hidden_password")}
	handler := handlerFor(t, repository)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/v1/jobs/example", nil))
	if response.Code != 500 || bytes.Contains(response.Body.Bytes(), []byte("hidden_password")) {
		t.Fatal("internal diagnostic was exposed to HTTP")
	}
	if bytes.Contains(logs.Bytes(), []byte("hidden_password")) {
		t.Fatal("internal diagnostic was exposed to logs")
	}
	if !bytes.Contains(logs.Bytes(), []byte(`"operation":"GET /v1/jobs/{id}"`)) {
		t.Fatal("operation log did not use the matched route template")
	}
	validateContract(t, "Error", response.Body.Bytes())
}

func handlerFor(t *testing.T, repository repositoryStub) http.Handler {
	t.Helper()
	metrics := telemetry.New()
	service, err := job.NewService(job.Dependencies{
		SubmissionRepository: repository,
		InspectionRepository: repository,
		InputValidator:       healthyDependencies{},
		Broker:               healthyDependencies{},
		AcceptanceObserver:   metrics,
		CanonicalizeInput:    jsondocument.Canonicalize,
		NewDurableID: func() string {
			return "generated_id"
		},
	}, job.Options{PolicyLimits: task.DefaultPolicyLimits()})
	if err != nil {
		t.Fatal(err)
	}
	controller, err := jobs.NewHandler(service, nil)
	if err != nil {
		t.Fatal(err)
	}
	mux := chi.NewRouter()
	controller.RegisterRoutes(mux)
	return mux
}

func TestJobResponseMatchesPublishedContract(t *testing.T) {
	accepted := job.Job{
		ID:            "job_id",
		TaskID:        "task_id",
		Type:          "demo.sum.v1",
		Status:        job.Queued,
		Policy:        task.DefaultPolicy(),
		CorrelationID: "trace_id",
		CreatedAt:     time.Now().UTC(),
		UpdatedAt:     time.Now().UTC(),
	}
	handler := handlerFor(t, repositoryStub{found: &accepted})
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/v1/jobs/job_id", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("inspection returned %d", response.Code)
	}
	validateContract(t, "Job", response.Body.Bytes())
}

func validateContract(t *testing.T, name string, raw []byte) {
	t.Helper()
	specification, err := os.ReadFile("../../../../api/openapi.json")
	if err != nil {
		t.Fatal(err)
	}
	var document any
	if err := json.Unmarshal(specification, &document); err != nil {
		t.Fatal(err)
	}
	compiler := jsonschema.NewCompiler()
	if err := compiler.AddResource("urn:workflow:openapi", document); err != nil {
		t.Fatal(err)
	}
	compiled, err := compiler.Compile("urn:workflow:openapi#/components/schemas/" + name)
	if err != nil {
		t.Fatal(err)
	}
	value, err := jsondocument.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := compiled.Validate(value); err != nil {
		t.Fatal(err)
	}
}

func TestJobRoutingMethodsAndEncodedIdentifiers(t *testing.T) {
	handler := handlerFor(t, repositoryStub{found: &job.Job{ID: "job_id"}})
	for _, route := range []struct {
		method string
		path   string
		status int
		allow  string
	}{
		{http.MethodGet, "/v1/jobs/job_id", http.StatusOK, ""},
		{http.MethodHead, "/v1/jobs/job_id", http.StatusOK, ""},
		{http.MethodGet, "/v1/jobs/job%5Fid", http.StatusOK, ""},
		{http.MethodGet, "/v1/jobs/job%2Fid", http.StatusBadRequest, ""},
		{http.MethodGet, "/v1/jobs/job%252Did", http.StatusBadRequest, ""},
		{http.MethodGet, "/v1/jobs", http.StatusMethodNotAllowed, "POST"},
		{http.MethodHead, "/v1/jobs", http.StatusMethodNotAllowed, "POST"},
		{http.MethodPut, "/v1/jobs", http.StatusMethodNotAllowed, "POST"},
		{http.MethodOptions, "/v1/jobs", http.StatusMethodNotAllowed, "POST"},
		{http.MethodPost, "/v1/jobs/job_id", http.StatusMethodNotAllowed, "GET, HEAD"},
		{http.MethodOptions, "/v1/jobs/job_id", http.StatusMethodNotAllowed, "GET, HEAD"},
	} {
		t.Run(route.method+" "+route.path, func(t *testing.T) {
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, httptest.NewRequest(route.method, route.path, nil))
			if response.Code != route.status || response.Header().Get("Allow") != route.allow {
				t.Fatalf("unexpected routing response: status=%d allow=%q body=%s",
					response.Code, response.Header().Get("Allow"), response.Body.String())
			}
			if response.Code >= 400 {
				validateContract(t, "Error", response.Body.Bytes())
			}
		})
	}
}
