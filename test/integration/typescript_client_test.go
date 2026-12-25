//go:build integration && reliability

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/execution"
	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	workflow "github.com/vsinghania/el-capitan/sdk/go"
)

const (
	typeScriptTaskDefinition = "phase2.echo"
	typeScriptWorkflow       = "phase2.echo-workflow"
	typeScriptWorkflowInput  = `{"value":9223372036854775807,"zero":0,"flag":false,"nil":null}`
)

type typeScriptClientResult struct {
	DefinitionID        string `json:"definition_id"`
	TaskID              string `json:"task_id"`
	ResumedTaskID       string `json:"resumed_task_id"`
	ResumedSuspensionID string `json:"resumed_suspension_id"`
	ResumeDispatchID    string `json:"resume_dispatch_id"`
	TerminateRunID      string `json:"terminate_run_id"`
	TerminatedTaskID    string `json:"terminated_task_id"`
	TerminateSuspension string `json:"terminate_suspension_id"`
}

func TestTypeScriptClientIndependentConsumerAndReplay(t *testing.T) {
	script := os.Getenv("TEST_TYPESCRIPT_CLIENT_SCRIPT")
	if script == "" {
		t.Fatal("TEST_TYPESCRIPT_CLIENT_SCRIPT must point to the installed package consumer script")
	}

	binary := buildReliabilityEngine(t)
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	database, options := postgrestest.New(t, true)
	brokerURL := os.Getenv("TEST_BROKER_URL")
	actor := integrationtest.NewActor(t, database, "typescript")
	other := integrationtest.NewActor(t, database, "typescript-other")
	definitions := integrationtest.DefinitionService(t, database)
	policy := taskpolicy.DefaultPolicy()
	_, _, err := definitions.InstallGlobal(ctx, taskdefinition.RegisterRequest{
		Key: "install-global", Name: "phase2.global", InputSchema: []byte("true"), OutputSchema: []byte("true"),
		Policy: taskpolicy.Overrides{
			MaxAttempts: &policy.MaxAttempts, MaxSuspensions: &policy.MaxSuspensions,
			AttemptTimeout: &policy.AttemptTimeout, RetryBase: &policy.RetryBase, RetryCap: &policy.RetryCap,
		},
	}, 1)
	if err != nil {
		t.Fatal(err)
	}
	engine := startReliabilityEngine(t, ctx, binary, options.URL, brokerURL)
	proxy := startClientFaultProxy(t, engine.endpoint, []string{
		"ts-definition", "ts-task", "ts-resume", "go-definition", "go-run", "go-terminate",
	})
	client := integrationtest.Client(t, proxy.URL, actor.Key)

	setup := runTypeScriptConsumer(t, ctx, script, proxy.URL, actor.Key, other.Key, "setup")
	t.Cleanup(func() { integrationtest.RemoveQueues(t, brokerURL, string(actor.Scope.TenantID), setup.DefinitionID) })
	ref := workflow.DefinitionReference{Name: typeScriptTaskDefinition, Version: 1}
	workerOptions := workflow.WorkerOptions{
		ServiceURL: engine.endpoint, BrokerURL: brokerURL, APIKey: actor.Key, WorkerID: "typescript-test-worker",
		Handlers: map[workflow.DefinitionReference]workflow.HandlerRegistration{ref: {Handler: executeTypeScriptTask}},
	}
	stopWorker, workerDone := integrationtest.StartWorker(t, ctx, workerOptions)
	defer func() { stopWorker(); <-workerDone }()

	node := integrationtest.WorkflowNode("echo", ref, `{"$ref":{"source":"workflow_input","pointer":""}}`)
	node.ExecutionPolicy = &workflow.TaskDefinitionPolicyOverrides{TaskTimeoutMS: new(int64(45000))}
	output := json.RawMessage(`{"$ref":{"source":"node_output","node":"echo","pointer":""}}`)
	definition, created, err := client.RegisterWorkflowDefinition(ctx, workflow.RegisterWorkflowDefinitionRequest{
		IdempotencyKey: "go-definition", Name: typeScriptWorkflow, Nodes: []workflow.WorkflowNode{node}, Output: output,
	})
	if err != nil || created || definition.Version != 1 {
		t.Fatalf("register workflow through lost response: created=%t version=%d err=%v", created, definition.Version, err)
	}
	goRun, created, err := client.SubmitWorkflow(ctx, workflow.SubmitWorkflowRequest{
		IdempotencyKey: "go-run", CorrelationID: "go-run-trace", Input: json.RawMessage(typeScriptWorkflowInput),
		Definition: &workflow.WorkflowDefinitionReference{Name: typeScriptWorkflow, Version: 1},
	})
	if err != nil || created {
		t.Fatalf("submit workflow through lost response: created=%t err=%v", created, err)
	}

	scenario := runTypeScriptConsumer(t, ctx, script, proxy.URL, actor.Key, other.Key, "execute", definition.ID, goRun.ID)
	task, created, err := client.SubmitTask(ctx, workflow.SubmitTaskRequest{
		IdempotencyKey: "ts-task", CorrelationID: "ts-task-trace", Definition: ref, Input: json.RawMessage(typeScriptWorkflowInput),
		ExecutionPolicy: &workflow.TaskDefinitionPolicyOverrides{TaskTimeoutMS: new(int64(60000))},
	})
	if err != nil || created || task.ID != scenario.TaskID {
		t.Fatalf("Go replay of TypeScript task changed identity: id=%s created=%t err=%v", task.ID, created, err)
	}
	stopWorker()
	<-workerDone
	resume := runTypeScriptConsumer(t, ctx, script, proxy.URL, actor.Key, other.Key, "resume",
		scenario.ResumedTaskID, scenario.ResumedSuspensionID)
	resumePayload := typeScriptWorkflowInput[:len(typeScriptWorkflowInput)-1] + `,"padding":""}`
	emptySize := len(resumePayload)
	resumePayload = resumePayload[:len(resumePayload)-2] + strings.Repeat("x", execution.MaxInteractionBytes-emptySize) + `"}`
	resumed, err := client.ResumeTask(ctx, scenario.ResumedTaskID, scenario.ResumedSuspensionID,
		workflow.ResumeTaskRequest{IdempotencyKey: "ts-resume", Input: json.RawMessage(resumePayload)})
	if err != nil || resumed.DispatchID != resume.ResumeDispatchID || resumed.SuspensionID != scenario.ResumedSuspensionID {
		t.Fatalf("Go replay of TypeScript resume changed transition: %+v: %v", resumed, err)
	}
	workerOptions.WorkerID = "typescript-replacement-worker"
	stopReplacement, replacementDone := integrationtest.StartWorker(t, ctx, workerOptions)
	defer func() { stopReplacement(); <-replacementDone }()
	runTypeScriptConsumer(t, ctx, script, proxy.URL, actor.Key, other.Key, "resumed",
		scenario.ResumedTaskID, scenario.ResumedSuspensionID)

	terminated, err := client.TerminateTaskSuspension(ctx, scenario.TerminatedTaskID, scenario.TerminateSuspension,
		workflow.TerminateTaskSuspensionRequest{IdempotencyKey: "go-terminate", Reason: "consumer cancelled approval"})
	if err != nil || terminated.SuspensionID != scenario.TerminateSuspension || terminated.Status != "terminated" {
		t.Fatalf("retry termination of exact suspension: %+v: %v", terminated, err)
	}
	runTypeScriptConsumer(t, ctx, script, proxy.URL, actor.Key, other.Key, "terminated",
		scenario.TerminateRunID, scenario.TerminatedTaskID, terminated.SuspensionID)

	runTypeScriptConsumer(t, ctx, script, proxy.URL, actor.Key, other.Key, "schedules")

	var counts struct {
		TaskDefinitionVersions     int
		WorkflowDefinitionVersions int
		Standalone                 int
		GoWorkflowRuns             int
		StandaloneDispatches       int
		ResumeDispatches           int
		TerminatedDispatches       int
		Resumed                    int
		Terminated                 int
	}
	err = database.ORM().WithContext(ctx).Raw(`
		SELECT
			(SELECT count(*) FROM task_definition_versions v JOIN task_definitions d
				ON v.task_definition_id = d.id WHERE d.name = ?) AS task_definition_versions,
			(SELECT count(*) FROM workflow_definition_versions) AS workflow_definition_versions,
			(SELECT count(*) FROM tasks WHERE submission_key = 'ts-task') AS standalone,
			(SELECT count(*) FROM workflow_runs WHERE submission_key = 'go-run') AS go_workflow_runs,
			(SELECT count(*) FROM outbox WHERE task_id = ?) AS standalone_dispatches,
			(SELECT count(*) FROM outbox WHERE task_id = ?) AS resume_dispatches,
			(SELECT count(*) FROM outbox WHERE task_id = ?) AS terminated_dispatches,
			(SELECT count(*) FROM task_suspensions WHERE task_id = ? AND status = 'resumed') AS resumed,
			(SELECT count(*) FROM task_suspensions WHERE task_id = ? AND status = 'terminated') AS terminated
	`, typeScriptTaskDefinition, task.ID, scenario.ResumedTaskID, scenario.TerminatedTaskID,
		scenario.ResumedTaskID, scenario.TerminatedTaskID).Scan(&counts).Error
	if err != nil || counts.TaskDefinitionVersions != 1 || counts.WorkflowDefinitionVersions != 1 ||
		counts.Standalone != 1 || counts.GoWorkflowRuns != 1 || counts.StandaloneDispatches != 1 ||
		counts.ResumeDispatches != 2 || counts.TerminatedDispatches != 1 || counts.Resumed != 1 || counts.Terminated != 1 {
		t.Fatalf("unexpected durable state after replays: %+v: %v", counts, err)
	}
	proxy.verify(t)
	integrationtest.AssertDatabaseInvariants(t, database)
}

func executeTypeScriptTask(ctx context.Context, assignment workflow.Task) (workflow.HandlerResult, error) {
	if assignment.PendingResume != nil {
		if err := assignment.Checkpoint(ctx, workflow.CheckpointRequest{
			State: json.RawMessage(`{"continued":true}`), ConsumeResumeInput: true,
		}); err != nil {
			return workflow.HandlerResult{}, err
		}
		return workflow.Success(assignment.PendingResume.Input), nil
	}
	var input struct{ Suspend bool }
	if err := json.Unmarshal(assignment.Input, &input); err != nil {
		return workflow.HandlerResult{}, err
	}
	if input.Suspend {
		return workflow.Suspend(workflow.Suspension{
			Checkpoint: boundaryDocument(execution.MaxCheckpointBytes, "checkpoint"),
			Request:    boundaryDocument(execution.MaxInteractionBytes, "request"),
		}), nil
	}
	return workflow.Success(assignment.Input), nil
}

func runTypeScriptConsumer(t *testing.T, ctx context.Context, script, endpoint, key, other, phase string, args ...string) typeScriptClientResult {
	t.Helper()
	command := exec.CommandContext(ctx, "node", append([]string{script, phase}, args...)...)
	command.Dir = filepath.Dir(script)
	command.Env = append(os.Environ(), "SDK_ENDPOINT="+endpoint, "SDK_API_KEY="+key, "SDK_OTHER_KEY="+other)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("TypeScript consumer %s failed: %v\n%s", phase, err, output)
	}
	var result typeScriptClientResult
	if err := json.Unmarshal(output, &result); err != nil {
		t.Fatalf("invalid output from TypeScript consumer %s: %v", phase, err)
	}
	return result
}

type faultRequest struct {
	path        string
	body        string
	correlation string
}

type clientFaultProxy struct {
	*httptest.Server
	mu           sync.Mutex
	observations map[string][]faultRequest
	committed    map[string]bool
	failedRead   bool
}

func startClientFaultProxy(t *testing.T, endpoint string, keys []string) *clientFaultProxy {
	t.Helper()
	target, err := url.Parse(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	forward := httputil.NewSingleHostReverseProxy(target)
	proxy := &clientFaultProxy{observations: make(map[string][]faultRequest), committed: make(map[string]bool)}
	for _, key := range keys {
		proxy.observations[key] = nil
	}
	proxy.Server = httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		key := request.Header.Get("Idempotency-Key")
		proxy.mu.Lock()
		previous, tracked := proxy.observations[key]
		if request.Method == http.MethodGet && request.URL.Path == "/v1/task-definitions" && !proxy.failedRead {
			proxy.failedRead = true
			proxy.mu.Unlock()
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		proxy.mu.Unlock()
		if !tracked {
			forward.ServeHTTP(writer, request)
			return
		}
		body, err := io.ReadAll(request.Body)
		if err != nil {
			http.Error(writer, "proxy could not read body", http.StatusBadRequest)
			return
		}
		proxy.mu.Lock()
		proxy.observations[key] = append(proxy.observations[key], faultRequest{
			path: request.URL.RequestURI(), body: string(body), correlation: request.Header.Get("X-Correlation-ID"),
		})
		proxy.mu.Unlock()
		request.Body = io.NopCloser(bytes.NewReader(body))
		if len(previous) != 0 {
			forward.ServeHTTP(writer, request)
			return
		}

		record := httptest.NewRecorder()
		forward.ServeHTTP(record, request)
		if record.Code < 200 || record.Code >= 300 {
			http.Error(writer, record.Body.String(), record.Code)
			return
		}
		proxy.mu.Lock()
		proxy.committed[key] = true
		proxy.mu.Unlock()
		// The engine already wrote a success response after committing. Abort the
		// downstream connection so the SDK only observes a transport failure.
		panic(http.ErrAbortHandler)
	}))
	t.Cleanup(proxy.Close)
	return proxy
}

func (proxy *clientFaultProxy) verify(t *testing.T) {
	t.Helper()
	proxy.mu.Lock()
	defer proxy.mu.Unlock()
	if !proxy.failedRead {
		t.Error("proxy never injected the temporary read failure")
	}
	for key, attempts := range proxy.observations {
		if !proxy.committed[key] || len(attempts) < 2 || attempts[0] != attempts[1] {
			t.Errorf("%s: expected an exact retry of the committed request, got %d attempts", key, len(attempts))
		}
	}
}
