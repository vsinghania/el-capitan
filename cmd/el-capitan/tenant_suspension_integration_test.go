//go:build integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/execution"
	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/orchestration"
	"github.com/vsinghania/el-capitan/internal/platform/telemetry"
	"github.com/vsinghania/el-capitan/internal/task"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
	"github.com/vsinghania/el-capitan/sdk/go"
	"gorm.io/gorm"
)

func TestSuspensionBlocksEveryTenantOperationExceptWorkers(t *testing.T) {
	fixture := newProvisioningFixture(t)
	suspended := fixture.create(t, "suspended", http.StatusCreated)
	unrelated := fixture.create(t, "unrelated", http.StatusCreated)
	path := adminTenantsPath + "/" + string(suspended.Tenant.ID)
	for range 2 {
		var changed cliTenant
		fixture.send(t, http.MethodPatch, path, "", `{"status":"suspended"}`, http.StatusOK, &changed)
		if changed.Status != tenant.StatusSuspended {
			t.Fatalf("tenant status = %s", changed.Status)
		}
	}
	for _, body := range []string{`{"status":"provisioning"}`, `{"status":"deleted"}`, `{}`} {
		fixture.send(t, http.MethodPatch, path, "", body, http.StatusBadRequest, nil)
	}
	fixture.send(t, http.MethodPatch, adminTenantsPath+"/missing", "", `{"status":"active"}`, http.StatusNotFound, nil)

	raw, err := os.ReadFile("../../api/openapi.json")
	if err != nil {
		t.Fatal(err)
	}
	var contract struct {
		Paths map[string]map[string]json.RawMessage `json:"paths"`
	}
	if err := json.Unmarshal(raw, &contract); err != nil {
		t.Fatal(err)
	}
	parameter := regexp.MustCompile(`\{[^}]+\}`)
	blocked := 0
	for template, operations := range contract.Paths {
		if !strings.HasPrefix(template, "/v1/") || strings.HasPrefix(template, "/v1/admin/") {
			continue
		}
		for method := range operations {
			if method == "parameters" {
				continue
			}
			method, route := strings.ToUpper(method), parameter.ReplaceAllString(template, "1")
			if template == "/v1/tenants/me" {
				registryHTTP(t, fixture.server.URL, method, route, suspended.APIKey.Key, "", "", http.StatusOK)
				continue
			}
			if strings.HasPrefix(template, "/v1/workers/") {
				// An empty body reaches validation, so authentication passed.
				registryHTTP(t, fixture.server.URL, method, route, suspended.APIKey.Key, "", "{}", http.StatusBadRequest)
				continue
			}
			body, _ := registryHTTP(t, fixture.server.URL, method, route, suspended.APIKey.Key, "blocked", "{}", http.StatusForbidden)
			// A HEAD response has no body, so only its status shows the rejection.
			if method != http.MethodHead && !strings.Contains(body, `"code":"tenant_suspended"`) {
				t.Errorf("%s %s returned %s", method, template, body)
			}
			blocked++
		}
	}
	if blocked < 20 {
		t.Fatalf("only %d operations were checked", blocked)
	}

	if _, err := registryTestClient(t, fixture.server.URL, unrelated.APIKey.Key).ListTasks(t.Context(), elcapitan.ListTasksOptions{}); err != nil {
		t.Fatalf("suspension affected another tenant: %v", err)
	}
	fixture.send(t, http.MethodPatch, path, "", `{"status":"active"}`, http.StatusOK, nil)
	client := registryTestClient(t, fixture.server.URL, suspended.APIKey.Key)
	if _, err := client.ListTasks(t.Context(), elcapitan.ListTasksOptions{}); err != nil {
		t.Fatalf("reactivated tenant kept its key but was rejected: %v", err)
	}
	if current, err := client.GetCurrentTenant(t.Context()); err != nil || current.Status != elcapitan.TenantActive ||
		current.ID != string(suspended.Tenant.ID) {
		t.Fatalf("current tenant = %+v, %v", current, err)
	}
}

func backendPID(t *testing.T, transaction *gorm.DB) int {
	t.Helper()
	var pid int
	if err := transaction.Raw("SELECT pg_backend_pid()").Row().Scan(&pid); err != nil {
		t.Fatal(err)
	}
	return pid
}

func setTenantStatus(t *testing.T, fixture lifecycleDatabaseFixture, status tenant.Status) {
	t.Helper()
	fixture.exec(t, "UPDATE tenants SET status = ? WHERE id = ?", status, fixture.scope.TenantID)
}

// A request can pass authentication before the suspension commits. Admission
// must wait for that commit and then see it.
func TestAdmissionRechecksSuspensionInItsTransaction(t *testing.T) {
	fixture := timedTaskFixture(t, time.Hour)
	runs := workflowLifecycleAdmission(t, fixture)
	waiting := fixture.submit(t, "waiting")
	claim, assignment := fixture.claim(t, waiting, "waiting-worker")
	resume := suspendTimedTask(t, fixture, claim, assignment)
	spec := workflowdefinition.Spec{Output: []byte("null"), OutputSchema: []byte("true"),
		Nodes: []workflowdefinition.NodeSpec{orchestrationNode(fixture, "root", "{}")}}

	for name, admit := range map[string]func(context.Context) error{
		"task": func(ctx context.Context) error {
			_, _, err := fixture.tasks.Submit(ctx, fixture.scope, task.SubmitRequest{
				Key: "raced", Definition: taskdefinition.VersionReference{Name: fixture.definition.Name, Version: 1}, Input: []byte(`{"numbers":[1]}`),
			})
			return err
		},
		"run": func(ctx context.Context) error {
			_, _, err := runs.Submit(ctx, fixture.scope, workflowrun.SubmitRequest{Key: "raced", Input: []byte("null"), InlineDefinition: &spec})
			return err
		},
		"definition": func(ctx context.Context) error {
			_, _, err := fixture.registry.Register(ctx, fixture.scope, taskdefinition.RegisterRequest{
				Key: "raced", Name: "raced.task", InputSchema: []byte("true"), OutputSchema: []byte("true"),
			})
			return err
		},
		"resume": func(ctx context.Context) error {
			_, err := fixture.execution.Resume(ctx, fixture.scope, resume)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			suspension := fixture.database.ORM().WithContext(ctx).Begin()
			defer suspension.Rollback()
			if err := suspension.Exec("UPDATE tenants SET status = 'suspended' WHERE id = ?", fixture.scope.TenantID).Error; err != nil {
				t.Fatal(err)
			}
			blocker := backendPID(t, suspension)
			result := make(chan error, 1)
			go func() { result <- admit(ctx) }()
			integrationtest.Await(t, ctx, "admission to wait for the suspension", func() bool {
				var waiters int
				err := fixture.database.ORM().Raw(`
					SELECT count(*) FROM pg_stat_activity
					WHERE wait_event_type = 'Lock' AND ? = ANY (pg_blocking_pids(pid))
				`, blocker).Row().Scan(&waiters)
				return err == nil && waiters == 1
			})
			if err := suspension.Commit().Error; err != nil {
				t.Fatal(err)
			}
			if err := <-result; !errors.Is(err, tenant.ErrSuspended) {
				t.Fatalf("admission returned %v", err)
			}
			setTenantStatus(t, fixture, tenant.StatusActive)
		})
	}
	var admitted int
	if err := fixture.database.ORM().Raw("SELECT count(*) FROM tasks").Row().Scan(&admitted); err != nil || admitted != 1 {
		t.Fatalf("%d tasks exist, %v", admitted, err)
	}
	if _, err := fixture.execution.Resume(t.Context(), fixture.scope, resume); err != nil {
		t.Fatalf("resume after reactivation: %v", err)
	}
}

func TestSuspendedTenantDrainsAcceptedWork(t *testing.T) {
	fixture := newLifecycleDatabaseFixture(t)
	runs := workflowLifecycleAdmission(t, fixture)
	service := newWorkflowOrchestration(t, fixture.database, telemetry.New(), orchestration.DefaultOptions())
	run, nodes := admitOrchestrationRun(t, fixture, runs, "draining", workflowdefinition.Spec{
		OutputSchema: []byte("true"), Output: []byte("null"),
		Nodes: []workflowdefinition.NodeSpec{
			orchestrationNode(fixture, "root", "{}"),
			orchestrationNode(fixture, "dependent", "{}", "root"),
		},
	})
	queued := fixture.submit(t, "queued")
	running := fixture.submit(t, "running")
	runningClaim, runningAssignment := fixture.claim(t, running, "running-worker")
	retried := fixture.submit(t, "retried")
	retriedClaim, retriedAssignment := fixture.claim(t, retried, "retried-worker")
	lost := fixture.submit(t, "lost")
	_, lostAssignment := fixture.claim(t, lost, "lost-worker")
	setTenantStatus(t, fixture, tenant.StatusSuspended)

	// A running attempt keeps its lease, saves progress and commits.
	if _, err := fixture.execution.RenewLease(t.Context(), fixture.scope, ownerFor(runningClaim, runningAssignment)); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	if _, err := fixture.execution.Checkpoint(t.Context(), fixture.scope, execution.CheckpointOperation{
		Ownership: ownerFor(runningClaim, runningAssignment), OperationID: "progress",
		ExpectedRevision: runningAssignment.CheckpointRevision, State: []byte("null"),
	}); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	complete := func(claim execution.Claim, assignment *execution.Assignment) {
		t.Helper()
		completion := completionFor(claim, assignment)
		completion.Result = []byte(`{"sum":6}`)
		if err := fixture.execution.CompleteAttempt(t.Context(), fixture.scope, completion); err != nil {
			t.Fatal(err)
		}
	}
	complete(runningClaim, runningAssignment)

	// A failed attempt and a lost worker are both retried.
	failure := completionFor(retriedClaim, retriedAssignment)
	failure.ErrorCode = execution.RetryableFailure
	if err := fixture.execution.CompleteAttempt(t.Context(), fixture.scope, failure); err != nil {
		t.Fatal(err)
	}
	fixture.expireLease(t, lostAssignment.AttemptID)
	fixture.sweepTogether(t)
	fixture.exec(t, "UPDATE tasks SET next_eligible_at = clock_timestamp() WHERE status = 'retry_wait'")
	fixture.sweepTogether(t)
	for _, item := range []task.Task{queued, retried, lost} {
		complete(fixture.claim(t, item, "drain-"+item.ID))
	}

	completeWorkflowTask(t, fixture, nodes["root"], "", `{"sum":6}`)
	service.Poll(t.Context())
	completeWorkflowTask(t, fixture, readOrchestrationNodes(t, fixture, runs, run.ID)["dependent"], "", `{"sum":6}`)
	service.Poll(t.Context())
	requireRunOutcome(t, fixture, runs, run.ID, workflowrun.Succeeded, "null", "")
	var open int
	if err := fixture.database.ORM().Raw("SELECT count(*) FROM tasks WHERE status <> 'succeeded'").Row().Scan(&open); err != nil || open != 0 {
		t.Fatalf("%d accepted tasks did not finish: %v", open, err)
	}
}
