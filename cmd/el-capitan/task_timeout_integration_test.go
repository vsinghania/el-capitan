//go:build integration

package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	dispatchServiceFactory "github.com/vsinghania/el-capitan/internal/dispatch/factory"
	"github.com/vsinghania/el-capitan/internal/execution"
	"github.com/vsinghania/el-capitan/internal/orchestration"
	"github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/el-capitan/internal/platform/telemetry"
	"github.com/vsinghania/el-capitan/internal/task"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
	"github.com/vsinghania/el-capitan/sdk/go"
)

func TestTaskTimeoutPolicyRoundTrip(t *testing.T) {
	db, _ := postgrestest.New(t, true)
	actor := newIntegrationActor(t, db, "timeout")
	server := registryTestServer(t, db)
	client := registryTestClient(t, server.URL, actor.key)
	ctx := t.Context()
	registration := elcapitan.RegisterTaskDefinitionRequest{
		Name:                   "timed.task",
		IdempotencyKey:         "timed-definition",
		InputSchema:            []byte("true"),
		OutputSchema:           []byte("true"),
		DefaultExecutionPolicy: &elcapitan.TaskDefinitionPolicyOverrides{TaskTimeoutMS: new(int64(90000))},
	}
	version, created, err := client.RegisterTaskDefinition(ctx, registration)
	if err != nil || !created || version.DefaultExecutionPolicy.TaskTimeoutMS == nil || *version.DefaultExecutionPolicy.TaskTimeoutMS != 90000 {
		t.Fatalf("register timed definition: %+v %t %v", version, created, err)
	}
	ref := elcapitan.DefinitionReference{Name: version.Name, Version: version.Version}
	definition, err := client.GetTaskDefinitionVersion(ctx, ref.Name, ref.Version, elcapitan.GetTaskDefinitionVersionOptions{})
	if err != nil || definition.DefaultExecutionPolicy.TaskTimeoutMS == nil || *definition.DefaultExecutionPolicy.TaskTimeoutMS != 90000 {
		t.Fatalf("get timed definition: %+v %v", definition, err)
	}
	request := elcapitan.SubmitTaskRequest{Definition: ref, Input: []byte("null"), IdempotencyKey: "default"}
	inherited, _, err := client.SubmitTask(ctx, request)
	if err != nil || inherited.ExecutionPolicy.TaskTimeoutMS == nil || *inherited.ExecutionPolicy.TaskTimeoutMS != 90000 {
		t.Fatalf("default timeout: %+v %v", inherited, err)
	}
	request.IdempotencyKey = "override"
	request.ExecutionPolicy = &elcapitan.TaskDefinitionPolicyOverrides{TaskTimeoutMS: new(int64(120000))}
	accepted, created, err := client.SubmitTask(ctx, request)
	if err != nil || !created || accepted.ExecutionPolicy.TaskTimeoutMS == nil || *accepted.ExecutionPolicy.TaskTimeoutMS != 120000 {
		t.Fatalf("override: %+v %t %v", accepted, created, err)
	}
	deadline := storedTaskDeadline(t, db, accepted.ID)
	replay, created, err := client.SubmitTask(ctx, request)
	if err != nil || created || replay.ID != accepted.ID || !deadline.Equal(storedTaskDeadline(t, db, accepted.ID)) {
		t.Fatalf("replay: %+v %t %v", replay, created, err)
	}
	request.ExecutionPolicy.TaskTimeoutMS = new(int64(1))
	_, _, err = client.SubmitTask(ctx, request)
	checkRegistryError(t, err, 409, "idempotency_conflict")

	for index, value := range []string{"0", "-1", "1.5", "null", "86400001", "9223372036855", "9223372036854775808"} {
		body := fmt.Sprintf(`{"definition":{"name":"timed.task","version":1},"input":null,"execution_policy":{"task_timeout_ms":%s}}`, value)
		registryHTTP(t, server.URL, http.MethodPost, "/v1/tasks", actor.key, fmt.Sprintf("invalid-%d", index), body, http.StatusUnprocessableEntity)
	}

	graph := elcapitan.RegisterWorkflowDefinitionRequest{
		IdempotencyKey: "timed-workflow",
		Name:           "timed.pipeline",
		Nodes: []elcapitan.WorkflowNode{{
			Key:             "root",
			Kind:            elcapitan.WorkflowTaskNode,
			Definition:      ref,
			Input:           []byte("null"),
			ExecutionPolicy: &elcapitan.TaskDefinitionPolicyOverrides{TaskTimeoutMS: new(int64(30000))},
		}},
		Output: []byte("null"),
	}
	registered, _, err := client.RegisterWorkflowDefinition(ctx, graph)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := client.GetWorkflowDefinitionVersion(ctx, registered.Name, registered.Version)
	if err != nil || len(loaded.Nodes) != 1 || loaded.Nodes[0].ExecutionPolicy == nil ||
		loaded.Nodes[0].ExecutionPolicy.TaskTimeoutMS == nil || *loaded.Nodes[0].ExecutionPolicy.TaskTimeoutMS != 30000 {
		t.Fatalf("workflow override: %+v %v", loaded, err)
	}
	graph.Nodes[0].ExecutionPolicy.TaskTimeoutMS = new(int64(45000))
	_, _, err = client.RegisterWorkflowDefinition(ctx, graph)
	checkRegistryError(t, err, 409, "idempotency_conflict")
}

func storedTaskDeadline(t *testing.T, db *postgres.Database, id string) time.Time {
	t.Helper()
	var deadline time.Time
	if err := db.ORM().Raw("SELECT task_deadline_at FROM tasks WHERE id = ?", id).Row().Scan(&deadline); err != nil {
		t.Fatal(err)
	}
	return deadline
}

func timedTaskFixture(t *testing.T, timeout time.Duration) lifecycleDatabaseFixture {
	t.Helper()
	db, options := postgrestest.New(t, true)
	definition := integrationDefinition(integrationTaskType())
	definition.Policy.TaskTimeout = timeout
	return buildLifecycleDatabaseFixture(t, db, options, definition, execution.DefaultLifecycleOptions())
}

func TestTaskTimeoutUpgradeFromSchema12(t *testing.T) {
	fixture := timedTaskFixture(t, time.Minute)
	ctx, db := t.Context(), fixture.database
	checkIndex := func(wantSuspended bool) {
		t.Helper()
		var predicate string
		err := db.ORM().Raw(`
			SELECT pg_get_expr(indpred, indrelid) FROM pg_index
			WHERE indexrelid = 'tasks_due_deadline'::regclass AND indisvalid
		`).Row().Scan(&predicate)
		if err != nil || !strings.Contains(predicate, "queued") || !strings.Contains(predicate, "retry_wait") ||
			strings.Contains(predicate, "suspended") != wantSuspended {
			t.Fatalf("deadline index predicate: %s, %v", predicate, err)
		}
	}
	checkIndex(false)
	rollback, err := os.ReadFile("../../internal/platform/postgres/migrations/000013_pause_suspended_task_timeout.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	fixture.exec(t, string(rollback))
	removeScheduleSchema(t, db)
	fixture.exec(t, "UPDATE schema_migrations SET version = 12")
	checkIndex(true)
	if err := db.CheckSchema(ctx); !errors.Is(err, postgres.ErrSchemaVersion) {
		t.Fatalf("schema 12 startup: %v", err)
	}

	terminal := fixture.submit(t, "already-failed")
	fixture.exec(t, "UPDATE tasks SET task_deadline_at = statement_timestamp() WHERE id = ?", terminal.ID)
	fixture.sweepTogether(t)
	fixture.readTask(t, terminal.ID, task.Failed)

	item := fixture.submit(t, "retained-wait")
	claim, assignment := fixture.claim(t, item, "before-upgrade")
	resume := suspendTimedTask(t, fixture, claim, assignment)
	remaining := 20*time.Second + 234*time.Microsecond
	pausePastDeadline(t, fixture, resume.SuspensionTarget, remaining)
	anchor := storedTaskDeadline(t, db, item.ID)
	// Admission needs the tenant status, so the current schema stays until the upgrade.
	removeTenantProvisioningSchema(t, db)
	removeDefinitionDisplayNames(t, db)
	if err := postgres.Migrate(ctx, fixture.dbOptions, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := db.CheckSchema(ctx); err != nil {
		t.Fatal(err)
	}
	checkIndex(false)
	fixture.sweepTogether(t)
	fixture.readTask(t, terminal.ID, task.Failed)
	fixture.readTask(t, item.ID, task.Suspended)
	if !anchor.Equal(storedTaskDeadline(t, db, item.ID)) {
		t.Fatal("upgrade changed the paused anchor")
	}
	if _, err := fixture.execution.Resume(ctx, fixture.scope, resume); err != nil {
		t.Fatal(err)
	}
	requireResumedDeadline(t, fixture, resume.SuspensionTarget, remaining)
}

func TestTaskTimeoutBeforeClaimAndWithoutWorkers(t *testing.T) {
	fixture := timedTaskFixture(t, time.Minute)
	first := fixture.submit(t, "late-claim")
	second := fixture.submit(t, "no-worker")
	fixture.exec(t, "UPDATE tasks SET task_deadline_at = clock_timestamp() WHERE id IN (?, ?)", first.ID, second.ID)
	publisher, err := dispatchServiceFactory.NewPostgresService(fixture.database)
	if err != nil {
		t.Fatal(err)
	}
	if pending, err := publisher.ReserveNextPublication(t.Context()); err != nil || pending != nil {
		t.Fatalf("expired dispatch reserved: %+v %v", pending, err)
	}
	claim := execution.Claim{WorkerID: "late", RequestID: "late", TaskID: first.ID, DefinitionVersionID: first.DefinitionVersionID}
	if err := fixture.database.ORM().Raw("SELECT current_dispatch_id FROM tasks WHERE id = ?", first.ID).Row().Scan(&claim.DispatchID); err != nil {
		t.Fatal(err)
	}
	if assignment, err := fixture.execution.ClaimDispatch(t.Context(), fixture.scope, claim); err != nil || assignment != nil {
		t.Fatalf("late claim: %+v %v", assignment, err)
	}
	fixture.readTask(t, first.ID, task.Failed)
	fixture.sweepTogether(t)
	for _, item := range []task.Task{first, second} {
		failed := fixture.readTask(t, item.ID, task.Failed)
		if failed.ErrorCode != execution.TaskTimeout || failed.AttemptCount != 0 || fixture.dispatchCount(t, item.ID) != 1 {
			t.Fatalf("expired queued task: %+v", failed)
		}
		var retired bool
		if err := fixture.database.ORM().Raw("SELECT cancelled_at IS NOT NULL AND claimed_at IS NULL FROM outbox WHERE task_id = ?", item.ID).Row().Scan(&retired); err != nil || !retired {
			t.Fatalf("retire dispatch: %t %v", retired, err)
		}
	}
}

func TestTaskTimeoutAcrossRetriesAndOwnership(t *testing.T) {
	fixture := timedTaskFixture(t, 3*time.Minute)
	item := fixture.submit(t, "retry")
	deadline := storedTaskDeadline(t, fixture.database, item.ID)
	firstClaim, first := fixture.claim(t, item, "first")
	if !first.DeadlineAt.Before(deadline) {
		t.Fatal("first attempt should have its own shorter deadline")
	}
	fixture.exec(t, `
		UPDATE attempts
		SET started_at = statement_timestamp() - interval '2 minutes 1 second',
			lease_expires_at = statement_timestamp() - interval '1 second',
			deadline_at = statement_timestamp() - interval '1 second',
			last_heartbeat_at = NULL
		WHERE id = ?`, first.AttemptID)
	fixture.sweepTogether(t)
	// Full jitter permits zero delay. A concurrent activation scan can
	// already have queued the retry by the time recovery returns.
	recovered, err := fixture.tasks.GetTask(t.Context(), fixture.scope, item.ID)
	if err != nil || recovered.FailureCount != 1 || (recovered.Status != task.RetryWait && recovered.Status != task.Queued) {
		t.Fatalf("first attempt recovery: %+v %v", recovered, err)
	}
	fixture.exec(t, "UPDATE tasks SET next_eligible_at = statement_timestamp() WHERE id = ? AND status = 'retry_wait'", item.ID)
	reopened, err := postgres.Open(t.Context(), fixture.dbOptions)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	fixture = buildLifecycleDatabaseFixture(t, reopened, fixture.dbOptions, fixture.definition, fixture.options)
	fixture.sweepTogether(t)
	fixture.readTask(t, item.ID, task.Queued)
	if !deadline.Equal(storedTaskDeadline(t, reopened, item.ID)) {
		t.Fatal("retry restarted the task budget")
	}
	// Move the persisted deadline closer to simulate queue and backoff time.
	fixture.exec(t, "UPDATE tasks SET task_deadline_at = clock_timestamp() + interval '5 seconds' WHERE id = ?", item.ID)
	deadline = storedTaskDeadline(t, reopened, item.ID)
	claim, assignment := fixture.claim(t, item, "second")
	if assignment.FencingToken != 2 || !assignment.DeadlineAt.Equal(deadline) || !assignment.LeaseExpiresAt.Equal(deadline) ||
		assignment.DeadlineRemaining <= 0 || assignment.DeadlineRemaining > 5*time.Second || assignment.LeaseRemaining != assignment.DeadlineRemaining {
		t.Fatalf("capped assignment: %+v", assignment)
	}
	owner := ownerFor(claim, assignment)
	timing, err := fixture.execution.RenewLease(t.Context(), fixture.scope, owner)
	if err != nil || !timing.DeadlineAt.Equal(deadline) || !timing.LeaseExpiresAt.Equal(deadline) || timing.DeadlineRemaining > assignment.DeadlineRemaining {
		t.Fatalf("renewal: %+v %v", timing, err)
	}
	if _, err := fixture.execution.RenewLease(t.Context(), fixture.scope, ownerFor(firstClaim, first)); !errors.Is(err, execution.ErrStaleOwner) {
		t.Fatalf("superseded owner: %v", err)
	}
	// Move the renewed attempt and task together. The heartbeat must remain
	// inside the half-open lease interval even when the deadline has passed.
	expireTimedAttempt(t, fixture, assignment)
	ctx := t.Context()
	checkpoint := execution.CheckpointOperation{Ownership: owner, OperationID: "late-checkpoint", State: []byte("null")}
	if _, err := fixture.execution.Checkpoint(ctx, fixture.scope, checkpoint); !errors.Is(err, execution.ErrStaleOwner) {
		t.Fatalf("late checkpoint: %v", err)
	}
	if _, err := fixture.execution.Suspend(ctx, fixture.scope, execution.SuspensionOperation{CheckpointOperation: checkpoint, Request: []byte("null")}); !errors.Is(err, execution.ErrStaleOwner) {
		t.Fatalf("late suspension: %v", err)
	}
	if _, err := fixture.execution.RenewLease(ctx, fixture.scope, owner); !errors.Is(err, execution.ErrStaleOwner) {
		t.Fatalf("late renewal: %v", err)
	}
	completion := completionFor(claim, assignment)
	completion.Result = []byte(`{"sum":6}`)
	if err := fixture.execution.CompleteAttempt(ctx, fixture.scope, completion); !errors.Is(err, execution.ErrStaleOwner) {
		t.Fatalf("late completion: %v", err)
	}
	var race sync.WaitGroup
	race.Go(func() {
		if replay, err := fixture.execution.ClaimDispatch(ctx, fixture.scope, claim); err != nil || replay != nil {
			t.Errorf("late claim replay: %+v %v", replay, err)
		}
	})
	race.Go(func() {
		if err := fixture.execution.CompleteAttempt(ctx, fixture.scope, completion); !errors.Is(err, execution.ErrStaleOwner) {
			t.Errorf("racing completion: %v", err)
		}
	})
	fixture.sweepTogether(t)
	race.Wait()
	failed := fixture.readTask(t, item.ID, task.Failed)
	history := fixture.history(t, item.ID)
	if failed.ErrorCode != execution.TaskTimeout || len(history) != 2 || history[0].Status != execution.TimedOut ||
		history[1].Status != execution.TimedOut || fixture.dispatchCount(t, item.ID) != 2 {
		t.Fatalf("timeout across attempts: %+v %+v", failed, history)
	}
}

func expireTimedAttempt(t *testing.T, fixture lifecycleDatabaseFixture, assignment *execution.Assignment) {
	t.Helper()
	fixture.exec(t, `
		WITH expired AS (
			UPDATE tasks SET task_deadline_at = statement_timestamp()
			WHERE id = ? RETURNING id, task_deadline_at
		)
		UPDATE attempts
		SET started_at = expired.task_deadline_at - interval '1 second',
			last_heartbeat_at = expired.task_deadline_at - interval '500 milliseconds',
			deadline_at = expired.task_deadline_at,
			lease_expires_at = expired.task_deadline_at
		FROM expired
		WHERE attempts.task_id = expired.id AND attempts.id = ?`, assignment.TaskID, assignment.AttemptID)
}

func TestTaskTimeoutDuringBackoffAndSuspension(t *testing.T) {
	fixture := timedTaskFixture(t, time.Minute)
	ctx := t.Context()
	waiting := fixture.submit(t, "backoff")
	claim, assignment := fixture.claim(t, waiting, "retry-worker")
	failure := completionFor(claim, assignment)
	failure.ErrorCode = execution.RetryableFailure
	if err := fixture.execution.CompleteAttempt(ctx, fixture.scope, failure); err != nil {
		t.Fatal(err)
	}
	fixture.exec(t, `UPDATE tasks SET task_deadline_at = statement_timestamp(),
		next_eligible_at = statement_timestamp() + interval '1 hour' WHERE id = ?`, waiting.ID)

	suspended := fixture.submit(t, "suspended")
	claim, assignment = fixture.claim(t, suspended, "suspended-worker")
	resume := suspendTimedTask(t, fixture, claim, assignment)
	remaining := 5*time.Second + 123*time.Microsecond
	pausePastDeadline(t, fixture, resume.SuspensionTarget, remaining)
	fixture.sweepTogether(t)
	failed := fixture.readTask(t, waiting.ID, task.Failed)
	if failed.ErrorCode != execution.TaskTimeout || failed.NextEligibleAt != nil || failed.AttemptCount != 1 || fixture.dispatchCount(t, waiting.ID) != 1 {
		t.Fatalf("expired backoff: %+v", failed)
	}
	snapshot := fixture.readTask(t, suspended.ID, task.Suspended)
	if snapshot.FailureCount != 0 || snapshot.AttemptCount != 1 || fixture.dispatchCount(t, suspended.ID) != 1 {
		t.Fatalf("suspended task changed during recovery: %+v", snapshot)
	}
	stale := completionFor(claim, assignment)
	stale.Result = []byte(`{"sum":6}`)
	if err := fixture.execution.CompleteAttempt(ctx, fixture.scope, stale); !errors.Is(err, execution.ErrStaleOwner) {
		t.Fatalf("suspended attempt completed: %v", err)
	}

	transition, err := fixture.execution.Resume(ctx, fixture.scope, resume)
	if err != nil {
		t.Fatal(err)
	}
	deadline := requireResumedDeadline(t, fixture, resume.SuspensionTarget, remaining)
	claim, assignment = fixture.claim(t, suspended, "resumed-worker")
	if claim.DispatchID != transition.DispatchID || assignment.FencingToken != 2 || assignment.PendingResume == nil ||
		!assignment.DeadlineAt.Equal(deadline) || !assignment.LeaseExpiresAt.Equal(deadline) {
		t.Fatalf("resumed assignment: %+v", assignment)
	}
	timing, err := fixture.execution.RenewLease(ctx, fixture.scope, ownerFor(claim, assignment))
	if err != nil || !timing.DeadlineAt.Equal(deadline) || !timing.LeaseExpiresAt.Equal(deadline) {
		t.Fatalf("resumed renewal: %+v %v", timing, err)
	}
	expireTimedAttempt(t, fixture, assignment)
	fixture.sweepTogether(t)
	if failed := fixture.readTask(t, suspended.ID, task.Failed); failed.ErrorCode != execution.TaskTimeout || failed.AttemptCount != 2 {
		t.Fatalf("resumed task expiry: %+v", failed)
	}
}

func suspendTimedTask(t *testing.T, fixture lifecycleDatabaseFixture, claim execution.Claim, assignment *execution.Assignment) execution.ResumeRequest {
	t.Helper()
	anchor := storedTaskDeadline(t, fixture.database, claim.TaskID)
	result, err := fixture.execution.Suspend(t.Context(), fixture.scope, execution.SuspensionOperation{
		CheckpointOperation: execution.CheckpointOperation{
			Ownership:          ownerFor(claim, assignment),
			OperationID:        "suspend-" + claim.RequestID,
			ExpectedRevision:   assignment.CheckpointRevision,
			ConsumeResumeInput: assignment.PendingResume != nil,
			State:              []byte("null"),
		},
		Request:           []byte("null"),
		ResumeInputSchema: []byte(`{"type":"null"}`),
	})
	if err != nil || result.SuspensionID == "" || !anchor.Equal(storedTaskDeadline(t, fixture.database, claim.TaskID)) {
		t.Fatalf("suspend with deadline: %+v %v", result, err)
	}
	return execution.ResumeRequest{
		SuspensionTarget: execution.SuspensionTarget{TaskID: claim.TaskID, SuspensionID: result.SuspensionID},
		Key:              "resume-" + claim.RequestID,
		Input:            []byte("null"),
	}
}

// Move the wait into the past with a known remainder at microsecond precision.
// Both timestamps come from the same database clock and retain their order.
func pausePastDeadline(t *testing.T, fixture lifecycleDatabaseFixture, target execution.SuspensionTarget, remaining time.Duration) {
	t.Helper()
	fixture.exec(t, `
		WITH waiting AS (
			UPDATE task_suspensions SET suspended_at = statement_timestamp() - interval '5 minutes'
			WHERE id = ? RETURNING task_id, suspended_at
		)
		UPDATE tasks SET task_deadline_at = waiting.suspended_at + ? * interval '1 microsecond'
		FROM waiting WHERE tasks.id = waiting.task_id`, target.SuspensionID, remaining.Microseconds())
}

func requireResumedDeadline(t *testing.T, fixture lifecycleDatabaseFixture, target execution.SuspensionTarget, remaining time.Duration) time.Time {
	t.Helper()
	history, err := fixture.execution.GetSuspension(t.Context(), fixture.scope, target)
	if err != nil || history.ResumedAt == nil {
		t.Fatalf("resume history: %+v %v", history, err)
	}
	deadline := storedTaskDeadline(t, fixture.database, target.TaskID)
	if !deadline.Equal(history.ResumedAt.Add(remaining)) {
		t.Fatalf("remaining budget %s, want %s", deadline.Sub(*history.ResumedAt), remaining)
	}
	return deadline
}

func TestTaskTimeoutAcrossSuspensionsAndResumeReplays(t *testing.T) {
	fixture := timedTaskFixture(t, time.Minute)
	ctx := t.Context()
	item := fixture.submit(t, "multiple-waits")
	claim, assignment := fixture.claim(t, item, "first")
	first := suspendTimedTask(t, fixture, claim, assignment)
	firstRemaining := 40*time.Second + 123*time.Microsecond
	pausePastDeadline(t, fixture, first.SuspensionTarget, firstRemaining)
	anchor := storedTaskDeadline(t, fixture.database, item.ID)
	invalid := first
	invalid.Input = []byte("false")
	if _, err := fixture.execution.Resume(ctx, fixture.scope, invalid); !errors.Is(err, execution.ErrInvalidResumeInput) ||
		!anchor.Equal(storedTaskDeadline(t, fixture.database, item.ID)) {
		t.Fatalf("invalid resume changed the paused budget: %v", err)
	}
	committed, err := fixture.execution.Resume(ctx, fixture.scope, first)
	if err != nil {
		t.Fatal(err)
	}
	firstDeadline := requireResumedDeadline(t, fixture, first.SuspensionTarget, firstRemaining)
	claim, assignment = fixture.claim(t, item, "second")
	second := suspendTimedTask(t, fixture, claim, assignment)
	waiting, err := fixture.execution.GetSuspension(ctx, fixture.scope, second.SuspensionTarget)
	if err != nil {
		t.Fatal(err)
	}
	// The interval between the first resume and the second suspension counts.
	remaining := firstDeadline.Sub(waiting.SuspendedAt)
	if remaining <= 0 || remaining >= firstRemaining {
		t.Fatalf("second suspension budget: %s", remaining)
	}
	pausePastDeadline(t, fixture, second.SuspensionTarget, remaining)
	anchor = storedTaskDeadline(t, fixture.database, item.ID)
	if replay, err := fixture.execution.Resume(ctx, fixture.scope, first); err != nil || replay != committed ||
		!anchor.Equal(storedTaskDeadline(t, fixture.database, item.ID)) {
		t.Fatalf("replay during newer suspension: %+v %v", replay, err)
	}
	conflict := first
	conflict.Key = "different-operation"
	if _, err := fixture.execution.Resume(ctx, fixture.scope, conflict); !errors.Is(err, execution.ErrInteractionConflict) ||
		!anchor.Equal(storedTaskDeadline(t, fixture.database, item.ID)) {
		t.Fatalf("wrong suspension changed the deadline: %v", err)
	}
	if _, err := fixture.execution.Resume(ctx, fixture.scope, second); err != nil {
		t.Fatal(err)
	}
	requireResumedDeadline(t, fixture, second.SuspensionTarget, remaining)
	fixture.exec(t, "UPDATE tasks SET task_deadline_at = statement_timestamp() WHERE id = ?", item.ID)
	fixture.sweepTogether(t)
	if failed := fixture.readTask(t, item.ID, task.Failed); failed.ErrorCode != execution.TaskTimeout ||
		failed.FailureCount != 0 || failed.SuspensionCount != 2 || failed.AttemptCount != 2 {
		t.Fatalf("queued timeout after two suspensions: %+v", failed)
	}
	expired := storedTaskDeadline(t, fixture.database, item.ID)
	if replay, err := fixture.execution.Resume(ctx, fixture.scope, first); err != nil || replay != committed ||
		!expired.Equal(storedTaskDeadline(t, fixture.database, item.ID)) || fixture.dispatchCount(t, item.ID) != 3 {
		t.Fatalf("replay after expiry: %+v %v", replay, err)
	}
}

func TestTaskTimeoutRejectsInvalidSuspensionTimestamps(t *testing.T) {
	fixture := timedTaskFixture(t, time.Minute)
	item := fixture.submit(t, "invalid-clock")
	claim, assignment := fixture.claim(t, item, "worker")
	resume := suspendTimedTask(t, fixture, claim, assignment)
	assertRejected := func() {
		t.Helper()
		anchor := storedTaskDeadline(t, fixture.database, item.ID)
		if _, err := fixture.execution.Resume(t.Context(), fixture.scope, resume); !errors.Is(err, execution.ErrInteractionConflict) {
			t.Fatalf("resume with invalid timestamps: %v", err)
		}
		if !anchor.Equal(storedTaskDeadline(t, fixture.database, item.ID)) {
			t.Fatal("rejected resume changed the paused deadline")
		}
	}
	// Simulate a backwards clock, then an anchor with no budget at suspension.
	fixture.exec(t, "UPDATE task_suspensions SET suspended_at = clock_timestamp() + interval '10 seconds' WHERE id = ?", resume.SuspensionID)
	assertRejected()
	pausePastDeadline(t, fixture, resume.SuspensionTarget, 0)
	assertRejected()
	fixture.readTask(t, item.ID, task.Suspended)
	if fixture.dispatchCount(t, item.ID) != 1 {
		t.Fatal("invalid suspension times changed task state")
	}
}

func TestTaskTimeoutStartsAtWorkflowEligibility(t *testing.T) {
	fixture := timedTaskFixture(t, time.Minute)
	admission := workflowLifecycleAdmission(t, fixture)
	root := workflowLifecycleNode(fixture, "root", taskpolicy.Overrides{})
	child := workflowLifecycleNode(fixture, "child", taskpolicy.Overrides{TaskTimeout: new(30 * time.Second)})
	child.DependsOn = []string{"root"}
	leaf := workflowLifecycleNode(fixture, "leaf", taskpolicy.Overrides{})
	leaf.DependsOn = []string{"child"}
	run, nodes := admitOrchestrationRun(t, fixture, admission, "timed-graph", workflowdefinition.Spec{
		Nodes:  []workflowdefinition.NodeSpec{root, child, leaf},
		Output: workflowdefinition.Mapping("null"),
	})
	rootID, childID := nodes["root"].TaskID, nodes["child"].TaskID
	rootDeadline := storedTaskDeadline(t, fixture.database, rootID)
	if fixture.readTask(t, childID, task.Blocked).Policy.TaskTimeout != 30*time.Second {
		t.Fatal("blocked task lost its override")
	}
	var blocked bool
	if err := fixture.database.ORM().Raw("SELECT task_deadline_at IS NULL FROM tasks WHERE id = ?", childID).Row().Scan(&blocked); err != nil || !blocked {
		t.Fatalf("blocked clock: %t %v", blocked, err)
	}
	completeWorkflowTask(t, fixture, nodes["root"], "", `{"sum":6}`)
	fixture.exec(t, "UPDATE tasks SET created_at = clock_timestamp() - interval '1 hour' WHERE id = ?", childID)
	service := newWorkflowOrchestration(t, fixture.database, telemetry.New(), orchestration.DefaultOptions())
	service.Poll(t.Context())
	childTask := fixture.readTask(t, childID, task.Queued)
	childDeadline := storedTaskDeadline(t, fixture.database, childID)
	if !rootDeadline.Equal(storedTaskDeadline(t, fixture.database, rootID)) || childDeadline.Before(childTask.UpdatedAt.Add(30*time.Second)) {
		t.Fatal("workflow deadlines did not start at eligibility")
	}
	claim, assignment := fixture.claim(t, childTask, "workflow-child")
	resume := suspendTimedTask(t, fixture, claim, assignment)
	remaining := 10 * time.Second
	pausePastDeadline(t, fixture, resume.SuspensionTarget, remaining)
	fixture.sweepTogether(t)
	assertWorkflowEventCount(t, fixture.database, run.ID, nodes["child"].ID, childID, 0)
	if _, err := fixture.execution.Resume(t.Context(), fixture.scope, resume); err != nil {
		t.Fatal(err)
	}
	requireResumedDeadline(t, fixture, resume.SuspensionTarget, remaining)
	if resumed := fixture.readTask(t, childID, task.Queued); resumed.WorkflowRunID != run.ID || !resumed.HasPendingResume {
		t.Fatalf("resumed workflow task: %+v", resumed)
	}
	fixture.exec(t, "UPDATE tasks SET task_deadline_at = clock_timestamp() WHERE id IN (?, ?)", rootID, childID)
	fixture.sweepTogether(t)
	fixture.readTask(t, rootID, task.Succeeded)
	if fixture.readTask(t, childID, task.Failed).ErrorCode != execution.TaskTimeout {
		t.Fatal("child did not time out")
	}
	assertWorkflowEventCount(t, fixture.database, run.ID, nodes["child"].ID, childID, 1)
	service.Poll(t.Context())
	fixture.readTask(t, nodes["leaf"].TaskID, task.Skipped)
	finished, err := admission.GetRun(t.Context(), fixture.scope, run.ID)
	if err != nil || finished.Status != workflowrun.Failed {
		t.Fatalf("workflow outcome: %+v %v", finished, err)
	}
}

func TestTaskTimeoutCancelsGoWorker(t *testing.T) {
	options := execution.DefaultLifecycleOptions()
	options.RecoveryInterval = 25 * time.Millisecond
	definition := integrationDefinition(integrationTaskType())
	definition.Policy.TaskTimeout = 2 * time.Second
	broker := os.Getenv("TEST_BROKER_URL")
	fixture := newLifecycleHTTPFixture(t, options, definition, broker)
	assigned := make(chan elcapitan.Task, 1)
	cancelled := make(chan struct{})
	startLifecycleWorker(t, fixture, broker, "timed-worker", time.Second, func(ctx context.Context, assignment elcapitan.Task) (elcapitan.HandlerResult, error) {
		assigned <- assignment
		<-ctx.Done()
		close(cancelled)
		return elcapitan.HandlerResult{}, ctx.Err()
	})
	item := submitIntegrationTask(t, fixture.ctx, fixture.endpoint, fixture.actor.key, definition.Name)
	assignment := receiveAssignment(t, fixture.ctx, assigned)
	if !assignment.DeadlineAt.Equal(storedTaskDeadline(t, fixture.database, item.ID)) || !assignment.LeaseExpiresAt.Equal(assignment.DeadlineAt) {
		t.Fatalf("worker timing: %+v", assignment)
	}
	select {
	case <-cancelled:
	case <-fixture.ctx.Done():
		t.Fatal("worker did not observe cancellation")
	}
	failed := fixture.awaitTaskStatus(t, item.ID, "failed")
	if failed.ErrorCode != execution.TaskTimeout || failed.AttemptCount != 1 {
		t.Fatalf("worker timeout: %+v", failed)
	}
}

func TestTaskTimeoutCompetingTransitions(t *testing.T) {
	fixture := timedTaskFixture(t, time.Minute)
	retry := fixture.submit(t, "due-retry")
	claim, attempt := fixture.claim(t, retry, "retry-worker")
	failure := completionFor(claim, attempt)
	failure.ErrorCode = execution.RetryableFailure
	if err := fixture.execution.CompleteAttempt(t.Context(), fixture.scope, failure); err != nil {
		t.Fatal(err)
	}
	fixture.exec(t, `
		UPDATE tasks SET task_deadline_at = statement_timestamp(), next_eligible_at = statement_timestamp()
		WHERE id = ?`, retry.ID)

	waiting := fixture.submit(t, "expired-suspension")
	claim, attempt = fixture.claim(t, waiting, "suspending-worker")
	suspension, err := fixture.execution.Suspend(t.Context(), fixture.scope, execution.SuspensionOperation{
		CheckpointOperation: execution.CheckpointOperation{
			Ownership:   ownerFor(claim, attempt),
			OperationID: "suspend",
			State:       []byte("null"),
		},
		Request:   []byte("null"),
		TimeoutMS: new(int64(10000)),
	})
	if err != nil {
		t.Fatal(err)
	}
	fixture.exec(t, `
		UPDATE task_suspensions SET suspended_at = statement_timestamp() - interval '10 seconds',
			expires_at = statement_timestamp() WHERE id = ?`, suspension.SuspensionID)
	// Both timestamps are due, with the paused anchor earlier than the wait expiry.
	fixture.exec(t, "UPDATE tasks SET task_deadline_at = statement_timestamp() - interval '5 seconds' WHERE id = ?", waiting.ID)
	anchor := storedTaskDeadline(t, fixture.database, waiting.ID)
	target := execution.SuspensionTarget{TaskID: waiting.ID, SuspensionID: suspension.SuspensionID}
	var competing sync.WaitGroup
	competing.Go(func() {
		_, err := fixture.execution.Resume(t.Context(), fixture.scope, execution.ResumeRequest{
			SuspensionTarget: target, Key: "late", Input: []byte("null"),
		})
		if !errors.Is(err, execution.ErrInteractionConflict) {
			t.Errorf("resume at suspension expiry: %v", err)
		}
	})
	competing.Go(func() {
		_, err := fixture.execution.Terminate(t.Context(), fixture.scope, execution.TerminateRequest{
			SuspensionTarget: target, Key: "terminate", Reason: "abandoned",
		})
		if !errors.Is(err, execution.ErrInteractionConflict) {
			t.Errorf("terminate at suspension expiry: %v", err)
		}
	})
	fixture.sweepTogether(t)
	competing.Wait()
	// A sweep skips a task locked by a competing operation and leaves it for the next one.
	fixture.sweepTogether(t)
	if failed := fixture.readTask(t, retry.ID, task.Failed); failed.ErrorCode != execution.TaskTimeout || fixture.dispatchCount(t, retry.ID) != 1 {
		t.Fatalf("retry raced expiry: %+v", failed)
	}
	if failed := fixture.readTask(t, waiting.ID, task.Failed); failed.ErrorCode != execution.SuspensionTimeout ||
		!anchor.Equal(storedTaskDeadline(t, fixture.database, waiting.ID)) || fixture.dispatchCount(t, waiting.ID) != 1 {
		t.Fatalf("suspension expiry: %+v", failed)
	}
}
