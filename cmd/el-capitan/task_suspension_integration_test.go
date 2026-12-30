//go:build integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/vsinghania/el-capitan/internal/config"
	"github.com/vsinghania/el-capitan/internal/execution"
	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/telemetry"
	"github.com/vsinghania/el-capitan/internal/schedule"
	"github.com/vsinghania/el-capitan/internal/task"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/workerwire"
	"github.com/vsinghania/el-capitan/sdk/go"
)

func TestCheckpointAndSuspensionTransactions(t *testing.T) {
	fixture := newLifecycleDatabaseFixture(t)
	ctx := t.Context()
	service := fixture.execution
	accepted := fixture.submit(t, "checkpoint-and-suspend")
	claim, first := fixture.claim(t, accepted, "first")
	owner := ownerFor(claim, first)
	if first.CheckpointRevision != 0 || first.Checkpoint != nil || first.MaxSuspensions != 10 {
		t.Fatalf("unexpected initial assignment: %+v", first)
	}
	invalid := execution.CheckpointOperation{Ownership: owner, OperationID: "invalid", State: []byte(`{"x":1,"x":2}`)}
	if _, err := service.Checkpoint(ctx, fixture.scope, invalid); !errors.Is(err, execution.ErrInvalidCheckpoint) {
		t.Fatalf("invalid checkpoint: %v", err)
	}
	fixture.readTask(t, accepted.ID, task.Running)

	firstOps := []execution.CheckpointOperation{
		{Ownership: owner, OperationID: "checkpoint-a", State: []byte("null")},
		{Ownership: owner, OperationID: "checkpoint-b", State: []byte("null")},
	}
	type checkpointAttempt struct {
		index    int
		revision int64
		err      error
	}
	results := make(chan checkpointAttempt, 2)
	start := make(chan struct{})
	var concurrent sync.WaitGroup
	for index, operation := range firstOps {
		concurrent.Go(func() {
			<-start
			revision, err := service.Checkpoint(ctx, fixture.scope, operation)
			results <- checkpointAttempt{index, revision, err}
		})
	}
	close(start)
	concurrent.Wait()
	close(results)
	var winner execution.CheckpointOperation
	var wins, conflicts int
	for outcome := range results {
		switch {
		case outcome.err == nil && outcome.revision == 1:
			wins++
			winner = firstOps[outcome.index]
		case errors.Is(outcome.err, execution.ErrInteractionConflict):
			conflicts++
		default:
			t.Fatalf("unexpected checkpoint result: %+v", outcome)
		}
	}
	if wins != 1 || conflicts != 1 {
		t.Fatalf("concurrent writes committed %d times with %d conflicts", wins, conflicts)
	}
	if revision, err := service.Checkpoint(ctx, fixture.scope, winner); err != nil || revision != 1 {
		t.Fatalf("checkpoint replay: %d, %v", revision, err)
	}
	replayed, err := service.ClaimDispatch(ctx, fixture.scope, claim)
	if err != nil || replayed == nil || string(replayed.Checkpoint) != "null" || replayed.CheckpointRevision != 1 {
		t.Fatalf("JSON null checkpoint was lost: %+v, %v", replayed, err)
	}
	if !first.LeaseExpiresAt.Equal(replayed.LeaseExpiresAt) || !first.DeadlineAt.Equal(replayed.DeadlineAt) {
		t.Fatal("checkpoint extended execution ownership")
	}
	conflict := winner
	conflict.State = []byte("false")
	if _, err := service.Checkpoint(ctx, fixture.scope, conflict); !errors.Is(err, execution.ErrInteractionConflict) {
		t.Fatalf("conflicting checkpoint replay: %v", err)
	}

	secondOp := execution.CheckpointOperation{Ownership: owner, OperationID: "second", ExpectedRevision: 1, State: []byte("9223372036854775807")}
	if revision, err := service.Checkpoint(ctx, fixture.scope, secondOp); err != nil || revision != 2 {
		t.Fatalf("second checkpoint: %d, %v", revision, err)
	}
	if _, err := service.Checkpoint(ctx, fixture.scope, winner); !errors.Is(err, execution.ErrInteractionConflict) {
		t.Fatalf("superseded checkpoint replay: %v", err)
	}
	suspend := execution.SuspensionOperation{
		CheckpointOperation: execution.CheckpointOperation{Ownership: owner, OperationID: "suspend-first", ExpectedRevision: 2, State: []byte(`{"stage":1}`)},
		Request:             []byte(`{"question":"continue?"}`), ResumeInputSchema: []byte(`{"type":"null"}`),
	}
	suspended, err := service.Suspend(ctx, fixture.scope, suspend)
	if err != nil || suspended.SuspensionID == "" || suspended.ErrorCode != "" {
		t.Fatalf("first suspension: %+v, %v", suspended, err)
	}
	fixture.sweepTogether(t)
	snapshot := fixture.readTask(t, accepted.ID, task.Suspended)
	if snapshot.ActiveSuspension == nil || snapshot.ActiveSuspension.ID != suspended.SuspensionID ||
		snapshot.FailureCount != 0 || snapshot.SuspensionCount != 1 || snapshot.CheckpointRevision != 3 ||
		fixture.dispatchCount(t, accepted.ID) != 1 || fixture.history(t, accepted.ID)[0].Status != "suspended" {
		t.Fatalf("inconsistent suspended state: %+v", snapshot)
	}
	if _, err := service.RenewLease(ctx, fixture.scope, owner); !errors.Is(err, execution.ErrStaleOwner) {
		t.Fatalf("suspended attempt renewed: %v", err)
	}
	if _, err := service.Checkpoint(ctx, fixture.scope, secondOp); !errors.Is(err, execution.ErrStaleOwner) {
		t.Fatalf("suspended attempt checkpointed: %v", err)
	}

	reopened, err := postgres.Open(ctx, fixture.dbOptions)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	fixture = buildLifecycleDatabaseFixture(t, reopened, fixture.dbOptions, fixture.definition, fixture.options)
	service = fixture.execution
	target := execution.SuspensionTarget{TaskID: accepted.ID, SuspensionID: suspended.SuspensionID}
	other := newIntegrationActor(t, reopened, "checkpoint-other")
	if _, err := service.GetSuspension(ctx, other.scope, target); !errors.Is(err, task.ErrNotFound) {
		t.Fatalf("foreign history: %v", err)
	}
	if _, err := service.Suspend(ctx, other.scope, suspend); !errors.Is(err, execution.ErrStaleOwner) {
		t.Fatalf("foreign suspension replay: %v", err)
	}
	if _, err := service.Checkpoint(ctx, other.scope, secondOp); !errors.Is(err, execution.ErrStaleOwner) {
		t.Fatalf("foreign checkpoint: %v", err)
	}

	resume := execution.ResumeRequest{SuspensionTarget: target, Key: "resume-first", Input: []byte("false")}
	if _, err := service.Resume(ctx, fixture.scope, resume); !errors.Is(err, execution.ErrInvalidResumeInput) {
		t.Fatalf("dynamic schema did not reject input: %v", err)
	}
	resume.Input = []byte("null")
	if _, err := service.Resume(ctx, other.scope, resume); !errors.Is(err, task.ErrNotFound) {
		t.Fatalf("foreign resume: %v", err)
	}
	if _, err := service.Terminate(ctx, other.scope, execution.TerminateRequest{SuspensionTarget: target, Key: "foreign", Reason: "foreign"}); !errors.Is(err, task.ErrNotFound) {
		t.Fatalf("foreign termination: %v", err)
	}
	if _, err := service.Resume(ctx, fixture.scope, resume); err != nil {
		t.Fatal(err)
	}

	secondClaim, second := fixture.claim(t, accepted, "second")
	if second.PendingResume == nil || second.PendingResume.SuspensionID != suspended.SuspensionID ||
		string(second.PendingResume.Input) != "null" || string(second.Checkpoint) != `{"stage":1}` || second.FencingToken != 2 {
		t.Fatalf("replacement assignment: %+v", second)
	}
	secondOwner := ownerFor(secondClaim, second)
	failure := completionFor(secondClaim, second)
	failure.ErrorCode = execution.RetryableFailure
	if err := service.CompleteAttempt(ctx, fixture.scope, failure); err != nil {
		t.Fatal(err)
	}
	waiting := fixture.readTask(t, accepted.ID, task.RetryWait)
	if waiting.FailureCount != 1 || !waiting.HasPendingResume {
		t.Fatalf("failure consumed or lost input: %+v", waiting)
	}
	fixture.exec(t, "UPDATE tasks SET next_eligible_at = clock_timestamp() WHERE id = ?", accepted.ID)
	fixture.sweepTogether(t)
	thirdClaim, third := fixture.claim(t, accepted, "third")
	if third.FailureCount != 1 || third.PendingResume == nil || third.FencingToken != 3 {
		t.Fatalf("retry did not retain resume input: %+v", third)
	}
	if _, err := service.Checkpoint(ctx, fixture.scope, execution.CheckpointOperation{
		Ownership: secondOwner, OperationID: "stale", ExpectedRevision: 3, State: []byte("true"), ConsumeResumeInput: true,
	}); !errors.Is(err, execution.ErrStaleOwner) {
		t.Fatalf("outdated attempt acknowledged input: %v", err)
	}
	if _, err := service.Suspend(ctx, fixture.scope, execution.SuspensionOperation{
		CheckpointOperation: execution.CheckpointOperation{
			Ownership: secondOwner, OperationID: "stale-suspension", ExpectedRevision: 3, State: []byte("true"), ConsumeResumeInput: true,
		},
		Request: []byte("null"),
	}); !errors.Is(err, execution.ErrStaleOwner) {
		t.Fatalf("outdated attempt suspended replacement work: %v", err)
	}
	ack := execution.CheckpointOperation{
		Ownership: ownerFor(thirdClaim, third), OperationID: "ack", ExpectedRevision: 3, State: []byte(`{"stage":2}`), ConsumeResumeInput: true,
	}
	invalidAck := ack
	invalidAck.State = []byte("invalid")
	if _, err := service.Checkpoint(ctx, fixture.scope, invalidAck); !errors.Is(err, execution.ErrInvalidCheckpoint) {
		t.Fatalf("invalid acknowledgement unexpectedly succeeded: %v", err)
	}
	if !fixture.readTask(t, accepted.ID, task.Running).HasPendingResume {
		t.Fatal("invalid checkpoint acknowledged resume input")
	}
	if revision, err := service.Checkpoint(ctx, fixture.scope, ack); err != nil || revision != 4 {
		t.Fatalf("checkpoint acknowledgement: %d, %v", revision, err)
	}
	acknowledged, err := service.GetSuspension(ctx, fixture.scope, target)
	if err != nil || acknowledged.AcknowledgedAt == nil || string(acknowledged.ResumeInput) != "null" {
		t.Fatalf("immutable resume history: %+v, %v", acknowledged, err)
	}

	nextSuspension := execution.SuspensionOperation{
		CheckpointOperation: execution.CheckpointOperation{Ownership: ack.Ownership, OperationID: "suspend-second", ExpectedRevision: 4, State: []byte(`{"stage":3}`)},
		Request:             []byte(`{"question":"again?"}`),
	}
	secondSuspension, err := service.Suspend(ctx, fixture.scope, nextSuspension)
	if err != nil || secondSuspension.SuspensionID == "" || secondSuspension.SuspensionID == suspended.SuspensionID {
		t.Fatalf("second suspension: %+v, %v", secondSuspension, err)
	}
	if _, err := service.Resume(ctx, fixture.scope, resume); err != nil {
		t.Fatalf("old exact resume replay: %v", err)
	}
	fixture.readTask(t, accepted.ID, task.Suspended)
	resume.SuspensionID, resume.Key, resume.Input = secondSuspension.SuspensionID, "resume-second", []byte(`[1,{},true]`)
	if _, err := service.Resume(ctx, fixture.scope, resume); err != nil {
		t.Fatal(err)
	}
	var unlimited bool
	if err := reopened.ORM().Raw("SELECT task_deadline_at IS NULL FROM tasks WHERE id = ?", accepted.ID).Row().Scan(&unlimited); err != nil || !unlimited {
		t.Fatalf("resumption created a deadline for an unlimited task: %v", err)
	}
	finalClaim, final := fixture.claim(t, accepted, "final")
	if final.FencingToken != 4 || final.FailureCount != 1 || final.PendingResume == nil {
		t.Fatalf("final attempt does not reflect task-wide budgets: %+v", final)
	}
	completion := completionFor(finalClaim, final)
	completion.Result = []byte(`{"sum":6}`)
	if err := service.CompleteAttempt(ctx, fixture.scope, completion); err != nil {
		t.Fatal(err)
	}
	finished := fixture.readTask(t, accepted.ID, task.Succeeded)
	if finished.AttemptCount != 4 || finished.SuspensionCount != 2 || finished.FailureCount != 1 {
		t.Fatalf("final counters: %+v", finished)
	}
	replay, err := service.Suspend(ctx, fixture.scope, suspend)
	if err != nil || replay != suspended {
		t.Fatalf("suspension replay after terminal completion: %+v, %v", replay, err)
	}
}

func TestCompetingSuspensionTransitions(t *testing.T) {
	fixture := timedTaskFixture(t, time.Minute)
	ctx := t.Context()
	for _, scenario := range []string{"resume_replay", "resume_vs_terminate", "terminate", "expired", "zero_budget"} {
		t.Run(scenario, func(t *testing.T) {
			accepted := fixture.submit(t, scenario)
			if scenario == "zero_budget" {
				fixture.exec(t, "UPDATE tasks SET max_suspensions = 0 WHERE id = ?", accepted.ID)
			}
			claim, assignment := fixture.claim(t, accepted, "wait-worker")
			request := execution.SuspensionOperation{
				CheckpointOperation: execution.CheckpointOperation{Ownership: ownerFor(claim, assignment), OperationID: "wait", State: []byte("null")},
				Request:             []byte("null"),
			}
			if scenario == "zero_budget" {
				checkpoint := request.CheckpointOperation
				checkpoint.OperationID = "checkpoint-with-zero-budget"
				if revision, err := fixture.execution.Checkpoint(ctx, fixture.scope, checkpoint); err != nil || revision != 1 {
					t.Fatalf("zero suspension budget disabled checkpointing: %d, %v", revision, err)
				}
				request.ExpectedRevision = 1
			}
			if scenario == "expired" {
				request.TimeoutMS = new(int64(60_000))
			}
			result, err := fixture.execution.Suspend(ctx, fixture.scope, request)
			if err != nil {
				t.Fatal(err)
			}
			if scenario == "zero_budget" {
				if result.ErrorCode != execution.SuspensionBudgetExhausted || result.SuspensionID != "" {
					t.Fatalf("zero budget handling: %+v", result)
				}
				if replay, err := fixture.execution.Suspend(ctx, fixture.scope, request); err != nil || replay != result {
					t.Fatalf("budget outcome replay: %+v, %v", replay, err)
				}
				failed := fixture.readTask(t, accepted.ID, task.Failed)
				if failed.FailureCount != 0 || failed.CheckpointRevision != 1 || failed.SuspensionCount != 0 {
					t.Fatalf("zero budget moved counters: %+v", failed)
				}
				return
			}
			target := execution.SuspensionTarget{TaskID: accepted.ID, SuspensionID: result.SuspensionID}
			resume := execution.ResumeRequest{SuspensionTarget: target, Key: "resume", Input: []byte("true")}
			terminate := execution.TerminateRequest{SuspensionTarget: target, Key: "terminate", Reason: "abandoned"}
			remaining := 15*time.Second + 456*time.Microsecond
			if scenario != "expired" {
				pausePastDeadline(t, fixture, target, remaining)
			}
			anchor := storedTaskDeadline(t, fixture.database, accepted.ID)
			if scenario == "terminate" {
				first, err := fixture.execution.Terminate(ctx, fixture.scope, terminate)
				if err != nil || first.Status != "terminated" || first.DispatchID != "" {
					t.Fatalf("terminate waiting suspension: %+v, %v", first, err)
				}
				second, err := fixture.execution.Terminate(ctx, fixture.scope, terminate)
				if err != nil || first != second {
					t.Fatalf("termination replay: %+v, %v", second, err)
				}
				history, err := fixture.execution.GetSuspension(ctx, fixture.scope, target)
				if err != nil || history.TerminatedAt == nil || history.TerminationReason != terminate.Reason ||
					!anchor.Equal(storedTaskDeadline(t, fixture.database, accepted.ID)) ||
					fixture.readTask(t, accepted.ID, task.Failed).ErrorCode != execution.SuspensionTerminated {
					t.Fatalf("termination history: %+v, %v", history, err)
				}
				return
			}
			if scenario == "expired" {
				record, err := fixture.execution.GetSuspension(ctx, fixture.scope, target)
				if err != nil || record.ExpiresAt == nil || record.ExpiresAt.Sub(record.SuspendedAt) != time.Minute {
					t.Fatalf("stored expiration: %+v, %v", record, err)
				}
				fixture.exec(t, `
					UPDATE task_suspensions SET suspended_at = clock_timestamp() - interval '2 seconds',
					                            expires_at = clock_timestamp() - interval '1 second' WHERE id = ?
				`, target.SuspensionID)
				if _, err := fixture.execution.Resume(ctx, fixture.scope, resume); !errors.Is(err, execution.ErrInteractionConflict) {
					t.Fatalf("expired suspension resumed before the expiry scan: %v", err)
				}
				if _, err := fixture.execution.Terminate(ctx, fixture.scope, terminate); !errors.Is(err, execution.ErrInteractionConflict) {
					t.Fatalf("expired suspension terminated before the expiry scan: %v", err)
				}
				fixture.sweepTogether(t)
				failed := fixture.readTask(t, accepted.ID, task.Failed)
				if failed.ErrorCode != execution.SuspensionTimeout || failed.AttemptCount != 1 || fixture.dispatchCount(t, accepted.ID) != 1 {
					t.Fatalf("expiration retried or had wrong outcome: %+v", failed)
				}
				return
			}

			start := make(chan struct{})
			type transition struct {
				result execution.SuspensionTransition
				err    error
			}
			resumes, competing := make(chan transition, 1), make(chan transition, 1)
			go func() {
				<-start
				outcome, err := fixture.execution.Resume(ctx, fixture.scope, resume)
				resumes <- transition{outcome, err}
			}()
			go func() {
				<-start
				if scenario == "resume_replay" {
					outcome, err := fixture.execution.Resume(ctx, fixture.scope, resume)
					competing <- transition{outcome, err}
					return
				}
				outcome, err := fixture.execution.Terminate(ctx, fixture.scope, terminate)
				competing <- transition{outcome, err}
			}()
			close(start)
			first, second := <-resumes, <-competing
			if first.err == nil {
				requireResumedDeadline(t, fixture, target, remaining)
			} else if !anchor.Equal(storedTaskDeadline(t, fixture.database, accepted.ID)) {
				t.Fatal("losing resume shifted the deadline")
			}
			if scenario == "resume_replay" {
				if first.err != nil || second.err != nil || first.result != second.result || fixture.dispatchCount(t, accepted.ID) != 2 {
					t.Fatalf("resume replay created a different outcome: %+v / %+v", first, second)
				}
			} else if first.err == nil {
				if !errors.Is(second.err, execution.ErrInteractionConflict) || fixture.dispatchCount(t, accepted.ID) != 2 {
					t.Fatalf("resume did not win exclusively: %+v / %+v", first, second)
				}
			} else {
				replayed, err := fixture.execution.Terminate(ctx, fixture.scope, terminate)
				if !errors.Is(first.err, execution.ErrInteractionConflict) || second.err != nil || err != nil || replayed != second.result ||
					fixture.dispatchCount(t, accepted.ID) != 1 || fixture.readTask(t, accepted.ID, task.Failed).ErrorCode != execution.SuspensionTerminated {
					t.Fatalf("termination did not win exclusively: %+v / %+v / %+v, %v", first, second, replayed, err)
				}
			}
		})
	}
}

func TestSuspensionSDKAcrossWorkersAndBrokerOutage(t *testing.T) {
	options := execution.DefaultLifecycleOptions()
	options.Lease.Heartbeat = 40 * time.Millisecond
	broker := integrationtest.NewTCPPartition(t, os.Getenv("TEST_BROKER_URL"), "5672")
	definition := integrationDefinition(integrationTaskType())
	fixture := newLifecycleHTTPFixture(t, options, definition, broker.URL)

	credentials := elcapitan.ClientOptions{Endpoint: fixture.endpoint, APIKey: fixture.actor.key}
	client, err := elcapitan.NewClient(credentials)
	if err != nil {
		t.Fatal(err)
	}
	handler, err := buildHandler(fixture.database, serverOptions{
		DefinitionPolicyDefaults: taskpolicy.DefaultPolicy(), PolicyLimits: taskpolicy.DefaultPolicyLimits(),
		Runtime: config.Server{RequestTimeout: 3 * time.Second, Lifecycle: options, Schedules: schedule.DefaultServiceOptions()},
	}, telemetry.New())
	if err != nil {
		t.Fatal(err)
	}
	loss := &workerResponseLoss{handler: handler, dropInteractions: true}
	proxy := httptest.NewServer(loss)
	t.Cleanup(proxy.Close)
	firstWorkerFixture := fixture
	firstWorkerFixture.endpoint = proxy.URL

	stop, drained := startLifecycleWorker(t, firstWorkerFixture, fixture.brokerURL, "initial-worker", time.Second, func(ctx context.Context, assignment elcapitan.Task) (elcapitan.HandlerResult, error) {
		if string(assignment.Input) == `{"probe":true}` {
			return elcapitan.Success(json.RawMessage(`{"sum":6}`)), nil
		}
		if err := assignment.Checkpoint(ctx, elcapitan.CheckpointRequest{State: json.RawMessage(`{"stage":1}`)}); err != nil {
			return elcapitan.HandlerResult{}, err
		}
		return elcapitan.Suspend(elcapitan.Suspension{
			Checkpoint: json.RawMessage(`{"stage":2}`), Request: json.RawMessage(`{"question":"continue?"}`),
			ResumeInputSchema: json.RawMessage(`{"type":"boolean"}`),
		}), nil
	})
	accepted := submitLifecycleTask(t, fixture, "worker-suspension", http.StatusAccepted)
	first := fixture.awaitTaskStatus(t, accepted.ID, "suspended")
	if first.ActiveSuspension == nil || first.CheckpointRevision != 2 || first.SuspensionCount != 1 {
		t.Fatalf("initial suspension: %+v", first)
	}
	awaitWorkerCondition(t, fixture.ctx, "checkpoint and suspension replay after dropped responses", func() bool {
		return loss.successfulCheckpoints.Load() == 2 && loss.successfulSuspensions.Load() == 2 && loss.suspensionDroppedAfterHeartbeat.Load()
	})
	probe, _, err := client.SubmitTask(fixture.ctx, elcapitan.SubmitTaskRequest{
		IdempotencyKey: "capacity-probe", Definition: elcapitan.DefinitionReference{Name: fixture.taskName, Version: 1},
		Input: json.RawMessage(`{"probe":true}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	fixture.awaitTaskStatus(t, probe.ID, "succeeded")
	fixture.awaitTaskStatus(t, accepted.ID, "suspended")
	stop()
	awaitCleanupSignal(t, drained)
	page, err := client.ListTasks(fixture.ctx, elcapitan.ListTasksOptions{Status: "suspended"})
	if err != nil || len(page.Items) != 1 || page.Items[0].ID != accepted.ID {
		t.Fatalf("suspended task filter: %+v, %v", page, err)
	}
	firstID := first.ActiveSuspension.ID
	firstHistory, err := client.GetTaskSuspension(fixture.ctx, accepted.ID, firstID)
	if err != nil || string(firstHistory.Request) != `{"question":"continue?"}` || firstHistory.Status != "waiting" {
		t.Fatalf("inspect suspension: %+v, %v", firstHistory, err)
	}
	broker.SetOnline(false)
	resumption := elcapitan.ResumeTaskRequest{IdempotencyKey: "first-resume", Input: json.RawMessage("null")}
	_, err = client.ResumeTask(fixture.ctx, accepted.ID, firstID, resumption)
	checkRegistryError(t, err, http.StatusUnprocessableEntity, "invalid_resume_input")
	resumption.Input = json.RawMessage("true")
	queued, err := client.ResumeTask(fixture.ctx, accepted.ID, firstID, resumption)
	if err != nil || queued.DispatchID == "" {
		t.Fatalf("resume while broker unavailable: %+v, %v", queued, err)
	}
	fixture.awaitTaskStatus(t, accepted.ID, "queued")
	var persisted bool
	if err := fixture.database.ORM().Raw("SELECT published_at IS NULL FROM outbox WHERE id = ?", queued.DispatchID).Row().Scan(&persisted); err != nil || !persisted {
		t.Fatalf("unpublished durable dispatch: %t, %v", persisted, err)
	}
	fixture.stop()

	// Start a new engine and worker using the same database and authenticated
	// tenant after the resume transaction committed against an offline broker.
	broker.SetOnline(true)
	restarted := startLifecycleHTTPFixture(t, fixture.database, fixture.actor, options, definition, broker.URL)
	credentials.Endpoint = restarted.endpoint
	client, err = elcapitan.NewClient(credentials)
	if err != nil {
		t.Fatal(err)
	}
	stopSecond, secondDrained := startLifecycleWorker(t, restarted, restarted.brokerURL, "replacement-worker", time.Second, func(ctx context.Context, assignment elcapitan.Task) (elcapitan.HandlerResult, error) {
		if assignment.TaskID != accepted.ID || assignment.FencingToken != 2 || assignment.CheckpointRevision != 2 ||
			assignment.PendingResume == nil || string(assignment.PendingResume.Input) != "true" || string(assignment.CheckpointState) != `{"stage":2}` {
			return elcapitan.HandlerResult{}, elcapitan.Permanent(fmt.Errorf("incorrect replacement assignment"))
		}
		return elcapitan.Suspend(elcapitan.Suspension{
			Checkpoint: json.RawMessage(`{"stage":3}`), Request: json.RawMessage(`{"question":"provide a number"}`),
			ResumeInputSchema: json.RawMessage(`{"type":"number"}`), ConsumeResumeInput: true,
		}), nil
	})
	second := restarted.awaitTaskStatus(t, accepted.ID, "suspended")
	if second.ActiveSuspension == nil || second.ActiveSuspension.ID == firstID || second.CheckpointRevision != 3 {
		t.Fatalf("second suspension: %+v", second)
	}
	stopSecond()
	awaitCleanupSignal(t, secondDrained)
	firstHistory, err = client.GetTaskSuspension(restarted.ctx, accepted.ID, firstID)
	if err != nil || firstHistory.ResumeInputAcknowledgedAt == nil || string(firstHistory.ResumeInput) != "true" {
		t.Fatalf("first input acknowledgement: %+v, %v", firstHistory, err)
	}
	replayed, err := client.ResumeTask(restarted.ctx, accepted.ID, firstID, resumption)
	if err != nil || queued != replayed {
		t.Fatalf("previous resume outcome changed: %+v, %v", replayed, err)
	}
	secondID := second.ActiveSuspension.ID
	if _, err := client.ResumeTask(restarted.ctx, accepted.ID, secondID, elcapitan.ResumeTaskRequest{
		IdempotencyKey: "second-resume", Input: json.RawMessage("6"),
	}); err != nil {
		t.Fatal(err)
	}
	startLifecycleWorker(t, restarted, restarted.brokerURL, "final-worker", time.Second, func(ctx context.Context, assignment elcapitan.Task) (elcapitan.HandlerResult, error) {
		if assignment.TaskID != accepted.ID || assignment.FencingToken != 3 || assignment.PendingResume == nil ||
			assignment.PendingResume.SuspensionID != secondID || string(assignment.PendingResume.Input) != "6" {
			return elcapitan.HandlerResult{}, elcapitan.Permanent(fmt.Errorf("incorrect final assignment"))
		}
		if err := assignment.Checkpoint(ctx, elcapitan.CheckpointRequest{State: json.RawMessage(`{"stage":4}`), ConsumeResumeInput: true}); err != nil {
			return elcapitan.HandlerResult{}, err
		}
		return elcapitan.Success(json.RawMessage(`{"sum":6}`)), nil
	})
	finished := restarted.awaitTaskStatus(t, accepted.ID, "succeeded")
	if finished.AttemptCount != 3 || finished.CheckpointRevision != 4 || finished.HasPendingResume || finished.FailureCount != 0 {
		t.Fatalf("completed counters: %+v", finished)
	}
	history, err := client.ListTaskSuspensions(restarted.ctx, accepted.ID, elcapitan.ListTaskSuspensionsOptions{Limit: 1})
	if err != nil || len(history.Items) != 1 || history.Items[0].ID != firstID || history.NextAfterNumber != 1 {
		t.Fatalf("history pagination: %+v, %v", history, err)
	}
	history, err = client.ListTaskSuspensions(restarted.ctx, accepted.ID, elcapitan.ListTaskSuspensionsOptions{Limit: 1, AfterNumber: history.NextAfterNumber})
	if err != nil || len(history.Items) != 1 || history.Items[0].ID != secondID || history.NextAfterNumber != 0 {
		t.Fatalf("history continuation: %+v, %v", history, err)
	}
}

func TestRegisteredSuspensionSchemasAndInvalidOutcomeReplay(t *testing.T) {
	fixture := newLifecycleDatabaseFixture(t)
	ctx := t.Context()
	contract, _, err := fixture.registry.Register(ctx, fixture.scope, taskdefinition.RegisterRequest{
		Key: "interaction-schemas", Name: fixture.definition.Name, InputSchema: []byte("true"), OutputSchema: []byte("true"),
		InteractionSchemas: taskdefinition.InteractionSchemas{
			CheckpointSchema:        []byte(`{"type":"object"}`),
			SuspensionRequestSchema: []byte(`{"required":["question"],"type":"object"}`),
			ResumeInputSchema:       []byte(`{"minimum":2,"type":"integer"}`),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ref := taskdefinition.VersionReference{Name: contract.Name, Version: contract.Version}
	pinned, err := fixture.registry.GetVersion(ctx, fixture.scope, ref)
	if err != nil || len(pinned.CheckpointSchema) == 0 || len(pinned.ResumeInputSchema) == 0 {
		t.Fatalf("registered schemas did not round trip: %+v, %v", pinned, err)
	}
	for _, mode := range []string{"valid", "invalid-request", "missing-ack", "acknowledged-then-crashed"} {
		accepted, _, err := fixture.tasks.Submit(ctx, fixture.scope, task.SubmitRequest{Key: mode, Definition: ref, Input: []byte("null")})
		if err != nil {
			t.Fatal(err)
		}
		claim, assignment := fixture.claim(t, accepted, "schema-worker")
		checkpoint := execution.CheckpointOperation{Ownership: ownerFor(claim, assignment), OperationID: "invalid-checkpoint", State: []byte("null")}
		if _, err := fixture.execution.Checkpoint(ctx, fixture.scope, checkpoint); !errors.Is(err, execution.ErrInvalidCheckpoint) {
			t.Fatalf("registered schema accepted checkpoint: %v", err)
		}
		request := execution.SuspensionOperation{
			CheckpointOperation: execution.CheckpointOperation{Ownership: checkpoint.Ownership, OperationID: "schema-suspension", State: []byte("{}")},
			Request:             []byte(`{"question":"number"}`), ResumeInputSchema: []byte(`{"maximum":4}`),
		}
		if mode == "invalid-request" {
			request.Request = []byte("{}")
		}
		result, err := fixture.execution.Suspend(ctx, fixture.scope, request)
		if err != nil {
			t.Fatal(err)
		}
		if mode == "invalid-request" {
			if result.ErrorCode != execution.InvalidSuspension || result.SuspensionID != "" {
				t.Fatalf("invalid suspension was not terminal: %+v", result)
			}
			replayed, err := fixture.execution.Suspend(ctx, fixture.scope, request)
			if err != nil || replayed != result {
				t.Fatalf("invalid suspension replay: %+v, %v", replayed, err)
			}
			if snapshot := fixture.readTask(t, accepted.ID, task.Failed); snapshot.CheckpointRevision != 0 || snapshot.ErrorCode != execution.InvalidSuspension {
				t.Fatalf("invalid suspension updated checkpoint: %+v", snapshot)
			}
			continue
		}
		target := execution.SuspensionTarget{TaskID: accepted.ID, SuspensionID: result.SuspensionID}
		resume := execution.ResumeRequest{SuspensionTarget: target, Key: "validated-resume"}
		for _, input := range []string{"1", "5"} {
			resume.Input = []byte(input)
			if _, err := fixture.execution.Resume(ctx, fixture.scope, resume); !errors.Is(err, execution.ErrInvalidResumeInput) {
				t.Fatalf("combined schema accepted %s: %v", input, err)
			}
		}
		resume.Input = []byte("3")
		if _, err := fixture.execution.Resume(ctx, fixture.scope, resume); err != nil {
			t.Fatal(err)
		}
		resumedClaim, resumed := fixture.claim(t, accepted, "resumed-worker")
		if mode == "missing-ack" {
			request.Ownership, request.ExpectedRevision, request.OperationID = ownerFor(resumedClaim, resumed), 1, "unsafe-suspension"
			result, err := fixture.execution.Suspend(ctx, fixture.scope, request)
			if err != nil || result.ErrorCode != execution.InvalidSuspension || !fixture.readTask(t, accepted.ID, task.Failed).HasPendingResume {
				t.Fatalf("new suspension discarded input: %+v, %v", result, err)
			}
		}
		if mode == "acknowledged-then-crashed" {
			ack := execution.CheckpointOperation{
				Ownership: ownerFor(resumedClaim, resumed), ExpectedRevision: 1, OperationID: "consume", State: []byte(`{"consumed":true}`),
				ConsumeResumeInput: true,
			}
			if revision, err := fixture.execution.Checkpoint(ctx, fixture.scope, ack); err != nil || revision != 2 {
				t.Fatalf("resume acknowledgement: %d, %v", revision, err)
			}
			fixture.expireLease(t, resumed.AttemptID)
			fixture.sweepTogether(t)
			fixture.readTask(t, accepted.ID, task.RetryWait)
			fixture.exec(t, "UPDATE tasks SET next_eligible_at = clock_timestamp() WHERE id = ?", accepted.ID)
			fixture.sweepTogether(t)
			_, replacement := fixture.claim(t, accepted, "worker-after-crash")
			if replacement.PendingResume != nil || replacement.CheckpointRevision != 2 || string(replacement.Checkpoint) != `{"consumed":true}` {
				t.Fatalf("crashed attempt lost committed acknowledgement: %+v", replacement)
			}
		}
	}
}

func TestExecutionFailureBudgetIsSharedAcrossSuspension(t *testing.T) {
	fixture := newLifecycleDatabaseFixture(t)
	ctx := t.Context()
	retryBudget, suspendBudget := 2, 1
	accepted, _, err := fixture.tasks.Submit(ctx, fixture.scope, task.SubmitRequest{
		Key: "two-failures", Definition: taskdefinition.VersionReference{Name: fixture.definition.Name, Version: 1},
		Input: []byte("{}"), Policy: taskpolicy.Overrides{MaxAttempts: &retryBudget, MaxSuspensions: &suspendBudget},
	})
	if err != nil {
		t.Fatal(err)
	}
	claim, assignment := fixture.claim(t, accepted, "before-retry")
	completion := completionFor(claim, assignment)
	completion.ErrorCode = execution.RetryableFailure
	if err := fixture.execution.CompleteAttempt(ctx, fixture.scope, completion); err != nil {
		t.Fatal(err)
	}
	fixture.readTask(t, accepted.ID, task.RetryWait)
	fixture.exec(t, "UPDATE tasks SET next_eligible_at = clock_timestamp() WHERE id = ?", accepted.ID)
	fixture.sweepTogether(t)
	claim, assignment = fixture.claim(t, accepted, "suspending-after-retry")
	if assignment.FailureCount != 1 || assignment.MaxAttempts != retryBudget || assignment.MaxSuspensions != suspendBudget {
		t.Fatalf("assignment budgets: %+v", assignment)
	}
	suspension, err := fixture.execution.Suspend(ctx, fixture.scope, execution.SuspensionOperation{
		CheckpointOperation: execution.CheckpointOperation{Ownership: ownerFor(claim, assignment), OperationID: "wait", State: []byte("null")},
		Request:             []byte("null"),
	})
	if err != nil || suspension.SuspensionID == "" {
		t.Fatalf("suspend after consuming one failure: %+v, %v", suspension, err)
	}
	if _, err := fixture.execution.Resume(ctx, fixture.scope, execution.ResumeRequest{
		SuspensionTarget: execution.SuspensionTarget{TaskID: accepted.ID, SuspensionID: suspension.SuspensionID},
		Key:              "resume", Input: []byte("null"),
	}); err != nil {
		t.Fatal(err)
	}

	claim, assignment = fixture.claim(t, accepted, "fail-after-resume")
	completion = completionFor(claim, assignment)
	completion.ErrorCode = execution.RetryableFailure
	if err := fixture.execution.CompleteAttempt(ctx, fixture.scope, completion); err != nil {
		t.Fatal(err)
	}
	failed := fixture.readTask(t, accepted.ID, task.Failed)
	if failed.AttemptCount != 3 || failed.FailureCount != 2 || failed.SuspensionCount != 1 ||
		failed.ErrorCode != execution.AttemptsExhausted || fixture.dispatchCount(t, accepted.ID) != 3 {
		t.Fatalf("failure budget was reset or counted ownership reads: %+v", failed)
	}
}

func TestSuspensionCompositeReferencesRejectWrongOwnerAndTask(t *testing.T) {
	fixture := newLifecycleDatabaseFixture(t)
	source := fixture.submit(t, "suspension-source")
	claim, assignment := fixture.claim(t, source, "source-worker")
	suspended, err := fixture.execution.Suspend(t.Context(), fixture.scope, execution.SuspensionOperation{
		CheckpointOperation: execution.CheckpointOperation{Ownership: ownerFor(claim, assignment), OperationID: "wait", State: []byte("null")},
		Request:             []byte("null"),
	})
	if err != nil {
		t.Fatal(err)
	}
	unrelated := fixture.submit(t, "unrelated")
	other := newIntegrationActor(t, fixture.database, "cross-suspension")
	otherDefinition := registerIntegrationDefinition(t, fixture.registry, other.scope, fixture.definition)
	foreign, _, err := fixture.tasks.Submit(t.Context(), other.scope, task.SubmitRequest{
		Key: "foreign", Definition: taskdefinition.VersionReference{Name: otherDefinition.Name, Version: 1}, Input: []byte("{}"),
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range []task.Task{unrelated, foreign} {
		sql := fixture.database.ORM().WithContext(t.Context())
		err := sql.Exec(`
			INSERT INTO task_suspensions (
				id, tenant_id, task_id, attempt_id, suspension_number, checkpoint_revision, checkpoint_snapshot, request, suspended_at, status
			) VALUES (?, ?, ?, ?, 1, 1, 'null', 'null', clock_timestamp(), 'waiting')
		`, "incorrect-"+target.ID, target.TenantID, target.ID, assignment.AttemptID).Error
		assertForeignKeyRejected(t, err)
		err = sql.Exec(`
			UPDATE tasks SET pending_resume_suspension_id = ? WHERE tenant_id = ? AND id = ?
		`, suspended.SuspensionID, target.TenantID, target.ID).Error
		assertForeignKeyRejected(t, err)
	}
}

func assertForeignKeyRejected(t *testing.T, err error) {
	t.Helper()
	var databaseError *pgconn.PgError
	if !errors.As(err, &databaseError) || databaseError.Code != "23503" {
		t.Fatalf("expected foreign-key rejection, got %v", err)
	}
}

func TestCheckpointAndAcknowledgementSurviveWorkerProcessDeath(t *testing.T) {
	options := execution.DefaultLifecycleOptions()
	options.Lease = execution.LeasePolicy{Duration: 600 * time.Millisecond, Heartbeat: 100 * time.Millisecond}
	options.RecoveryInterval, options.RetryInterval = 20*time.Millisecond, 20*time.Millisecond
	definition := integrationDefinition(integrationTaskType())
	definition.Policy.RetryBase, definition.Policy.RetryCap = 2*time.Millisecond, 2*time.Millisecond
	fixture := newLifecycleHTTPFixture(t, options, definition, os.Getenv("TEST_BROKER_URL"))
	client, err := elcapitan.NewClient(elcapitan.ClientOptions{Endpoint: fixture.endpoint, APIKey: fixture.actor.key})
	if err != nil {
		t.Fatal(err)
	}
	initial := submitLifecycleTask(t, fixture, "checkpoint-crash", http.StatusAccepted)
	uncommitted, assignment := startWorkerProcess(t, fixture, "before-checkpoint", "block")
	if assignment.CheckpointRevision != 0 {
		t.Fatalf("unexpected initial checkpoint: %+v", assignment)
	}
	uncommitted.Kill(t)
	fixture.awaitTaskStatus(t, initial.ID, "queued")

	checkpointed, assignment := startWorkerProcess(t, fixture, "checkpoint-committed", "checkpoint")
	if assignment.CheckpointRevision != 0 {
		t.Fatalf("uncommitted checkpoint advanced the revision: %+v", assignment)
	}
	awaitWorkerCondition(t, fixture.ctx, "durable independent checkpoint", func() bool {
		snapshot, err := client.GetTask(fixture.ctx, initial.ID)
		return err == nil && snapshot.CheckpointRevision == 1
	})
	checkpointed.Kill(t)
	fixture.awaitTaskStatus(t, initial.ID, "queued")
	finishedWorker, assignment := startWorkerProcess(t, fixture, "checkpoint-recovered", "fast")
	if assignment.TaskID != initial.ID || assignment.FencingToken != 3 ||
		assignment.CheckpointRevision != 1 || string(assignment.CheckpointState) != `{"committed":true}` {
		t.Fatalf("replacement worker lost the committed checkpoint: %+v", assignment)
	}
	fixture.awaitTaskStatus(t, initial.ID, "succeeded")
	finishedWorker.Kill(t)

	accepted := submitLifecycleTask(t, fixture, "resume-ack-crash", http.StatusAccepted)
	stopSuspender, drained := startLifecycleWorker(t, fixture, fixture.brokerURL, "create-interaction", time.Second,
		func(context.Context, elcapitan.Task) (elcapitan.HandlerResult, error) {
			return elcapitan.Suspend(elcapitan.Suspension{
				Checkpoint: json.RawMessage(`{"waiting":true}`), Request: json.RawMessage("null"),
			}), nil
		})
	snapshot := fixture.awaitTaskStatus(t, accepted.ID, "suspended")
	stopSuspender()
	awaitCleanupSignal(t, drained)
	suspensionID := snapshot.ActiveSuspension.ID
	if _, err := client.ResumeTask(fixture.ctx, accepted.ID, suspensionID, elcapitan.ResumeTaskRequest{
		IdempotencyKey: "deliver-and-ack", Input: json.RawMessage("true"),
	}); err != nil {
		t.Fatal(err)
	}
	unacknowledged, assignment := startWorkerProcess(t, fixture, "before-ack", "block")
	if assignment.PendingResume == nil || assignment.PendingResume.SuspensionID != suspensionID {
		t.Fatalf("initial resume delivery: %+v", assignment)
	}
	unacknowledged.Kill(t)
	fixture.awaitTaskStatus(t, accepted.ID, "queued")

	acknowledged, assignment := startWorkerProcess(t, fixture, "acknowledging-worker", "checkpoint")
	if assignment.PendingResume == nil || string(assignment.PendingResume.Input) != "true" ||
		assignment.PendingResume.SuspensionID != suspensionID || assignment.CheckpointRevision != 1 {
		t.Fatalf("resume input not redelivered: %+v", assignment)
	}
	awaitWorkerCondition(t, fixture.ctx, "committed acknowledgement", func() bool {
		snapshot, err := client.GetTask(fixture.ctx, accepted.ID)
		return err == nil && snapshot.CheckpointRevision == 2 && !snapshot.HasPendingResume
	})
	acknowledged.Kill(t)
	fixture.awaitTaskStatus(t, accepted.ID, "queued")
	_, assignment = startWorkerProcess(t, fixture, "ack-recovered", "fast")
	if assignment.PendingResume != nil || assignment.TaskID != accepted.ID || assignment.FencingToken != 4 ||
		assignment.CheckpointRevision != 2 || string(assignment.CheckpointState) != `{"committed":true}` {
		t.Fatalf("acknowledgement did not survive process death: %+v", assignment)
	}
	fixture.awaitTaskStatus(t, accepted.ID, "succeeded")
	history, err := client.GetTaskSuspension(fixture.ctx, accepted.ID, suspensionID)
	if err != nil || history.ResumeInputAcknowledgedAt == nil || string(history.ResumeInput) != "true" {
		t.Fatalf("resume history changed after worker death: %+v, %v", history, err)
	}
}

func TestHandlerCompletionSurvivesUnreconciledCheckpoint(t *testing.T) {
	options := execution.DefaultLifecycleOptions()
	options.Lease = execution.LeasePolicy{Duration: 2 * time.Second, Heartbeat: 200 * time.Millisecond}
	options.RecoveryInterval = 50 * time.Millisecond
	options.RetryInterval = time.Hour
	fixture := newLifecycleHTTPFixture(t, options, integrationDefinition(integrationTaskType()), os.Getenv("TEST_BROKER_URL"))

	handler, err := buildHandler(fixture.database, serverOptions{
		DefinitionPolicyDefaults: taskpolicy.DefaultPolicy(), PolicyLimits: taskpolicy.DefaultPolicyLimits(),
		Runtime: config.Server{RequestTimeout: 3 * time.Second, Lifecycle: options, Schedules: schedule.DefaultServiceOptions()},
	}, telemetry.New())
	if err != nil {
		t.Fatal(err)
	}
	var checkpointReplies atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != workerwire.CheckpointPath {
			handler.ServeHTTP(w, r)
			return
		}
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, r)
		if response.Code == http.StatusOK {
			// Store each checkpoint in PostgreSQL while withholding its
			// acknowledgement for the entire SDK reconciliation window.
			checkpointReplies.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(response.Code)
	}))
	t.Cleanup(server.Close)

	reference := elcapitan.DefinitionReference{Name: fixture.taskName, Version: 1}
	var invocations atomic.Int64
	worker, err := elcapitan.NewWorker(elcapitan.WorkerOptions{
		ServiceURL: server.URL, APIKey: fixture.actor.key, BrokerURL: fixture.brokerURL,
		WorkerID: "unreconciled-checkpoint-worker", ConcurrencyPerSubscription: 3,
		Handlers: []elcapitan.TaskHandler{
			integrationtest.NewHandler(reference, func(ctx context.Context, assignment elcapitan.Task) (elcapitan.HandlerResult, error) {
				invocations.Add(1)
				err := assignment.Checkpoint(ctx, elcapitan.CheckpointRequest{State: json.RawMessage(`{"saved":true}`)})
				if !errors.Is(err, elcapitan.ErrCheckpointUncertain) {
					message := fmt.Errorf("checkpoint returned %v, want uncertain revision", err)
					t.Error(message)
					return elcapitan.HandlerResult{}, elcapitan.Permanent(message)
				}
				var input struct {
					Outcome string `json:"outcome"`
				}
				if err := json.Unmarshal(assignment.Input, &input); err != nil {
					return elcapitan.HandlerResult{}, elcapitan.Permanent(err)
				}
				switch input.Outcome {
				case "retry":
					return elcapitan.HandlerResult{}, errors.New("retry this application operation")
				case "permanent":
					return elcapitan.HandlerResult{}, elcapitan.Permanent(errors.New("stop this application operation"))
				default:
					return elcapitan.Success(json.RawMessage(`{"sum":6}`)), nil
				}
			}),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	workerCtx, cancelWorker := context.WithCancel(fixture.ctx)
	workerDone := make(chan error, 1)
	go func() { workerDone <- worker.Run(workerCtx) }()
	t.Cleanup(func() {
		cancelWorker()
		if err := <-workerDone; err != nil {
			t.Errorf("worker exited: %v", err)
		}
	})

	client, err := elcapitan.NewClient(elcapitan.ClientOptions{Endpoint: fixture.endpoint, APIKey: fixture.actor.key})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		input         string
		status        string
		attemptStatus string
		attemptError  string
		failureCount  int
		taskID        string
	}{
		{input: "success", status: "succeeded", attemptStatus: "succeeded"},
		{input: "retry", status: "retry_wait", attemptStatus: "failed", attemptError: execution.RetryableFailure, failureCount: 1},
		{input: "permanent", status: "failed", attemptStatus: "failed", attemptError: execution.PermanentFailure},
	}
	for index := range cases {
		test := &cases[index]
		accepted, _, err := client.SubmitTask(fixture.ctx, elcapitan.SubmitTaskRequest{
			IdempotencyKey: test.input, Definition: reference, Input: json.RawMessage(fmt.Sprintf(`{"outcome":%q}`, test.input)),
		})
		if err != nil {
			t.Fatal(err)
		}
		test.taskID = accepted.ID
	}
	for _, test := range cases {
		snapshot := fixture.awaitTaskStatus(t, test.taskID, test.status)
		attempts := fixture.readHistory(t, test.taskID)
		if snapshot.CheckpointRevision != 1 || snapshot.AttemptCount != 1 || snapshot.FailureCount != test.failureCount ||
			len(attempts) != 1 || attempts[0].Status != test.attemptStatus || attempts[0].ErrorCode != test.attemptError ||
			attempts[0].LastHeartbeatAt == nil {
			t.Fatalf("%s did not complete on its original attempt: task=%+v attempts=%+v", test.input, snapshot, attempts)
		}
		if test.status == "succeeded" && string(snapshot.Result) != `{"sum":6}` {
			t.Fatalf("successful output was lost: %s", snapshot.Result)
		}
	}
	if invocations.Load() != int64(len(cases)) || checkpointReplies.Load() <= int64(len(cases)) {
		t.Fatalf("unexpected replay or execution counts: %d handler calls, %d checkpoint replies", invocations.Load(), checkpointReplies.Load())
	}
}
