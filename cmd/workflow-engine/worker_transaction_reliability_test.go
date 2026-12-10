//go:build integration && reliability

package main

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	dispatchServiceFactory "github.com/vsinghania/workflow-engine/internal/dispatch/factory"
	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/integrationtest"
	"github.com/vsinghania/workflow-engine/internal/task"
	"github.com/vsinghania/workflow-engine/internal/workflowdefinition"
)

func TestReliabilityWorkerTransactionsRollBackAtFinalWrite(t *testing.T) {
	fixture := newLifecycleDatabaseFixture(t)
	ctx := t.Context()
	service := fixture.execution
	_, nodes := admitOrchestrationRun(t, fixture, workflowLifecycleAdmission(t, fixture), "transaction-boundaries", workflowdefinition.Spec{
		Output: workflowdefinition.Mapping("null"),
		Nodes:  []workflowdefinition.NodeSpec{orchestrationNode(fixture, "root", "{}")},
	})
	taskID := nodes["root"].TaskID
	accepted := fixture.readTask(t, taskID, task.Queued)
	dispatches, err := dispatchServiceFactory.NewPostgresService(fixture.database)
	if err != nil {
		t.Fatal(err)
	}

	fixture.exec(t, "ALTER TABLE outbox ADD CONSTRAINT reject_reservation CHECK (reservation_id IS NULL) NOT VALID")
	if _, err := dispatches.ReserveNextPublication(ctx); err == nil {
		t.Fatal("reservation committed despite injected write failure")
	}
	fixture.exec(t, "ALTER TABLE outbox DROP CONSTRAINT reject_reservation")
	reservation, err := dispatches.ReserveNextPublication(ctx)
	if err != nil || reservation == nil || reservation.TaskID != taskID {
		t.Fatalf("failed transaction retained the reservation: %+v, %v", reservation, err)
	}
	claim := execution.Claim{
		TaskID: taskID, DispatchID: reservation.DispatchID, DefinitionVersionID: accepted.DefinitionVersionID,
		RequestID: "first-claim", WorkerID: "first-worker",
	}
	fixture.exec(t, "ALTER TABLE tasks ADD CONSTRAINT reject_claim CHECK (status <> 'running') NOT VALID")
	if _, err := service.ClaimDispatch(ctx, fixture.scope, claim); err == nil {
		t.Fatal("claim committed despite injected write failure")
	}
	fixture.exec(t, "ALTER TABLE tasks DROP CONSTRAINT reject_claim")
	if fixture.readTask(t, taskID, task.Queued).AttemptCount != 0 || len(fixture.history(t, taskID)) != 0 {
		t.Fatal("claim failure retained an attempt")
	}
	var unclaimed bool
	if err := fixture.database.ORM().Raw("SELECT claimed_at IS NULL FROM outbox WHERE id = ?", claim.DispatchID).Row().Scan(&unclaimed); err != nil || !unclaimed {
		t.Fatalf("claim failure retained a claim marker: %t, %v", unclaimed, err)
	}
	first, err := service.ClaimDispatch(ctx, fixture.scope, claim)
	if err != nil || first == nil || first.FencingToken != 1 {
		t.Fatalf("retry of rolled-back claim: %+v, %v", first, err)
	}
	owner := ownerFor(claim, first)
	checkpoint := execution.CheckpointOperation{Ownership: owner, OperationID: "initial-checkpoint", State: []byte(`{"stage":1}`)}
	if revision, err := service.Checkpoint(ctx, fixture.scope, checkpoint); err != nil || revision != 1 {
		t.Fatalf("first checkpoint revision %d: %v", revision, err)
	}
	suspend := execution.SuspensionOperation{
		CheckpointOperation: execution.CheckpointOperation{Ownership: owner, OperationID: "suspend", ExpectedRevision: 1, State: []byte(`{"stage":2}`)},
		Request:             []byte("null"),
	}
	fixture.exec(t, "ALTER TABLE tasks ADD CONSTRAINT reject_suspend CHECK (status <> 'suspended') NOT VALID")
	_, err = service.Suspend(ctx, fixture.scope, suspend)
	requireInjectedConstraint(t, err, "reject_suspend")
	fixture.exec(t, "ALTER TABLE tasks DROP CONSTRAINT reject_suspend")
	retained := fixture.readTask(t, taskID, task.Running)
	history, err := service.ListSuspensions(ctx, fixture.scope, taskID, execution.SuspensionQuery{})
	if err != nil || retained.CheckpointRevision != 1 || retained.SuspensionCount != 0 ||
		len(history.Items) != 0 || fixture.history(t, taskID)[0].Status != "running" {
		t.Fatalf("suspension failure changed retained attempt, checkpoint or history: %+v, %+v, %v", retained, history, err)
	}
	suspended, err := service.Suspend(ctx, fixture.scope, suspend)
	if err != nil || suspended.SuspensionID == "" {
		t.Fatalf("retry of rolled-back suspension: %+v, %v", suspended, err)
	}

	target := execution.SuspensionTarget{TaskID: taskID, SuspensionID: suspended.SuspensionID}
	resume := execution.ResumeRequest{SuspensionTarget: target, Key: "resume", Input: []byte("null")}
	fixture.exec(t, "ALTER TABLE tasks ADD CONSTRAINT reject_resume CHECK (status <> 'queued') NOT VALID")
	_, err = service.Resume(ctx, fixture.scope, resume)
	requireInjectedConstraint(t, err, "reject_resume")
	fixture.exec(t, "ALTER TABLE tasks DROP CONSTRAINT reject_resume")
	waiting := fixture.readTask(t, taskID, task.Suspended)
	snapshot, err := service.GetSuspension(ctx, fixture.scope, target)
	if err != nil || snapshot.Status != "waiting" || snapshot.ResumeInput != nil || waiting.HasPendingResume ||
		fixture.dispatchCount(t, taskID) != 1 {
		t.Fatalf("resume failure left partial input or dispatch: %+v, %+v, %v", waiting, snapshot, err)
	}
	if _, err := service.Resume(ctx, fixture.scope, resume); err != nil {
		t.Fatal(err)
	}

	secondClaim, second := fixture.claim(t, accepted, "replacement")
	ack := execution.CheckpointOperation{
		Ownership: ownerFor(secondClaim, second), OperationID: "acknowledge", ExpectedRevision: 2, State: []byte(`{"stage":3}`),
		ConsumeResumeInput: true,
	}
	fixture.exec(t, "ALTER TABLE tasks ADD CONSTRAINT reject_checkpoint CHECK (checkpoint_revision <= 2) NOT VALID")
	_, err = service.Checkpoint(ctx, fixture.scope, ack)
	requireInjectedConstraint(t, err, "reject_checkpoint")
	fixture.exec(t, "ALTER TABLE tasks DROP CONSTRAINT reject_checkpoint")
	snapshot, err = service.GetSuspension(ctx, fixture.scope, target)
	replay, claimErr := service.ClaimDispatch(ctx, fixture.scope, secondClaim)
	if err != nil || claimErr != nil || snapshot.AcknowledgedAt != nil || replay == nil || replay.PendingResume == nil ||
		replay.CheckpointRevision != 2 || string(replay.Checkpoint) != `{"stage":2}` {
		t.Fatalf("checkpoint failure changed retained revision or acknowledgement: %+v, %+v, %v, %v", snapshot, replay, err, claimErr)
	}
	for range 2 {
		if revision, err := service.Checkpoint(ctx, fixture.scope, ack); err != nil || revision != 3 {
			t.Fatalf("committed checkpoint or its replay: %d, %v", revision, err)
		}
	}

	// Reject the trigger's terminal event insert after the completion has
	// updated the attempt. PostgreSQL must roll back every related write.
	completion := completionFor(secondClaim, second)
	completion.Result = []byte(`{"sum":6}`)
	fixture.exec(t, "ALTER TABLE workflow_events ADD CONSTRAINT reject_terminal_event CHECK (false) NOT VALID")
	err = service.CompleteAttempt(ctx, fixture.scope, completion)
	requireInjectedConstraint(t, err, "reject_terminal_event")
	fixture.exec(t, "ALTER TABLE workflow_events DROP CONSTRAINT reject_terminal_event")
	if fixture.readTask(t, taskID, task.Running).Result != nil || fixture.history(t, taskID)[1].Status != "running" {
		t.Fatal("rejected terminal event left a partial completion")
	}
	for range 2 {
		if err := service.CompleteAttempt(ctx, fixture.scope, completion); err != nil {
			t.Fatal(err)
		}
	}
	fixture.readTask(t, taskID, task.Succeeded)
	integrationtest.AssertDatabaseInvariants(t, fixture.database)
}

func requireInjectedConstraint(t *testing.T, err error, name string) {
	t.Helper()
	var violation *pgconn.PgError
	if !errors.As(err, &violation) || violation.ConstraintName != name {
		t.Fatalf("expected injected constraint %s, got %v", name, err)
	}
}
