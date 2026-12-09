//go:build integration

package main

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/internal/orchestration"
	"github.com/vsinghania/workflow-engine/internal/platform/telemetry"
	"github.com/vsinghania/workflow-engine/internal/task"
	"github.com/vsinghania/workflow-engine/internal/workflowdefinition"
	"github.com/vsinghania/workflow-engine/internal/workflowrun"
)

func TestOrchestrationEventTimeoutAllowsUnrelatedRunToProgress(t *testing.T) {
	for _, test := range []struct {
		name         string
		blockedRetry bool
	}{
		{name: "retry recorded after event timeout"},
		{name: "retry write timed out", blockedRetry: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := newLifecycleDatabaseFixture(t)
			admission := workflowLifecycleAdmission(t, fixture)
			blocked, blockedNodes := admitOrchestrationRun(t, fixture, admission, "blocked-acknowledgement", workflowdefinition.Spec{
				Output: workflowdefinition.Mapping("null"),
				Nodes: []workflowdefinition.NodeSpec{
					orchestrationNode(fixture, "root", "{}"),
					orchestrationNode(fixture, "dependent", "{}", "root"),
				},
			})
			unrelated, unrelatedNodes := admitSingleTaskOrchestrationRun(t, fixture, admission, "unrelated-run")
			root, dependent := blockedNodes["root"], blockedNodes["dependent"]
			completeWorkflowTask(t, fixture, root, "", `{"sum":6}`)
			completeWorkflowTask(t, fixture, unrelatedNodes["root"], "", `{"sum":6}`)
			fixture.exec(t, `
				UPDATE workflow_events
				SET next_eligible_at = statement_timestamp() - interval '1 minute'
				WHERE task_id = ?
			`, root.TaskID)
			original := readEvent(t, fixture.database, root.TaskID)
			installOrchestrationWriteGate(t, fixture)
			fixture.exec(t, `
				CREATE TRIGGER gate_acknowledgement BEFORE UPDATE OF processed_at ON workflow_events
				FOR EACH ROW EXECUTE FUNCTION hold_orchestration_event_write()
			`)
			if test.blockedRetry {
				installOrchestrationRetryWriteGate(t, fixture)
			}
			release := holdOrchestrationEvent(t, fixture, original.ID)
			defer release()

			options := orchestration.DefaultOptions()
			options.EventTimeout = 450 * time.Millisecond
			options.RetryWriteTimeout = 350 * time.Millisecond
			observer := &retryObserver{Metrics: telemetry.New()}
			processor := newWorkflowOrchestration(t, fixture.database, observer, options)
			pollOrchestrationWithGuard(t, processor)

			// The gate is still held, so the unrelated run could only finish
			// if the shared poll moved past both bounded operations.
			requireRunOutcome(t, fixture, admission, unrelated.ID, workflowrun.Succeeded, "null", "")
			requireRunOutcome(t, fixture, admission, blocked.ID, workflowrun.Running, "", "")
			requireBlockedWithoutDispatch(t, fixture, dependent.TaskID)
			pending := readEvent(t, fixture.database, root.TaskID)
			if test.blockedRetry {
				if pending != original || observer.retryWriteFailures != 1 {
					t.Fatalf("timed-out retry write changed the event or went unreported: %+v", pending)
				}
			} else if pending.ProcessedAt != nil || pending.ProcessingAttemptCount != 1 ||
				pending.LastProcessingError != "operation_timeout" || observer.retryWriteFailures != 0 {
				t.Fatalf("event timeout did not schedule a retry: %+v", pending)
			}

			release()
			recoveryCtx, cancelRecovery := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancelRecovery()
			awaitWorkerCondition(t, recoveryCtx, "pending event becomes eligible and is acknowledged", func() bool {
				processor.Poll(recoveryCtx)
				return readEvent(t, fixture.database, root.TaskID).ProcessedAt != nil
			})
			fixture.readTask(t, dependent.TaskID, task.Queued)
			if fixture.dispatchCount(t, dependent.TaskID) != 1 {
				t.Fatal("recovery did not commit exactly one dispatch")
			}
			completeWorkflowTask(t, fixture, dependent, "", `{"sum":8}`)
			pollOrchestrationWithGuard(t, processor)
			requireRunOutcome(t, fixture, admission, blocked.ID, workflowrun.Succeeded, "null", "")
		})
	}
}

func TestOrchestrationDiscoveryTimeoutAllowsNextPoll(t *testing.T) {
	fixture := newLifecycleDatabaseFixture(t)
	admission := workflowLifecycleAdmission(t, fixture)
	run, nodes := admitSingleTaskOrchestrationRun(t, fixture, admission, "blocked-discovery")
	root := nodes["root"]
	completeWorkflowTask(t, fixture, root, "", `{"sum":6}`)

	lock := fixture.database.ORM().WithContext(t.Context()).Begin()
	defer lock.Rollback()
	if err := lock.Exec("LOCK TABLE workflow_events IN ACCESS EXCLUSIVE MODE").Error; err != nil {
		t.Fatal(err)
	}
	options := orchestration.DefaultOptions()
	options.DiscoveryTimeout = 300 * time.Millisecond
	processor := newWorkflowOrchestration(t, fixture.database, telemetry.New(), options)
	pollOrchestrationWithGuard(t, processor)
	if err := lock.Rollback().Error; err != nil {
		t.Fatal(err)
	}

	requireRunOutcome(t, fixture, admission, run.ID, workflowrun.Running, "", "")
	if event := readEvent(t, fixture.database, root.TaskID); event.ProcessedAt != nil || event.ProcessingAttemptCount != 0 {
		t.Fatalf("discovery timeout changed an event: %+v", event)
	}
	pollOrchestrationWithGuard(t, processor)
	requireRunOutcome(t, fixture, admission, run.ID, workflowrun.Succeeded, "null", "")
}

func TestOrchestrationShutdownCancelsBlockedRetryWrite(t *testing.T) {
	fixture := newLifecycleDatabaseFixture(t)
	admission := workflowLifecycleAdmission(t, fixture)
	run, nodes := admitSingleTaskOrchestrationRun(t, fixture, admission, "shutdown-during-retry")
	root := nodes["root"]
	completeWorkflowTask(t, fixture, root, "", `{"sum":6}`)
	original := readEvent(t, fixture.database, root.TaskID)

	fixture.exec(t, "ALTER TABLE workflow_events ADD CONSTRAINT reject_ack CHECK (processed_at IS NULL) NOT VALID")
	installOrchestrationWriteGate(t, fixture)
	installOrchestrationRetryWriteGate(t, fixture)
	release := holdOrchestrationEvent(t, fixture, original.ID)
	defer release()

	observer := &retryObserver{Metrics: telemetry.New()}
	processor := newWorkflowOrchestration(t, fixture.database, observer, orchestration.DefaultOptions())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		processor.Run(ctx)
	}()
	defer func() {
		cancel()
		awaitCleanupSignal(t, done)
	}()

	waitCtx, stopWait := context.WithTimeout(t.Context(), 4*time.Second)
	defer stopWait()
	awaitWorkerCondition(t, waitCtx, "orchestration blocked in retry write", func() bool {
		var blocked bool
		err := fixture.database.ORM().WithContext(waitCtx).Raw(`
			SELECT EXISTS (
			    SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND objid::bigint = ? AND NOT granted
			        AND classid::bigint = (hashtext(current_schema())::bigint & 4294967295)
			)
		`, original.ID).Row().Scan(&blocked)
		if err != nil {
			t.Fatal(err)
		}
		return blocked
	})
	cancel()
	awaitCleanupSignal(t, done)
	if event := readEvent(t, fixture.database, root.TaskID); event != original || observer.retryWriteFailures != 0 {
		t.Fatalf("service shutdown changed the event or counted as a retry write failure: %+v", event)
	}
	requireRunOutcome(t, fixture, admission, run.ID, workflowrun.Running, "", "")

	release()
	fixture.exec(t, "ALTER TABLE workflow_events DROP CONSTRAINT reject_ack")
	pollOrchestrationWithGuard(t, processor)
	requireRunOutcome(t, fixture, admission, run.ID, workflowrun.Succeeded, "null", "")
}

func admitSingleTaskOrchestrationRun(t *testing.T, fixture lifecycleDatabaseFixture, admission workflowrun.IService, key string) (workflowrun.Summary, map[string]workflowrun.Node) {
	t.Helper()
	return admitOrchestrationRun(t, fixture, admission, key, workflowdefinition.Spec{
		Output: workflowdefinition.Mapping("null"),
		Nodes:  []workflowdefinition.NodeSpec{orchestrationNode(fixture, "root", "{}")},
	})
}

func installOrchestrationWriteGate(t *testing.T, fixture lifecycleDatabaseFixture) {
	t.Helper()
	// Each test schema and event has its own advisory lock. Other events can
	// write normally while a particular event waits at the trigger.
	fixture.exec(t, `
		CREATE FUNCTION hold_orchestration_event_write() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
		    PERFORM pg_advisory_xact_lock(hashtext(TG_TABLE_SCHEMA), NEW.id::integer);
		    RETURN NEW;
		END
		$$
	`)
}

func installOrchestrationRetryWriteGate(t *testing.T, fixture lifecycleDatabaseFixture) {
	t.Helper()
	fixture.exec(t, `
		CREATE TRIGGER gate_retry_write BEFORE UPDATE OF processing_attempt_count ON workflow_events
		FOR EACH ROW EXECUTE FUNCTION hold_orchestration_event_write()
	`)
}

func holdOrchestrationEvent(t *testing.T, fixture lifecycleDatabaseFixture, eventID int64) func() {
	t.Helper()
	lock := fixture.database.ORM().WithContext(t.Context()).Begin()
	if err := lock.Exec("SELECT pg_advisory_xact_lock(hashtext(current_schema()), CAST(? AS integer))", eventID).Error; err != nil {
		lock.Rollback()
		t.Fatal(err)
	}
	return sync.OnceFunc(func() {
		if err := lock.Rollback().Error; err != nil {
			t.Errorf("release orchestration event gate: %v", err)
		}
	})
}

func pollOrchestrationWithGuard(t *testing.T, processor *orchestration.Service) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	processor.Poll(ctx)
	if err := ctx.Err(); err != nil {
		t.Fatalf("shared poll exceeded its test guard: %v", err)
	}
}
