//go:build integration

package main

import (
	"context"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/orchestration"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/platform/telemetry"
	"github.com/vsinghania/workflow-engine/internal/task"
	"github.com/vsinghania/workflow-engine/internal/workflowdefinition"
	"github.com/vsinghania/workflow-engine/internal/workflowrun"
)

func TestOrchestrationRecoversActivationAndFinalizationRollback(t *testing.T) {
	fixture := newLifecycleDatabaseFixture(t)
	admission := workflowLifecycleAdmission(t, fixture)
	run, nodes := admitOrchestrationRun(t, fixture, admission, "atomic-activation", workflowdefinition.Spec{
		Output: workflowdefinition.Mapping("null"),
		Nodes: []workflowdefinition.NodeSpec{
			orchestrationNode(fixture, "root", "{}"),
			orchestrationNode(fixture, "next", "{}", "root"),
		},
	})
	root, next := nodes["root"], nodes["next"]
	completeWorkflowTask(t, fixture, root, "", `{"sum":6}`)
	options := orchestration.DefaultOptions()
	options.RetryBase, options.RetryCap = 500*time.Millisecond, 2*time.Second
	service := newWorkflowOrchestration(t, fixture.database, telemetry.New(), options)

	// Reject the outbox write after queuing the logical task, then reject the
	// acknowledgement after a successful outbox write. Both failures must
	// roll back the task mutation and leave the same event pending.
	fixture.exec(t, "ALTER TABLE outbox ADD CONSTRAINT reject_dispatch CHECK (false) NOT VALID")
	before := databaseTime(t, fixture.database)
	service.Poll(t.Context())
	assertRetry(t, fixture, root.TaskID, 1, before, options.RetryBase)
	requireBlockedWithoutDispatch(t, fixture, next.TaskID)
	fixture.exec(t, "ALTER TABLE outbox DROP CONSTRAINT reject_dispatch")
	fixture.exec(t, "ALTER TABLE workflow_events ADD CONSTRAINT reject_ack CHECK (processed_at IS NULL) NOT VALID")
	for attempt := int64(2); attempt <= 20; attempt++ {
		makeEventEligible(t, fixture, root.TaskID)
		before = databaseTime(t, fixture.database)
		service.Poll(t.Context())
		assertRetry(t, fixture, root.TaskID, attempt, before, options.RetryCap)
		requireBlockedWithoutDispatch(t, fixture, next.TaskID)
	}
	fixture.exec(t, "ALTER TABLE workflow_events DROP CONSTRAINT reject_ack")

	retained := readEvent(t, fixture.database, root.TaskID)
	reopened, err := postgres.Open(t.Context(), fixture.dbOptions)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	persisted := readEvent(t, reopened, root.TaskID)
	if persisted.ProcessingAttemptCount != retained.ProcessingAttemptCount ||
		!persisted.NextEligibleAt.Equal(retained.NextEligibleAt) {
		t.Fatalf("retry metadata changed across pool restart: before=%+v after=%+v", retained, persisted)
	}
	replacement := newWorkflowOrchestration(t, reopened, telemetry.New(), options)
	makeEventEligible(t, fixture, root.TaskID)
	replacement.Poll(t.Context())
	queued := fixture.readTask(t, next.TaskID, task.Queued)
	if queued.AttemptCount != 0 || fixture.dispatchCount(t, next.TaskID) != 1 ||
		readEvent(t, fixture.database, root.TaskID).ProcessedAt == nil {
		t.Fatalf("replacement processor did not recover exactly one activation: %+v", queued)
	}

	completeWorkflowTask(t, fixture, next, "", `{"sum":8}`)
	fixture.exec(t, "ALTER TABLE workflow_events ADD CONSTRAINT reject_ack CHECK (processed_at IS NULL) NOT VALID")
	replacement.Poll(t.Context())
	requireRunOutcome(t, fixture, admission, run.ID, workflowrun.Running, "", "")
	fixture.readTask(t, next.TaskID, task.Succeeded)
	fixture.exec(t, "ALTER TABLE workflow_events DROP CONSTRAINT reject_ack")
	makeEventEligible(t, fixture, next.TaskID)
	replacement.Poll(t.Context())
	requireRunOutcome(t, fixture, admission, run.ID, workflowrun.Succeeded, "null", "")
}

func TestOrchestrationRecoversPropagationWhenRetryWriteAlsoFails(t *testing.T) {
	fixture := newLifecycleDatabaseFixture(t)
	admission := workflowLifecycleAdmission(t, fixture)
	run, nodes := admitOrchestrationRun(t, fixture, admission, "atomic-propagation", workflowdefinition.Spec{
		Output: workflowdefinition.Mapping("null"),
		Nodes: []workflowdefinition.NodeSpec{
			orchestrationNode(fixture, "root", "{}"),
			orchestrationNode(fixture, "child", "{}", "root"),
			orchestrationNode(fixture, "grandchild", "{}", "child"),
		},
	})
	root, child, grandchild := nodes["root"], nodes["child"], nodes["grandchild"]
	completeWorkflowTask(t, fixture, root, execution.PermanentFailure, "")
	fixture.exec(t, "ALTER TABLE workflow_events ADD CONSTRAINT reject_ack CHECK (processed_at IS NULL) NOT VALID")
	partition := newTCPPartition(t, fixture.dbOptions.URL, "5432")
	options := fixture.dbOptions
	options.URL = partition.url
	proxied, err := postgres.Open(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxied.Close()
	observer := &retryObserver{Metrics: telemetry.New(), failed: func() { partition.setOnline(false) }}
	processor := newWorkflowOrchestration(t, proxied, observer, orchestration.DefaultOptions())
	original := readEvent(t, fixture.database, root.TaskID)
	processor.Poll(t.Context())
	pending := readEvent(t, fixture.database, root.TaskID)
	if observer.retryWriteFailures != 1 || pending != original {
		t.Fatalf("retry write failure lost or changed pending event: %+v", pending)
	}
	for _, node := range []workflowrun.Node{child, grandchild} {
		requireBlockedWithoutDispatch(t, fixture, node.TaskID)
		assertWorkflowEventCount(t, fixture.database, run.ID, node.ID, node.TaskID, 0)
	}
	requireRunOutcome(t, fixture, admission, run.ID, workflowrun.Running, "", "")

	fixture.exec(t, "ALTER TABLE workflow_events DROP CONSTRAINT reject_ack")
	partition.setOnline(true)
	processor.Poll(t.Context())
	for _, node := range []workflowrun.Node{child, grandchild} {
		skipped := fixture.readTask(t, node.TaskID, task.Skipped)
		if skipped.AttemptCount != 0 || skipped.ErrorCode != orchestration.DependencyFailed ||
			fixture.dispatchCount(t, node.TaskID) != 0 {
			t.Fatalf("unexpected recovered skip: %+v", skipped)
		}
		assertWorkflowEventCount(t, fixture.database, run.ID, node.ID, node.TaskID, 1)
	}
	finished := requireRunOutcome(t, fixture, admission, run.ID, workflowrun.Failed, "", orchestration.TaskFailed)
	processor.Poll(t.Context())
	finishedAgain := requireRunOutcome(t, fixture, admission, run.ID, workflowrun.Failed, "", orchestration.TaskFailed)
	if !finishedAgain.FinishedAt.Equal(*finished.FinishedAt) ||
		readEvent(t, fixture.database, child.TaskID).ProcessedAt == nil ||
		readEvent(t, fixture.database, grandchild.TaskID).ProcessedAt == nil {
		t.Fatalf("generated skipped events did not acknowledge without changing outcome: %+v", finishedAgain)
	}
}

func TestOrchestrationRetriesUnexpectedStoredSchemaFailure(t *testing.T) {
	fixture := newLifecycleDatabaseFixture(t)
	admission := workflowLifecycleAdmission(t, fixture)
	run, nodes := admitOrchestrationRun(t, fixture, admission, "stored-schema-failure", workflowdefinition.Spec{
		Output: workflowdefinition.Mapping("null"),
		Nodes: []workflowdefinition.NodeSpec{
			orchestrationNode(fixture, "root", "{}"),
			orchestrationNode(fixture, "dependent", "{}", "root"),
		},
	})
	completeWorkflowTask(t, fixture, nodes["root"], "", `{"sum":6}`)
	fixture.exec(t, `UPDATE task_definition_versions SET input_schema = '{"type":"unknown"}' WHERE id = ?`, fixture.versionID)
	processor := newWorkflowOrchestration(t, fixture.database, telemetry.New(), orchestration.DefaultOptions())
	processor.Poll(t.Context())
	requireBlockedWithoutDispatch(t, fixture, nodes["dependent"].TaskID)
	requireRunOutcome(t, fixture, admission, run.ID, workflowrun.Running, "", "")
	event := readEvent(t, fixture.database, nodes["root"].TaskID)
	if event.ProcessedAt != nil || event.ProcessingAttemptCount != 1 || event.LastProcessingError != "stored_schema_error" {
		t.Fatalf("stored schema failure became an application outcome: %+v", event)
	}
	fixture.exec(t, "UPDATE task_definition_versions SET input_schema = CAST(? AS json) WHERE id = ?",
		string(fixture.definition.InputSchema), fixture.versionID)
	makeEventEligible(t, fixture, nodes["root"].TaskID)
	processor.Poll(t.Context())
	fixture.readTask(t, nodes["dependent"].TaskID, task.Queued)
}

func TestOrchestrationRetryWriteCannotOverwriteConcurrentAcknowledgement(t *testing.T) {
	fixture := newLifecycleDatabaseFixture(t)
	admission := workflowLifecycleAdmission(t, fixture)
	run, nodes := admitOrchestrationRun(t, fixture, admission, "stale-retry-write", workflowdefinition.Spec{
		Output: workflowdefinition.Mapping("null"),
		Nodes:  []workflowdefinition.NodeSpec{orchestrationNode(fixture, "root", "{}")},
	})
	completeWorkflowTask(t, fixture, nodes["root"], "", `{"sum":6}`)
	fixture.exec(t, "ALTER TABLE workflow_events ADD CONSTRAINT reject_ack CHECK (processed_at IS NULL) NOT VALID")
	replica := newWorkflowOrchestration(t, fixture.database, telemetry.New(), orchestration.DefaultOptions())
	observer := &retryObserver{Metrics: telemetry.New(), failed: func() {
		fixture.exec(t, "ALTER TABLE workflow_events DROP CONSTRAINT reject_ack")
		replica.Poll(t.Context())
	}}
	newWorkflowOrchestration(t, fixture.database, observer, orchestration.DefaultOptions()).Poll(t.Context())
	requireRunOutcome(t, fixture, admission, run.ID, workflowrun.Succeeded, "null", "")
	event := readEvent(t, fixture.database, nodes["root"].TaskID)
	if event.ProcessedAt == nil || event.ProcessingAttemptCount != 0 || event.LastProcessingError != "" {
		t.Fatalf("stale retry changed successful acknowledgement: %+v", event)
	}
}

func TestOrchestrationRollsBackUncommittedTransaction(t *testing.T) {
	t.Run("cancelled", func(t *testing.T) { assertUncommittedEventRollsBack(t, false) })
	t.Run("process killed", func(t *testing.T) { assertUncommittedEventRollsBack(t, true) })
}

func assertUncommittedEventRollsBack(t *testing.T, killProcess bool) {
	t.Helper()
	fixture := newLifecycleDatabaseFixture(t)
	admission := workflowLifecycleAdmission(t, fixture)
	run, nodes := admitOrchestrationRun(t, fixture, admission, "cancel-transaction", workflowdefinition.Spec{
		Output: workflowdefinition.Mapping("null"),
		Nodes: []workflowdefinition.NodeSpec{
			orchestrationNode(fixture, "root", "{}"),
			orchestrationNode(fixture, "dependent", "{}", "root"),
		},
	})
	completeWorkflowTask(t, fixture, nodes["root"], "", `{"sum":6}`)

	// Block acknowledgement after dependent activation and outbox insertion.
	// A separate connection holds the advisory lock and observes the waiter.
	fixture.exec(t, `
		CREATE FUNCTION hold_event_ack() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
		    PERFORM pg_advisory_xact_lock(hashtext(TG_TABLE_SCHEMA), 601105);
		    RETURN NEW;
		END
		$$
	`)
	fixture.exec(t, "CREATE TRIGGER hold_event_ack BEFORE UPDATE OF processed_at ON workflow_events FOR EACH ROW EXECUTE FUNCTION hold_event_ack()")
	lock := fixture.database.ORM().WithContext(t.Context()).Begin()
	defer lock.Rollback()
	if err := lock.Exec("SELECT pg_advisory_xact_lock(hashtext(current_schema()), 601105)").Error; err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stop := startInterruptibleOrchestration(t, ctx, fixture, killProcess)
	defer stop()
	awaitWorkerCondition(t, ctx, "orchestration blocked in acknowledgement", func() bool {
		var blocked bool
		err := fixture.database.ORM().Raw(`
			SELECT EXISTS (
			    SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND objid = 601105 AND NOT granted
			        AND classid::bigint = (hashtext(current_schema())::bigint & 4294967295)
			)
		`).Row().Scan(&blocked)
		if err != nil {
			t.Fatal(err)
		}
		return blocked
	})
	stop()
	if err := lock.Rollback().Error; err != nil {
		t.Fatal(err)
	}
	// A killed client's server connection may still be unwinding. Acquiring
	// the run lock confirms that PostgreSQL has finished that transaction.
	locked := fixture.database.ORM().WithContext(ctx).Exec("SELECT id FROM workflow_runs WHERE id = ? FOR NO KEY UPDATE", run.ID)
	if locked.Error != nil {
		t.Fatal(locked.Error)
	}

	requireBlockedWithoutDispatch(t, fixture, nodes["dependent"].TaskID)
	requireRunOutcome(t, fixture, admission, run.ID, workflowrun.Running, "", "")
	event := readEvent(t, fixture.database, nodes["root"].TaskID)
	if event.ProcessedAt != nil || event.ProcessingAttemptCount != 0 {
		t.Fatalf("cancelled transaction changed durable event: %+v", event)
	}
	fixture.exec(t, "DROP TRIGGER hold_event_ack ON workflow_events")
	newWorkflowOrchestration(t, fixture.database, telemetry.New(), orchestration.DefaultOptions()).Poll(t.Context())
	fixture.readTask(t, nodes["dependent"].TaskID, task.Queued)
}

const orchestrationProcessDatabaseEnv = "WORKFLOW_TEST_ORCHESTRATION_DATABASE"

func startInterruptibleOrchestration(t *testing.T, ctx context.Context, fixture lifecycleDatabaseFixture, killProcess bool) func() {
	t.Helper()
	if !killProcess {
		runContext, cancel := context.WithCancel(ctx)
		processor := newWorkflowOrchestration(t, fixture.database, telemetry.New(), orchestration.DefaultOptions())
		done := make(chan struct{})
		go func() {
			defer close(done)
			processor.Run(runContext)
		}()
		return func() {
			cancel()
			awaitCleanupSignal(t, done)
		}
	}
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	command := exec.CommandContext(ctx, binary, "-test.run=^TestOrchestrationProcessHelper$")
	command.Env = append(os.Environ(), orchestrationProcessDatabaseEnv+"="+fixture.dbOptions.URL)
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	return sync.OnceFunc(func() {
		if err := command.Process.Kill(); err != nil {
			t.Errorf("kill orchestration test process: %v", err)
		}
		if err := command.Wait(); err == nil {
			t.Error("orchestration test process exited normally")
		}
	})
}

func TestOrchestrationProcessHelper(t *testing.T) {
	databaseURL := os.Getenv(orchestrationProcessDatabaseEnv)
	if databaseURL == "" {
		t.Skip("subprocess helper for orchestration rollback testing")
	}
	database, err := postgres.Open(t.Context(), postgres.Options{
		URL: databaseURL, ConnectTimeout: time.Second, MaxOpenConns: 2, MaxIdleConns: 1,
	})
	if err != nil {
		t.Fatal("orchestration test subprocess could not open its database")
	}
	defer database.Close()
	newWorkflowOrchestration(t, database, telemetry.New(), orchestration.DefaultOptions()).Run(t.Context())
}

type retryObserver struct {
	*telemetry.Metrics
	retryWriteFailures int
	failed             func()
}

func (observer *retryObserver) ObserveOrchestrationEvent(result orchestration.ProcessingResult, duration time.Duration, failed bool) {
	observer.Metrics.ObserveOrchestrationEvent(result, duration, failed)
	if failed && observer.failed != nil {
		observer.failed()
	}
}

func (observer *retryObserver) ObserveOrchestrationRetryWriteFailure() {
	observer.retryWriteFailures++
	observer.Metrics.ObserveOrchestrationRetryWriteFailure()
}

func requireBlockedWithoutDispatch(t *testing.T, fixture lifecycleDatabaseFixture, taskID string) {
	t.Helper()
	item := fixture.readTask(t, taskID, task.Blocked)
	if item.AttemptCount != 0 || len(item.Input) != 0 || fixture.dispatchCount(t, taskID) != 0 {
		t.Fatalf("blocked task changed despite orchestration rollback: %+v", item)
	}
}

func databaseTime(t *testing.T, database *postgres.Database) time.Time {
	t.Helper()
	var now time.Time
	if err := database.ORM().WithContext(t.Context()).Raw("SELECT clock_timestamp()").Row().Scan(&now); err != nil {
		t.Fatal(err)
	}
	return now
}

func assertRetry(t *testing.T, fixture lifecycleDatabaseFixture, taskID string, generation int64, before time.Time, cap time.Duration) {
	t.Helper()
	record := readEvent(t, fixture.database, taskID)
	if record.ProcessingAttemptCount != generation || record.ProcessedAt != nil ||
		record.LastProcessingError != "persistence_error" || record.NextEligibleAt.Before(before) ||
		record.NextEligibleAt.After(databaseTime(t, fixture.database).Add(cap)) {
		t.Fatalf("failed orchestration retry metadata is invalid: %+v", record)
	}
}
