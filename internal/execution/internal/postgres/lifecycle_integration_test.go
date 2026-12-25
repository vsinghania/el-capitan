//go:build integration

package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/vsinghania/el-capitan/internal/execution"
	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/platform/identity"
	"github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/el-capitan/internal/task"
	taskServiceFactory "github.com/vsinghania/el-capitan/internal/task/factory"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestReconciliationCancelledBeforeDepthMeasurement(t *testing.T) {
	db, _ := postgrestest.New(t, true)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	trace := &cancelAfterCandidateScan{Interface: logger.Discard, cancel: cancel}
	database := db.ORM().Session(&gorm.Session{Logger: trace})
	repository := NewLifecycleRepository(database, identity.NewID)

	result, err := repository.ReconcileDispatches(ctx, 1, time.Minute)
	if !errors.Is(err, context.Canceled) || trace.queries != 1 || result.PendingPublications != 0 {
		t.Fatalf("reconciliation: result=%+v, queries=%d, error=%v", result, trace.queries, err)
	}
}

type cancelAfterCandidateScan struct {
	logger.Interface
	cancel  context.CancelFunc
	queries int
}

// GORM traces Scan after reading the rows. An empty candidate set leaves
// only the pending-publication depth query between discovery and return.
func (trace *cancelAfterCandidateScan) Trace(_ context.Context, _ time.Time, _ func() (string, int64), err error) {
	trace.queries++
	if err == nil {
		trace.cancel()
	}
}

func TestRecoveryCandidateSelectedDuringSuspensionCommit(t *testing.T) {
	db, _ := postgrestest.New(t, true)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	scope := tenant.TenantContext{TenantID: tenant.MigrationID}
	tasks, version := lifecycleTasks(t, db, scope, time.Second)
	item, _, err := tasks.Submit(ctx, scope, task.SubmitRequest{
		Key:        "waiting",
		Definition: taskdefinition.VersionReference{Name: version.Name, Version: version.Version},
		Input:      []byte("{}"),
	})
	if err != nil {
		t.Fatal(err)
	}
	claim := execution.Claim{
		WorkerID:            "worker",
		RequestID:           "claim",
		TaskID:              item.ID,
		DefinitionVersionID: version.ID,
	}
	database := db.ORM().WithContext(ctx)
	if err := database.Raw("SELECT current_dispatch_id FROM tasks WHERE id = ?", item.ID).Row().Scan(&claim.DispatchID); err != nil {
		t.Fatal(err)
	}
	lease := execution.DefaultLifecycleOptions().Lease
	assignment, err := NewRepository(database, lease).ClaimDispatch(ctx, scope, claim, "attempt")
	if err != nil || assignment == nil {
		t.Fatalf("claim: %+v %v", assignment, err)
	}

	// Hold the successful suspension open. Another connection still sees
	// the running attempt and can select it when the capped lease comes due.
	tx := database.Begin()
	defer tx.Rollback()
	operation := execution.SuspensionOperation{
		CheckpointOperation: execution.CheckpointOperation{
			Ownership: execution.Ownership{
				WorkerID:     claim.WorkerID,
				TaskID:       item.ID,
				AttemptID:    assignment.AttemptID,
				FencingToken: assignment.FencingToken,
			},
			OperationID: "suspend",
			State:       []byte("null"),
		},
		Request: []byte("null"),
	}
	if _, committed, err := persistSuspension(tx, scope, operation, "fingerprint", "suspension"); err != nil || !committed {
		t.Fatalf("stage suspension: %t %v", committed, err)
	}
	var candidates []sweepCandidate
	integrationtest.Await(t, ctx, "capped lease expiry", func() bool {
		candidates, err = findRecoveryCandidates(database, 1)
		if err != nil {
			t.Fatal(err)
		}
		return len(candidates) == 1
	})
	if err := tx.Commit().Error; err != nil {
		t.Fatal(err)
	}
	outcome, err := processCandidate(database, candidates[0], recoverCandidate)
	if err != nil || outcome.task.Status != "suspended" || outcome.transition.Status != "" {
		t.Fatalf("stale recovery candidate: %+v %v", outcome, err)
	}
	due, err := findRecoveryCandidates(database, 1)
	if err != nil || len(due) != 0 {
		t.Fatalf("paused task still due: %+v %v", due, err)
	}
}

func lifecycleTasks(t *testing.T, db *postgres.Database, scope tenant.TenantContext, timeout time.Duration) (task.IService, taskdefinition.Version) {
	t.Helper()
	registry := integrationtest.DefinitionService(t, db)
	contract := integrationtest.DefaultContract(integrationtest.TaskName())
	contract.Policy.TaskTimeout = timeout
	version := integrationtest.RegisterDefinition(t, registry, scope, contract)
	tasks, err := taskServiceFactory.NewPostgresService(db, registry, nil, taskpolicy.DefaultPolicyLimits())
	if err != nil {
		t.Fatal(err)
	}
	return tasks, version
}

func TestRetryActivationReportsOnlyCommittedTransitions(t *testing.T) {
	db, _ := postgrestest.New(t, true)
	ctx := t.Context()
	scope := tenant.TenantContext{TenantID: tenant.MigrationID}
	tasks, version := lifecycleTasks(t, db, scope, 0)
	database := db.ORM().WithContext(ctx)
	executionRepo := NewRepository(database, execution.DefaultLifecycleOptions().Lease)
	var taskIDs []string
	var existingDispatch string
	for index, key := range []string{"first", "duplicate", "last"} {
		item, _, err := tasks.Submit(ctx, scope, task.SubmitRequest{
			Key:        key,
			Definition: taskdefinition.VersionReference{Name: version.Name, Version: version.Version},
			Input:      []byte("{}"),
		})
		if err != nil {
			t.Fatal(err)
		}
		taskIDs = append(taskIDs, item.ID)
		if err := database.Raw("SELECT current_dispatch_id FROM tasks WHERE id = ?", item.ID).Row().Scan(&existingDispatch); err != nil {
			t.Fatal(err)
		}
		assignment, err := executionRepo.ClaimDispatch(ctx, scope, execution.Claim{
			WorkerID:            "worker",
			RequestID:           key,
			TaskID:              item.ID,
			DispatchID:          existingDispatch,
			DefinitionVersionID: version.ID,
		}, identity.NewID())
		if err != nil || assignment == nil {
			t.Fatalf("claim %s: %+v %v", key, assignment, err)
		}
		_, err = executionRepo.FinalizeAttempt(ctx, scope, execution.Completion{
			WorkerID:     "worker",
			TaskID:       item.ID,
			AttemptID:    assignment.AttemptID,
			FencingToken: assignment.FencingToken,
			ErrorCode:    execution.RetryableFailure,
		}, key)
		if err != nil {
			t.Fatal(err)
		}
		integrationtest.ExecSQL(t, db, "UPDATE tasks SET next_eligible_at = clock_timestamp() - (? * interval '1 second') WHERE id = ?", 3-index, item.ID)
	}

	// Force a unique constraint violation in the middle transaction.
	dispatchIDs := []string{identity.NewID(), existingDispatch, identity.NewID()}
	repository := NewLifecycleRepository(database, func() string {
		id := dispatchIDs[0]
		dispatchIDs = dispatchIDs[1:]
		return id
	})
	result, err := repository.ActivateRetries(ctx, 3)
	var violation *pgconn.PgError
	if !errors.As(err, &violation) || violation.Code != "23505" || len(result.Transitions) != 2 || result.Transitions[0].Status != "queued" || result.Transitions[1].Status != "queued" {
		t.Fatalf("partial retry activation: %+v, %v", result, err)
	}
	for index, want := range []string{"queued", "retry_wait", "queued"} {
		var status string
		if err := database.Raw("SELECT status FROM tasks WHERE id = ?", taskIDs[index]).Row().Scan(&status); err != nil {
			t.Fatal(err)
		}
		if status != want {
			t.Errorf("task %d status = %s, want %s", index, status, want)
		}
	}
}
