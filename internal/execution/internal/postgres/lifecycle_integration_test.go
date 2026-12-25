//go:build integration

package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/execution"
	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/el-capitan/internal/task"
	taskServiceFactory "github.com/vsinghania/el-capitan/internal/task/factory"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

func TestRecoveryCandidateSelectedDuringSuspensionCommit(t *testing.T) {
	db, _ := postgrestest.New(t, true)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	scope := tenant.TenantContext{TenantID: tenant.MigrationID}
	registry := integrationtest.DefinitionService(t, db)
	contract := integrationtest.DefaultContract(integrationtest.TaskName())
	contract.Policy.TaskTimeout = time.Second
	version := integrationtest.RegisterDefinition(t, registry, scope, contract)
	tasks, err := taskServiceFactory.NewPostgresService(db, registry, nil, taskpolicy.DefaultPolicyLimits())
	if err != nil {
		t.Fatal(err)
	}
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
		candidates, err = findCandidates(database, execution.RecoverExpired, 1, 0)
		if err != nil {
			t.Fatal(err)
		}
		return len(candidates) == 1
	})
	if err := tx.Commit().Error; err != nil {
		t.Fatal(err)
	}
	repository := lifecycleRepository{database: database}
	outcome, err := repository.processCandidate(database, scope, execution.RecoverExpired, candidates[0], 0)
	if err != nil || outcome.task.Status != "suspended" || outcome.transition.Status != "" {
		t.Fatalf("stale recovery candidate: %+v %v", outcome, err)
	}
	due, err := findCandidates(database, execution.RecoverExpired, 1, 0)
	if err != nil || len(due) != 0 {
		t.Fatalf("paused task still due: %+v %v", due, err)
	}
}
