//go:build integration

package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dispatchServiceFactory "github.com/vsinghania/el-capitan/internal/dispatch/factory"
	"github.com/vsinghania/el-capitan/internal/execution"
	executionServiceFactory "github.com/vsinghania/el-capitan/internal/execution/factory"
	"github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/el-capitan/internal/task"
	taskServiceFactory "github.com/vsinghania/el-capitan/internal/task/factory"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"gorm.io/gorm"
)

func TestRetryEligibilityDispatchGenerationAndCompletionReplay(t *testing.T) {
	fixture := newLifecycleDatabaseFixture(t)
	accepted := fixture.submit(t, "retry-then-success")
	firstClaim, first := fixture.claim(t, accepted, "worker-1")
	failure := completionFor(firstClaim, first)
	failure.ErrorCode = execution.RetryableFailure
	if err := fixture.execution.CompleteAttempt(t.Context(), fixture.scope, failure); err != nil {
		t.Fatal(err)
	}
	waiting := fixture.readTask(t, accepted.ID, task.RetryWait)
	history := fixture.history(t, accepted.ID)
	if waiting.NextEligibleAt == nil || len(history) != 1 || history[0].FinishedAt == nil ||
		waiting.NextEligibleAt.Before(*history[0].FinishedAt) ||
		waiting.NextEligibleAt.After(history[0].FinishedAt.Add(fixture.definition.Policy.RetryBase)) ||
		history[0].ErrorCode != execution.RetryableFailure || waiting.ErrorCode != "" {
		t.Fatalf("invalid retry state: task=%+v attempts=%+v", waiting, history)
	}

	// Reopen a fresh pool/service against the retained schema. Pin eligibility
	// in the future for the deterministic early-activation check.
	fixture.exec(t, "UPDATE tasks SET next_eligible_at = clock_timestamp() + interval '1 hour' WHERE id = ?", accepted.ID)
	reopened, err := postgres.Open(t.Context(), fixture.dbOptions)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	reopenedFixture := buildLifecycleDatabaseFixture(t, reopened, fixture.dbOptions, fixture.definition, fixture.options)
	reopenedTask := reopenedFixture.readTask(t, accepted.ID, task.RetryWait)
	reopenedFixture.sweepTogether(t)
	if snapshot := reopenedFixture.readTask(t, accepted.ID, task.RetryWait); !snapshot.NextEligibleAt.Equal(*reopenedTask.NextEligibleAt) {
		t.Fatalf("an ineligible retry changed on restart: %+v", snapshot)
	}
	fixture.exec(t, "UPDATE tasks SET next_eligible_at = clock_timestamp() - interval '1 second' WHERE id = ?", accepted.ID)
	reopenedFixture.sweepTogether(t)
	queued := reopenedFixture.readTask(t, accepted.ID, task.Queued)
	if queued.NextEligibleAt != nil || queued.AttemptCount != 1 || reopenedFixture.dispatchCount(t, accepted.ID) != 2 {
		t.Fatalf("retry activation was not unique and atomic: %+v", queued)
	}
	if oldAssignment, err := reopenedFixture.execution.ClaimDispatch(t.Context(), reopenedFixture.scope, firstClaim); err != nil || oldAssignment != nil {
		t.Fatalf("old dispatch created a new attempt: %+v, %v", oldAssignment, err)
	}
	secondClaim, second := reopenedFixture.claim(t, accepted, "worker-2")
	if secondClaim.DispatchID == firstClaim.DispatchID || second.FencingToken != 2 {
		t.Fatalf("retry did not advance dispatch and fencing token: %+v %+v", secondClaim, second)
	}
	if err := reopenedFixture.execution.CompleteAttempt(t.Context(), reopenedFixture.scope, failure); err != nil {
		t.Fatalf("matching previous failure did not replay after reassignment: %v", err)
	}
	conflicting := completionFor(firstClaim, first)
	conflicting.Result = []byte(`{"wrong":true}`)
	if err := reopenedFixture.execution.CompleteAttempt(t.Context(), reopenedFixture.scope, conflicting); !errors.Is(err, execution.ErrStaleOwner) {
		t.Fatalf("stale fresh completion returned %v", err)
	}
	completion := completionFor(secondClaim, second)
	completion.Result = []byte(`{"sum":6}`)
	if err := reopenedFixture.execution.CompleteAttempt(t.Context(), reopenedFixture.scope, completion); err != nil {
		t.Fatal(err)
	}
	reopenedFixture.sweepTogether(t)
	succeeded := reopenedFixture.readTask(t, accepted.ID, task.Succeeded)
	if string(succeeded.Result) != `{"sum":6}` || succeeded.ErrorCode != "" || succeeded.AttemptCount != 2 {
		t.Fatalf("success changed or retained intermediate failure: %+v", succeeded)
	}
	firstPage, err := reopenedFixture.execution.ListTaskAttempts(t.Context(), reopenedFixture.scope, succeeded.ID, execution.AttemptQuery{Limit: 1})
	if err != nil || len(firstPage.Items) != 1 || firstPage.Items[0].Number != 1 || firstPage.NextAfterNumber != 1 {
		t.Fatalf("first attempt page: %+v, %v", firstPage, err)
	}
	nextPage, err := reopenedFixture.execution.ListTaskAttempts(t.Context(), reopenedFixture.scope, succeeded.ID, execution.AttemptQuery{
		Limit: 1, AfterNumber: firstPage.NextAfterNumber,
	})
	if err != nil || len(nextPage.Items) != 1 || nextPage.Items[0].Number != 2 || nextPage.NextAfterNumber != 0 {
		t.Fatalf("next attempt page: %+v, %v", nextPage, err)
	}

}

func TestPermanentFailureAndCrashExhaustion(t *testing.T) {
	fixture := newLifecycleDatabaseFixture(t)
	permanent := fixture.submit(t, "permanent")
	claim, assignment := fixture.claim(t, permanent, "permanent-worker")
	completion := completionFor(claim, assignment)
	completion.ErrorCode = execution.PermanentFailure
	if err := fixture.execution.CompleteAttempt(t.Context(), fixture.scope, completion); err != nil {
		t.Fatal(err)
	}
	failed := fixture.readTask(t, permanent.ID, task.Failed)
	if failed.ErrorCode != execution.PermanentFailure || failed.AttemptCount != 1 {
		t.Fatalf("permanent failure was retried: %+v", failed)
	}
	legacy := fixture.submit(t, "legacy-permanent")
	legacyClaim, legacyAssignment := fixture.claim(t, legacy, "legacy-worker")
	legacyCompletion := completionFor(legacyClaim, legacyAssignment)
	legacyCompletion.ErrorCode = execution.HandlerFailed
	for range 2 {
		if err := fixture.execution.CompleteAttempt(t.Context(), fixture.scope, legacyCompletion); err != nil {
			t.Fatalf("legacy completion failed: %v", err)
		}
	}
	if snapshot := fixture.readTask(t, legacy.ID, task.Failed); snapshot.ErrorCode != execution.HandlerFailed || snapshot.AttemptCount != 1 {
		t.Fatalf("legacy terminal outcome changed: %+v", snapshot)
	}

	exhausted := fixture.submit(t, "exhausted")
	for number := 1; number <= fixture.definition.Policy.MaxAttempts; number++ {
		claim, assignment := fixture.claim(t, exhausted, fmt.Sprintf("expiring-worker-%d", number))
		fixture.expireLease(t, assignment.AttemptID)
		if _, err := fixture.execution.RenewLease(t.Context(), fixture.scope, ownerFor(claim, assignment)); !errors.Is(err, execution.ErrStaleOwner) {
			t.Fatalf("expired owner revived: %v", err)
		}
		fixture.sweepTogether(t)
		if number < fixture.definition.Policy.MaxAttempts {
			fixture.exec(t, "UPDATE tasks SET next_eligible_at = clock_timestamp() WHERE id = ? AND status = 'retry_wait'", exhausted.ID)
			fixture.sweepTogether(t)
			fixture.readTask(t, exhausted.ID, task.Queued)
		}
	}
	failed = fixture.readTask(t, exhausted.ID, task.Failed)
	history := fixture.history(t, exhausted.ID)
	if failed.ErrorCode != execution.AttemptsExhausted || failed.AttemptCount != fixture.definition.Policy.MaxAttempts ||
		len(history) != failed.AttemptCount || fixture.dispatchCount(t, exhausted.ID) != failed.AttemptCount {
		t.Fatalf("unexpected exhaustion state: %+v, %+v", failed, history)
	}
	for index, attempt := range history {
		if attempt.Number != index+1 || attempt.FencingToken != int64(index+1) || attempt.Status != execution.LeaseExpired {
			t.Fatalf("attempt history did not retain crash reason: %+v", history)
		}
	}
}

func TestHeartbeatCannotExtendDeadlineAndCompetesWithRecovery(t *testing.T) {
	fixture := newLifecycleDatabaseFixture(t)
	accepted := fixture.submit(t, "deadline")
	claim, assignment := fixture.claim(t, accepted, "deadline-worker")
	owner := ownerFor(claim, assignment)
	renewed, err := fixture.execution.RenewLease(t.Context(), fixture.scope, owner)
	if err != nil || !renewed.DeadlineAt.Equal(assignment.DeadlineAt) || renewed.LeaseExpiresAt.Before(assignment.LeaseExpiresAt) {
		t.Fatalf("renewal changed the deadline or shortened lease: %+v, %v", renewed, err)
	}

	shorterPolicy := execution.LeasePolicy{Duration: 900 * time.Millisecond, Heartbeat: 200 * time.Millisecond}
	shorterService, err := executionServiceFactory.NewPostgresService(fixture.database, fixture.registry, shorterPolicy, nil)
	if err != nil {
		t.Fatal(err)
	}
	nonRegressive, err := shorterService.RenewLease(t.Context(), fixture.scope, owner)
	if err != nil || !nonRegressive.LeaseExpiresAt.Equal(renewed.LeaseExpiresAt) {
		t.Fatalf("shorter lease setting shortened existing ownership: %+v, %v", nonRegressive, err)
	}

	// Model a short remaining hard deadline while both ownership actions
	// contend with a recovery scan. Hold the task lock across the boundary.
	tx := fixture.database.ORM().Begin()
	defer tx.Rollback()
	if err := tx.Exec("SELECT id FROM tasks WHERE id = ? FOR UPDATE", assignment.TaskID).Error; err != nil {
		t.Fatal(err)
	}
	var deadline time.Time
	if err := tx.Raw(`
		UPDATE attempts SET deadline_at = statement_timestamp() + interval '200 milliseconds',
		                    lease_expires_at = statement_timestamp() + interval '200 milliseconds'
		WHERE id = ? RETURNING deadline_at
	`, assignment.AttemptID).Scan(&deadline).Error; err != nil {
		t.Fatal(err)
	}
	outcomes := make(chan error, 2)
	completion := completionFor(claim, assignment)
	completion.Result = []byte(`{"sum":6}`)
	go func() {
		_, err := fixture.execution.RenewLease(t.Context(), fixture.scope, owner)
		outcomes <- err
	}()
	go func() { outcomes <- fixture.execution.CompleteAttempt(t.Context(), fixture.scope, completion) }()
	awaitWorkerCondition(t, t.Context(), "database deadline under task lock", func() bool {
		var due bool
		if err := tx.Raw("SELECT clock_timestamp() >= ?", deadline).Scan(&due).Error; err != nil {
			t.Fatal(err)
		}
		return due
	})
	if err := tx.Commit().Error; err != nil {
		t.Fatal(err)
	}
	fixture.sweepTogether(t)
	for range 2 {
		if err := <-outcomes; !errors.Is(err, execution.ErrStaleOwner) {
			t.Fatalf("operation waiting across deadline returned %v", err)
		}
	}
	// The competing scans may both skip this task while the ownership
	// requests hold its row lock. Run the next scan after those requests
	// have released the lock to verify the deadline transition.
	fixture.sweepTogether(t)
	history := fixture.history(t, accepted.ID)
	if len(history) != 1 || history[0].Status != execution.TimedOut || history[0].ErrorCode != execution.TimedOut {
		t.Fatalf("hard deadline did not take precedence: %+v", history)
	}

	healthy := fixture.submit(t, "completion-wins")
	claim, assignment = fixture.claim(t, healthy, "healthy-worker")
	if _, err := fixture.execution.RenewLease(t.Context(), fixture.scope, ownerFor(claim, assignment)); err != nil {
		t.Fatal(err)
	}
	completion = completionFor(claim, assignment)
	completion.Result = []byte(`{"sum":6}`)
	var race sync.WaitGroup
	race.Go(func() { fixture.sweepTogether(t) })
	err = fixture.execution.CompleteAttempt(t.Context(), fixture.scope, completion)
	race.Wait()
	if err != nil {
		t.Fatal(err)
	}
	fixture.readTask(t, healthy.ID, task.Succeeded)
}

func TestReconciliationIsBoundedDuringBacklogAndClaimRace(t *testing.T) {
	fixture := newLifecycleDatabaseFixture(t)
	dispatch, err := dispatchServiceFactory.NewPostgresService(fixture.database)
	if err != nil {
		t.Fatal(err)
	}
	for index := range 9 {
		fixture.submit(t, fmt.Sprintf("backlog-%d", index))
		publication, err := dispatch.ReserveNextPublication(t.Context())
		if err != nil || publication == nil {
			t.Fatalf("reserve fixture publication: %v, %v", publication, err)
		}
		if err := dispatch.MarkPublished(t.Context(), *publication); err != nil {
			t.Fatal(err)
		}
	}
	// Exercise the selection indexes with thousands of queued dispatches
	// alongside the small set created through public service operations.
	if err := fixture.database.ORM().WithContext(t.Context()).Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec(`
            INSERT INTO tasks (id, tenant_id, definition_owner_id, definition_version_id, submission_key,
                submission_fingerprint, correlation_id, input, status, max_attempts, attempt_timeout_ms,
                retry_base_ms, retry_cap_ms, current_dispatch_id, created_at, updated_at)
            SELECT 'backlog-task-' || n, ?, ?, ?, 'backlog-key-' || n, repeat('a', 64),
                'backlog', '{}', 'queued', 3, 1000, 1000, 30000, 'backlog-dispatch-' || n, now(), now()
            FROM generate_series(1, 5000) AS n
        `, fixture.scope.TenantID, fixture.scope.TenantID, fixture.versionID).Error; err != nil {
			return err
		}
		return tx.Exec(`
            INSERT INTO outbox (id, tenant_id, task_id, definition_version_id, created_at, published_at, last_confirmed_at)
            SELECT 'backlog-dispatch-' || n, ?, 'backlog-task-' || n, ?, now(), now(), now()
            FROM generate_series(1, 5000) AS n
        `, fixture.scope.TenantID, fixture.versionID).Error
	}); err != nil {
		t.Fatal(err)
	}
	fixture.exec(t, "ANALYZE outbox")
	fixture.exec(t, "UPDATE outbox SET published_at = clock_timestamp() - interval '2 hours', last_confirmed_at = clock_timestamp() - interval '2 hours'")
	fixture.sweepTogether(t)
	var replayed int64
	if err := fixture.database.ORM().Table("outbox").Where("replay_count = 1").Count(&replayed).Error; err != nil || replayed == 0 || replayed > int64(fixture.options.BatchSize)*2 {
		t.Fatalf("overlapping scans did not bound replay: %d, %v", replayed, err)
	}
	publication, err := dispatch.ReserveNextPublication(t.Context())
	if err != nil || publication == nil {
		t.Fatalf("reserve reconciled dispatch: %v, %v", publication, err)
	}
	if err := dispatch.MarkPublished(t.Context(), *publication); err != nil {
		t.Fatal(err)
	}
	fixture.sweepTogether(t)
	var cooledDown bool
	if err := fixture.database.ORM().Raw("SELECT published_at IS NOT NULL AND replay_count = 1 FROM outbox WHERE id = ?",
		publication.DispatchID).Row().Scan(&cooledDown); err != nil || !cooledDown {
		t.Fatalf("republished dispatch became immediately eligible again: %t, %v", cooledDown, err)
	}

	// Establish that exactly one claim wins on duplicate current delivery,
	// regardless of whether the reconciliation sweep locks the task first.
	fixture.exec(t, `
		UPDATE outbox SET reconciliation_anchor = clock_timestamp() - interval '2 hours',
		                  published_at = clock_timestamp() - interval '2 hours' WHERE id = ?
	`, publication.DispatchID)
	accepted := task.Task{ID: publication.TaskID, DefinitionVersionID: fixture.versionID}
	var race sync.WaitGroup
	race.Go(func() { fixture.sweepTogether(t) })
	_, _ = raceNamedClaims(t, fixture.execution, fixture.scope, accepted, publication.DispatchID)
	race.Wait()
	var confirmed, claimed bool
	if err := fixture.database.ORM().Raw(`
		SELECT last_confirmed_at IS NOT NULL, claimed_at IS NOT NULL FROM outbox WHERE id = ?
	`, publication.DispatchID).Row().Scan(&confirmed, &claimed); err != nil || !confirmed || !claimed {
		t.Fatalf("reconciliation or claim lost publication audit data: %v %v %v", confirmed, claimed, err)
	}
}

type lifecycleDatabaseFixture struct {
	database   *postgres.Database
	dbOptions  postgres.Options
	definition integrationContract
	options    execution.LifecycleOptions
	tasks      task.IService
	scope      tenant.TenantContext
	registry   taskdefinition.IService
	versionID  string
	execution  execution.IService
}

func newLifecycleDatabaseFixture(t *testing.T) lifecycleDatabaseFixture {
	t.Helper()
	database, dbOptions := postgrestest.New(t, true)
	options := execution.DefaultLifecycleOptions()
	options.BatchSize = 2
	options.RecoveryInterval = time.Hour
	options.SuspensionExpiryInterval = time.Hour
	options.RetryInterval = time.Hour
	options.ReconcileInterval = time.Hour
	options.ReconcileStaleAge = time.Hour
	definition := integrationDefinition(integrationTaskType())
	definition.Policy.RetryBase = 10 * time.Second
	definition.Policy.RetryCap = 10 * time.Second
	return buildLifecycleDatabaseFixture(t, database, dbOptions, definition, options)
}

func buildLifecycleDatabaseFixture(t *testing.T, database *postgres.Database, dbOptions postgres.Options, definition integrationContract, options execution.LifecycleOptions) lifecycleDatabaseFixture {
	t.Helper()
	scope := tenant.TenantContext{TenantID: tenant.MigrationID}
	registry := testDefinitionService(t, database)
	version := registerIntegrationDefinition(t, registry, scope, definition)
	tasks, err := taskServiceFactory.NewPostgresService(database, registry, nil, taskpolicy.DefaultPolicyLimits())
	if err != nil {
		t.Fatal(err)
	}
	service, err := executionServiceFactory.NewPostgresService(database, registry, options.Lease, nil)
	if err != nil {
		t.Fatal(err)
	}
	return lifecycleDatabaseFixture{
		database: database, dbOptions: dbOptions, definition: definition, options: options,
		scope: scope, tasks: tasks, registry: registry, versionID: version.ID, execution: service,
	}
}

func (fixture lifecycleDatabaseFixture) submit(t *testing.T, key string) task.Task {
	t.Helper()
	accepted, _, err := fixture.tasks.Submit(t.Context(), fixture.scope, task.SubmitRequest{
		Key: key, Definition: taskdefinition.VersionReference{Name: fixture.definition.Name, Version: 1}, Input: []byte(`{"numbers":[1,2,3]}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	return accepted
}

func (fixture lifecycleDatabaseFixture) claim(t *testing.T, accepted task.Task, workerID string) (execution.Claim, *execution.Assignment) {
	t.Helper()
	var dispatchID string
	if err := fixture.database.ORM().Raw("SELECT current_dispatch_id FROM tasks WHERE id = ?", accepted.ID).Row().Scan(&dispatchID); err != nil {
		t.Fatal(err)
	}
	claim := execution.Claim{WorkerID: workerID, RequestID: workerID, TaskID: accepted.ID, DefinitionVersionID: accepted.DefinitionVersionID, DispatchID: dispatchID}
	assignment, err := fixture.execution.ClaimDispatch(t.Context(), fixture.scope, claim)
	if err != nil || assignment == nil {
		t.Fatalf("claim returned %+v, %v", assignment, err)
	}
	return claim, assignment
}

func (fixture lifecycleDatabaseFixture) readTask(t *testing.T, id string, status task.Status) task.Task {
	t.Helper()
	snapshot, err := fixture.tasks.GetTask(t.Context(), fixture.scope, id)
	if err != nil || snapshot.Status != status {
		t.Fatalf("task = %+v, %v, want %s", snapshot, err, status)
	}
	return snapshot
}

func (fixture lifecycleDatabaseFixture) history(t *testing.T, id string) []execution.Attempt {
	t.Helper()
	history, err := fixture.execution.ListTaskAttempts(t.Context(), fixture.scope, id, execution.AttemptQuery{})
	if err != nil {
		t.Fatal(err)
	}
	return history.Items
}

func (fixture lifecycleDatabaseFixture) dispatchCount(t *testing.T, taskID string) int {
	t.Helper()
	var count int64
	if err := fixture.database.ORM().Table("outbox").Where("task_id = ?", taskID).Count(&count).Error; err != nil {
		t.Fatal(err)
	}
	return int(count)
}

func (fixture lifecycleDatabaseFixture) exec(t *testing.T, statement string, args ...any) {
	t.Helper()
	if err := fixture.database.ORM().WithContext(t.Context()).Exec(statement, args...).Error; err != nil {
		t.Fatal(err)
	}
}

func (fixture lifecycleDatabaseFixture) expireLease(t *testing.T, attemptID string) {
	t.Helper()
	fixture.exec(t, `
		UPDATE attempts SET started_at = statement_timestamp() - interval '2 seconds',
		                    lease_expires_at = statement_timestamp() - interval '1 second' WHERE id = ?
	`, attemptID)
}

func (fixture lifecycleDatabaseFixture) sweepTogether(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var swept sync.WaitGroup
	first := &oneLifecycleSweep{done: make(chan struct{}, 4)}
	second := &oneLifecycleSweep{done: make(chan struct{}, 4)}
	firstLifecycle, err := executionServiceFactory.NewPostgresLifecycleService(fixture.database, fixture.options, first)
	if err != nil {
		t.Fatal(err)
	}
	secondLifecycle, err := executionServiceFactory.NewPostgresLifecycleService(fixture.database, fixture.options, second)
	if err != nil {
		t.Fatal(err)
	}
	for _, service := range []*execution.LifecycleService{firstLifecycle, secondLifecycle} {
		swept.Go(func() { service.RunRecovery(ctx) })
		swept.Go(func() { service.RunRetryActivation(ctx) })
		swept.Go(func() { service.RunDispatchReconciliation(ctx) })
		swept.Go(func() { service.RunSuspensionExpiry(ctx) })
	}
	for range 4 {
		<-first.done
		<-second.done
	}
	cancel()
	swept.Wait()
	if first.failed.Load() || second.failed.Load() {
		t.Fatal("lifecycle scan failed")
	}
}

func ownerFor(claim execution.Claim, assignment *execution.Assignment) execution.Ownership {
	return execution.Ownership{
		WorkerID: claim.WorkerID, TaskID: claim.TaskID, AttemptID: assignment.AttemptID, FencingToken: assignment.FencingToken,
	}
}

func completionFor(claim execution.Claim, assignment *execution.Assignment) execution.Completion {
	return execution.Completion{
		WorkerID: claim.WorkerID, TaskID: claim.TaskID, AttemptID: assignment.AttemptID, FencingToken: assignment.FencingToken,
	}
}

type oneLifecycleSweep struct {
	done   chan struct{}
	seen   sync.Map
	failed atomic.Bool
}

func (observer *oneLifecycleSweep) ObserveExecution(string) {}

func (observer *oneLifecycleSweep) ObserveExecutionSweep(kind execution.SweepKind, _ execution.SweepResult, failed bool) {
	if failed {
		observer.failed.Store(true)
	}
	if _, seen := observer.seen.LoadOrStore(kind, true); !seen {
		observer.done <- struct{}{}
	}
}

func TestSharedLifecycleRecoversBothTenants(t *testing.T) {
	fixture := newLifecycleDatabaseFixture(t)
	other := newIntegrationActor(t, fixture.database, "second-sweep-owner")
	version := registerIntegrationDefinition(t, fixture.registry, other.scope, fixture.definition)
	firstTask := fixture.submit(t, "same-submission")
	secondTask, _, err := fixture.tasks.Submit(t.Context(), other.scope, task.SubmitRequest{
		Key: "same-submission", Definition: taskdefinition.VersionReference{Name: version.Name, Version: version.Version},
		Input: []byte(`{}`),
	})
	if err != nil {
		t.Fatal(err)
	}

	secondFixture := fixture
	secondFixture.scope = other.scope
	for _, ownership := range []struct {
		tenant lifecycleDatabaseFixture
		task   task.Task
	}{
		{fixture, firstTask},
		{secondFixture, secondTask},
	} {
		_, assignment := ownership.tenant.claim(t, ownership.task, "shared-worker")
		fixture.expireLease(t, assignment.AttemptID)
	}
	fixture.sweepTogether(t)
	first := fixture.readTask(t, firstTask.ID, task.RetryWait)
	second := secondFixture.readTask(t, secondTask.ID, task.RetryWait)
	fixture.exec(t, "UPDATE tasks SET next_eligible_at = clock_timestamp() WHERE id IN ?", []string{first.ID, second.ID})
	fixture.sweepTogether(t)
	for _, accepted := range []task.Task{first, second} {
		var tenantMatches, dispatches int64
		if err := fixture.database.ORM().Raw(`
			SELECT count(*) FILTER (WHERE tenant_id = ?), count(*) FROM outbox WHERE task_id = ?
		`, accepted.TenantID, accepted.ID).Row().Scan(&tenantMatches, &dispatches); err != nil ||
			tenantMatches != 2 || dispatches != 2 {
			t.Fatalf("retry dispatch ownership for %s: %d scoped of %d total, %v", accepted.ID, tenantMatches, dispatches, err)
		}
	}
	fixture.readTask(t, first.ID, task.Queued)
	secondFixture.readTask(t, second.ID, task.Queued)
}
