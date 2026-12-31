//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/displayname"
	"github.com/vsinghania/el-capitan/internal/platform/identity"
	"github.com/vsinghania/el-capitan/internal/platform/jsonschema"
	platformpostgres "github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	taskDefinitionServiceFactory "github.com/vsinghania/el-capitan/internal/taskdefinition/factory"
	"github.com/vsinghania/el-capitan/internal/taskdefinition/internal/postgres"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"gorm.io/gorm"
)

func TestRegistryVersionsPersistAndReplayAcrossServiceRestart(t *testing.T) {
	database, databaseOptions := postgrestest.New(t, true)
	defaults := taskpolicy.DefaultPolicy()
	limits := taskpolicy.DefaultPolicyLimits()
	service := openRegistry(t, database, defaults, limits)

	firstRequest := registration("repository.parse", "first")
	firstRequest.Policy.MaxAttempts = new(5)
	first := registerVersion(t, service, firstRequest, 1)
	secondRequest := firstRequest
	secondRequest.Key = "second"
	second := registerVersion(t, service, secondRequest, 2)
	if first.ID == second.ID || first.TaskDefinitionID != second.TaskDefinitionID || first.ContentHash != second.ContentHash {
		t.Fatalf("expected distinct versions of one identical contract: %+v, %+v", first, second)
	}
	if first.CreatedAt.IsZero() || second.CreatedAt.Before(first.CreatedAt) || first.Policy.MaxAttempts != 5 {
		t.Fatalf("version metadata was not persisted: %+v, %+v", first, second)
	}
	clone := registerVersion(t, service, registration("repository.clone", "clone"), 1)
	if clone.TaskDefinitionID == first.TaskDefinitionID {
		t.Fatal("two logical names share an identity")
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := platformpostgres.Open(t.Context(), databaseOptions)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	defaults.MaxAttempts = 2
	defaults.RetryCap = 20 * time.Second
	limits.MaxAttempts = 3
	limits.MaxRetryCap = 25 * time.Second
	service = openRegistry(t, reopened, defaults, limits)

	replayed, created, err := service.Register(t.Context(), tenant.TenantContext{TenantID: tenant.MigrationID}, firstRequest)
	if err != nil || created || !reflect.DeepEqual(replayed, first) {
		t.Fatalf("original did not replay after changed defaults and limits: %+v, %t, %v", replayed, created, err)
	}
	third := registerVersion(t, service, registration(first.Name, "third"), 3)
	if third.Policy != defaults || third.ContentHash == first.ContentHash {
		t.Fatalf("new registration did not use current defaults: %+v", third)
	}
	persisted, err := service.GetVersion(t.Context(), tenant.TenantContext{TenantID: tenant.MigrationID}, taskdefinition.VersionReference{Name: first.Name, Version: 1})
	if err != nil || !reflect.DeepEqual(persisted, first) {
		t.Fatalf("exact contract changed on reload: %+v, %v", persisted, err)
	}
	if string(persisted.InputSchema) != `{"const":9.223372036854775807e18,"type":"integer"}` {
		t.Fatalf("schema numeric token changed: %s", persisted.InputSchema)
	}
}

func TestConcurrentFirstRegistrationsAllocateContiguousVersions(t *testing.T) {
	database, options := postgrestest.New(t, true)
	// Registration's statement snapshots must work even when a second
	// engine instance uses a stricter default transaction isolation.
	endpoint, err := url.Parse(options.URL)
	if err != nil {
		t.Fatal("invalid integration database URL")
	}
	parameters := endpoint.Query()
	parameters.Set("default_transaction_isolation", "serializable")
	endpoint.RawQuery = parameters.Encode()
	options.URL = endpoint.String()
	otherDatabase, err := platformpostgres.Open(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer otherDatabase.Close()

	const count = 16
	barrier := newWriteBarrier(count)
	services := []taskdefinition.IService{
		openRegistryAtBarrier(t, database, barrier),
		openRegistryAtBarrier(t, otherDatabase, barrier),
	}
	type outcome struct {
		version taskdefinition.Version
		created bool
		err     error
	}
	results := make(chan outcome, count)
	for index := range count {
		go func() {
			version, created, err := services[index%len(services)].Register(t.Context(), tenant.TenantContext{TenantID: tenant.MigrationID}, registration("repository.parse", fmt.Sprintf("key-%d", index)))
			results <- outcome{version: version, created: created, err: err}
		}()
	}

	var versions []int64
	var id string
	for range count {
		result := receive(t, results)
		if result.err != nil || !result.created {
			t.Errorf("concurrent distinct key failed: %+v", result)
			continue
		}
		if id == "" {
			id = result.version.TaskDefinitionID
		}
		if result.version.TaskDefinitionID != id {
			t.Error("concurrent first writes created multiple identities")
		}
		versions = append(versions, result.version.Version)
	}
	slices.Sort(versions)
	for index, version := range versions {
		if version != int64(index+1) {
			t.Fatalf("versions are not contiguous: %v", versions)
		}
	}
	page, err := services[0].ListDefinitions(t.Context(), tenant.TenantContext{TenantID: tenant.MigrationID}, taskdefinition.DefinitionQuery{})
	if err != nil || len(page.Items) != 1 || page.Items[0].LatestVersion != count {
		t.Fatalf("unexpected logical registry state: %+v, %v", page, err)
	}
}

func TestConcurrentRegistrationKeyRaceRollsBackLoser(t *testing.T) {
	tests := []struct {
		name   string
		first  taskdefinition.RegisterRequest
		second taskdefinition.RegisterRequest
		replay bool
	}{
		{"identical", registration("repository.parse", "shared"), registration("repository.parse", "shared"), true},
		{"same name different content", registration("repository.parse", "shared"), taskdefinition.RegisterRequest{
			Key: "shared", Name: "repository.parse", InputSchema: []byte("false"), OutputSchema: []byte("true"),
		}, false},
		{"different names", registration("repository.clone", "shared"), registration("repository.parse", "shared"), false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			database, options := postgrestest.New(t, true)
			otherDatabase, err := platformpostgres.Open(t.Context(), options)
			if err != nil {
				t.Fatal(err)
			}
			defer otherDatabase.Close()
			barrier := newWriteBarrier(2)
			type outcome struct {
				version taskdefinition.Version
				created bool
				err     error
			}
			results := make(chan outcome, 2)
			for index, request := range []taskdefinition.RegisterRequest{test.first, test.second} {
				service := openRegistryAtBarrier(t, []*platformpostgres.Database{database, otherDatabase}[index], barrier)
				go func() {
					version, created, err := service.Register(t.Context(), tenant.TenantContext{TenantID: tenant.MigrationID}, request)
					results <- outcome{version: version, created: created, err: err}
				}()
			}
			winner, loser := receive(t, results), receive(t, results)
			if loser.created {
				winner, loser = loser, winner
			}
			if winner.err != nil || !winner.created || winner.version.Version != 1 || loser.created {
				t.Fatalf("expected one winner: %+v and %+v", winner, loser)
			}
			if test.replay {
				if loser.err != nil || !reflect.DeepEqual(winner.version, loser.version) {
					t.Fatalf("matching loser must replay the committed version: %+v, %+v", winner, loser)
				}
			} else if !errors.Is(loser.err, taskdefinition.ErrRegistrationConflict) {
				t.Fatalf("mismatching loser must conflict: %v", loser.err)
			}
			service := openRegistry(t, database, taskpolicy.DefaultPolicy(), taskpolicy.DefaultPolicyLimits())
			page, err := service.ListDefinitions(t.Context(), tenant.TenantContext{TenantID: tenant.MigrationID}, taskdefinition.DefinitionQuery{})
			if err != nil || len(page.Items) != 1 || page.Items[0].LatestVersion != 1 {
				t.Fatalf("loser left allocated state: %+v, %v", page, err)
			}
			registerVersion(t, service, registration(winner.version.Name, "next"), 2)
		})
	}
}

func TestFailedVersionInsertRollsBackIdentityAndCounter(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	service := openRegistry(t, database, taskpolicy.DefaultPolicy(), taskpolicy.DefaultPolicyLimits())
	registerVersion(t, service, registration("repository.parse", "first"), 1)
	orm := database.ORM().WithContext(t.Context())
	if err := orm.Exec(`
		ALTER TABLE task_definition_versions
		ADD CONSTRAINT reject_test_registration CHECK (registration_key <> 'failing')
	`).Error; err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"repository.clone", "repository.parse"} {
		if _, created, err := service.Register(t.Context(), tenant.TenantContext{TenantID: tenant.MigrationID}, registration(name, "failing")); err == nil || created {
			t.Fatalf("test constraint did not fail registration for %s: %v", name, err)
		}
	}
	page, err := service.ListDefinitions(t.Context(), tenant.TenantContext{TenantID: tenant.MigrationID}, taskdefinition.DefinitionQuery{})
	if err != nil || len(page.Items) != 1 || page.Items[0].LatestVersion != 1 {
		t.Fatalf("failed transactions left state: %+v, %v", page, err)
	}
	registerVersion(t, service, registration("repository.parse", "after-failure"), 2)
	registerVersion(t, service, registration("repository.clone", "new-after-failure"), 1)
}

func TestRegistrationUsesIndependentLogicalRowLocks(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	service := openRegistry(t, database, taskpolicy.DefaultPolicy(), taskpolicy.DefaultPolicyLimits())
	registerVersion(t, service, registration("repository.parse", "first"), 1)

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	lock := database.ORM().WithContext(ctx).Begin()
	if lock.Error != nil {
		t.Fatal(lock.Error)
	}
	defer lock.Rollback()
	var id string
	if err := lock.Raw("SELECT id FROM task_definitions WHERE tenant_id = 'phase1a' AND name = 'repository.parse' FOR UPDATE").Row().Scan(&id); err != nil {
		t.Fatal(err)
	}
	blockedCtx, stop := context.WithTimeout(ctx, 300*time.Millisecond)
	defer stop()
	blocked := make(chan error, 1)
	go func() {
		_, _, err := service.Register(blockedCtx, tenant.TenantContext{TenantID: tenant.MigrationID}, registration("repository.parse", "blocked"))
		blocked <- err
	}()

	independent, created, err := service.Register(ctx, tenant.TenantContext{TenantID: tenant.MigrationID}, registration("repository.clone", "independent"))
	if err != nil || !created || independent.Version != 1 {
		t.Fatalf("registration for another name waited on the locked row: %+v, %t, %v", independent, created, err)
	}
	if err := receive(t, blocked); err == nil {
		t.Fatal("same-name registration unexpectedly completed with its row locked")
	}
	if err := lock.Rollback().Error; err != nil {
		t.Fatal(err)
	}
	registerVersion(t, service, registration("repository.parse", "blocked"), 2)
}

func TestRegistryPagesAreBoundedAndSorted(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	service := openRegistry(t, database, taskpolicy.DefaultPolicy(), taskpolicy.DefaultPolicyLimits())
	for index := 26; index > 0; index-- {
		name := fmt.Sprintf("repository.%02d", index)
		registerVersion(t, service, registration(name, name), 1)
	}
	registerVersion(t, service, registration("Repository.26", "uppercase"), 1)
	first, err := service.ListDefinitions(t.Context(), tenant.TenantContext{TenantID: tenant.MigrationID}, taskdefinition.DefinitionQuery{})
	if err != nil || len(first.Items) != 25 || first.Items[0].Name != "Repository.26" || first.NextAfterName != "repository.24" {
		t.Fatalf("unexpected default page: %+v, %v", first, err)
	}
	next, err := service.ListDefinitions(t.Context(), tenant.TenantContext{TenantID: tenant.MigrationID}, taskdefinition.DefinitionQuery{Limit: 100, AfterName: first.NextAfterName})
	if err != nil || len(next.Items) != 2 || next.Items[0].Name != "repository.25" || next.Items[1].Name != "repository.26" || next.NextAfterName != "" {
		t.Fatalf("unexpected continuation: %+v, %v", next, err)
	}
	if _, err := service.ListDefinitions(t.Context(), tenant.TenantContext{TenantID: tenant.MigrationID}, taskdefinition.DefinitionQuery{Limit: 101}); !errors.Is(err, taskdefinition.ErrInvalidRequest) {
		t.Fatalf("unbounded request was not rejected: %v", err)
	}
}

func TestVersionListPairsVersionsWithTheirCommittedDisplayName(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	service := openRegistry(t, database, taskpolicy.DefaultPolicy(), taskpolicy.DefaultPolicyLimits())
	original := registration("repository.parse", "first")
	original.DisplayName = displayNameChange(t, "Original")
	registerVersion(t, service, original, 1)
	renamed := registration("repository.parse", "second")
	renamed.DisplayName = displayNameChange(t, "Renamed")

	// Publish version 2 with its new name right after the first query of the list.
	var published atomic.Bool
	err := database.ORM().Callback().Query().After("gorm:query").Register("test:publish_version", func(*gorm.DB) {
		if published.CompareAndSwap(false, true) {
			registerVersion(t, service, renamed, 2)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	page, err := service.ListVersions(t.Context(), tenant.TenantContext{TenantID: tenant.MigrationID}, taskdefinition.VersionQuery{Name: original.Name})
	if err != nil || !published.Load() || len(page.Items) != 2 {
		t.Fatalf("list versions during a registration: %+v, %v", page, err)
	}
	for _, item := range page.Items {
		if item.Name != original.Name || item.DisplayName != "Renamed" {
			t.Fatalf("version %d was paired with the name %q (%s)", item.Version, item.DisplayName, item.Name)
		}
	}
}

func displayNameChange(t *testing.T, name string) displayname.Change {
	t.Helper()
	change, err := displayname.Set(name)
	if err != nil {
		t.Fatal(err)
	}
	return change
}

func openRegistry(t *testing.T, database *platformpostgres.Database, defaults taskpolicy.Policy, limits taskpolicy.PolicyLimits) taskdefinition.IService {
	t.Helper()
	service, err := taskDefinitionServiceFactory.NewPostgresService(database, taskdefinition.Options{Defaults: defaults, Limits: limits})
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func registerVersion(t *testing.T, service taskdefinition.IService, request taskdefinition.RegisterRequest, expected int64) taskdefinition.Version {
	t.Helper()
	version, created, err := service.Register(t.Context(), tenant.TenantContext{TenantID: tenant.MigrationID}, request)
	if err != nil || !created || version.Version != expected {
		t.Fatalf("register %s: version=%+v, created=%v, expected=%d, err=%v", request.Name, version, created, expected, err)
	}
	return version
}

func registration(name, key string) taskdefinition.RegisterRequest {
	return taskdefinition.RegisterRequest{
		Name: name, Key: key,
		InputSchema: []byte(`{"type":"integer","const":9.223372036854775807e18}`), OutputSchema: []byte("true"),
	}
}

// A writer reaches the barrier only after its initial key lookup missed.
type writeBarrier struct {
	expected int32
	arrived  atomic.Int32
	release  chan struct{}
}

func newWriteBarrier(count int32) *writeBarrier {
	return &writeBarrier{expected: count, release: make(chan struct{})}
}

func (barrier *writeBarrier) wait(ctx context.Context) error {
	if barrier.arrived.Add(1) == barrier.expected {
		close(barrier.release)
	}
	select {
	case <-barrier.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type waitingRepository struct {
	taskdefinition.IDefinitionRepository
	barrier *writeBarrier
}

func (repository waitingRepository) Register(ctx context.Context, owner tenant.TenantContext, registration taskdefinition.Registration) (taskdefinition.Version, error) {
	if err := repository.barrier.wait(ctx); err != nil {
		return taskdefinition.Version{}, err
	}
	return repository.IDefinitionRepository.Register(ctx, owner, registration)
}

func openRegistryAtBarrier(t *testing.T, database *platformpostgres.Database, barrier *writeBarrier) taskdefinition.IService {
	t.Helper()
	service, err := taskdefinition.NewService(taskdefinition.Dependencies{
		Repository: waitingRepository{IDefinitionRepository: postgres.NewRepository(database.ORM()), barrier: barrier},
		NewID:      identity.NewID,
		ValidateSchema: func(ctx context.Context, schema []byte) error {
			_, err := jsonschema.Validate(ctx, schema)
			return err
		},
	}, taskdefinition.Options{Defaults: taskpolicy.DefaultPolicy(), Limits: taskpolicy.DefaultPolicyLimits()})
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func receive[T any](t *testing.T, results <-chan T) T {
	t.Helper()
	select {
	case result := <-results:
		return result
	case <-time.After(8 * time.Second):
		t.Fatal("timed out waiting for registry result")
		var zero T
		return zero
	}
}
