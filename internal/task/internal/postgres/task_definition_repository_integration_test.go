//go:build integration

package postgres

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	platformpostgres "github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/workflow-engine/internal/task"
	"github.com/vsinghania/workflow-engine/internal/task/internal/schema"
)

func registrarFor(t *testing.T, database *platformpostgres.Database) *task.Service {
	t.Helper()
	registrar, err := task.NewService(
		NewRepository(database.ORM()),
		schema.Validate,
		task.DefaultPolicyLimits(),
	)
	if err != nil {
		t.Fatal(err)
	}
	return registrar
}

func integrationDefinition(name string) task.Definition {
	return task.Definition{
		Type:         name,
		InputSchema:  []byte(`{"type":"object","properties":{"number":{"type":"integer"}}}`),
		OutputSchema: []byte(`{"type":"integer"}`),
		Policy:       task.DefaultPolicy(),
	}
}

func countDefinitions(t *testing.T, database *platformpostgres.Database) int64 {
	t.Helper()
	var count int64
	if err := database.ORM().WithContext(t.Context()).Model(&definitionRecord{}).Count(&count).Error; err != nil {
		t.Fatal(err)
	}
	return count
}

func TestCatalogRegistrationIsAtomicAndImmutable(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	registrar := registrarFor(t, database)
	existing := integrationDefinition("z.existing.v1")
	if err := registrar.RegisterCatalog(t.Context(), []task.Definition{existing}); err != nil {
		t.Fatal(err)
	}

	changedPolicy := existing
	changedPolicy.Policy.MaxAttempts = 1
	changedPolicy.InputSchema = []byte(`{ "properties": {"number": {"type": "integer"}}, "type": "object" }`)
	if err := registrar.RegisterCatalog(t.Context(), []task.Definition{changedPolicy}); err != nil {
		t.Fatalf("policy or formatting changed immutable schema identity: %v", err)
	}

	conflict := existing
	conflict.OutputSchema = []byte(`{"type":"string"}`)
	newDefinition := integrationDefinition("a.new.v1")
	err := registrar.RegisterCatalog(t.Context(), []task.Definition{newDefinition, conflict})
	if !errors.Is(err, task.ErrDefinitionConflict) {
		t.Fatalf("expected schema conflict, got %v", err)
	}
	if count := countDefinitions(t, database); count != 1 {
		t.Fatalf("partial catalog committed: %d definitions", count)
	}
}

func TestConcurrentCatalogRegistration(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	registrar := registrarFor(t, database)
	definitions := []task.Definition{
		integrationDefinition("a.task.v1"),
		integrationDefinition("z.task.v1"),
	}

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	const writers = 12
	start := make(chan struct{})
	results := make(chan error, writers)
	var workers sync.WaitGroup

	for index := range writers {
		workers.Go(func() {
			<-start
			ordered := []task.Definition{definitions[0], definitions[1]}
			if index%2 == 0 {
				ordered[0], ordered[1] = ordered[1], ordered[0]
			}
			results <- registrar.RegisterCatalog(ctx, ordered)
		})
	}

	close(start)
	workers.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}
	if count := countDefinitions(t, database); count != 2 {
		t.Fatalf("concurrent registration created %d definitions", count)
	}
}

func TestConflictingConcurrentDefinitionsHaveOneWinner(t *testing.T) {
	database, _ := postgrestest.New(t, true)
	registrar := registrarFor(t, database)
	left := integrationDefinition("race.task.v1")
	right := left
	right.OutputSchema = []byte(`{"type":"boolean"}`)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	start := make(chan struct{})
	results := make(chan error, 2)
	var workers sync.WaitGroup
	for _, definition := range []task.Definition{left, right} {
		workers.Go(func() {
			<-start
			results <- registrar.RegisterCatalog(ctx, []task.Definition{definition})
		})
	}
	close(start)
	workers.Wait()
	close(results)

	succeeded, conflicted := 0, 0
	for err := range results {
		switch {
		case err == nil:
			succeeded++
		case errors.Is(err, task.ErrDefinitionConflict):
			conflicted++
		default:
			t.Fatalf("unexpected registration outcome: %v", err)
		}
	}
	if succeeded != 1 || conflicted != 1 || countDefinitions(t, database) != 1 {
		t.Fatalf("expected one winner and one conflict, got %d/%d", succeeded, conflicted)
	}
}

func TestCatalogSurvivesReopenAndCancellation(t *testing.T) {
	database, options := postgrestest.New(t, true)
	definitions := []task.Definition{integrationDefinition("durable.task.v1")}
	if err := registrarFor(t, database).RegisterCatalog(t.Context(), definitions); err != nil {
		t.Fatal(err)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := platformpostgres.Open(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if countDefinitions(t, reopened) != 1 {
		t.Fatal("catalog did not survive reopening the pool")
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := reopened.CheckSchema(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation identity lost: %v", err)
	}
	if err := NewRepository(reopened.ORM()).RegisterDefinitions(ctx, definitions); !errors.Is(err, context.Canceled) {
		t.Fatalf("repository ignored cancellation: %v", err)
	}
	if countDefinitions(t, reopened) != 1 {
		t.Fatal("cancelled registration changed durable state")
	}
}
