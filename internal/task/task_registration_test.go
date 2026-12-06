package task_test

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/vsinghania/workflow-engine/internal/task"
)

type repositoryFunc func(context.Context, []task.Definition) error

func (function repositoryFunc) RegisterDefinitions(ctx context.Context, definitions []task.Definition) error {
	return function(ctx, definitions)
}

func definition() task.Definition {
	return task.Definition{
		Type:         "demo.sum.v1",
		InputSchema:  []byte(`true`),
		OutputSchema: []byte(`true`),
		Policy:       task.DefaultPolicy(),
	}
}

func TestRegistrarValidatesBeforePersisting(t *testing.T) {
	repositoryCalled := false
	repository := repositoryFunc(func(context.Context, []task.Definition) error {
		repositoryCalled = true
		return nil
	})

	validator := func(context.Context, []byte) ([]byte, error) {
		return nil, task.ErrInvalidSchema
	}
	registrar, err := task.NewService(repository, validator, task.DefaultPolicyLimits())
	if err != nil {
		t.Fatal(err)
	}

	err = registrar.RegisterCatalog(t.Context(), []task.Definition{definition()})
	if !errors.Is(err, task.ErrInvalidSchema) || repositoryCalled {
		t.Fatalf("invalid schema reached repository: error=%v, called=%t", err, repositoryCalled)
	}
}

func TestRegistrarRejectsDuplicateTypesAndInvalidPolicies(t *testing.T) {
	repository := repositoryFunc(func(context.Context, []task.Definition) error {
		t.Fatal("invalid catalog reached persistence")
		return nil
	})
	validator := func(_ context.Context, raw []byte) ([]byte, error) {
		return bytes.Clone(raw), nil
	}
	registrar, err := task.NewService(repository, validator, task.DefaultPolicyLimits())
	if err != nil {
		t.Fatal(err)
	}

	duplicate := []task.Definition{definition(), definition()}
	if err := registrar.RegisterCatalog(t.Context(), duplicate); !errors.Is(err, task.ErrInvalidCatalog) {
		t.Fatalf("duplicate type accepted: %v", err)
	}

	invalid := definition()
	invalid.Policy.MaxAttempts = 0
	if err := registrar.RegisterCatalog(t.Context(), []task.Definition{invalid}); !errors.Is(err, task.ErrInvalidPolicy) {
		t.Fatalf("invalid policy accepted: %v", err)
	}
}

func TestRegistrarPreservesCanonicalDocumentsAndErrorIdentity(t *testing.T) {
	repositoryError := errors.New("persistence unavailable")
	repository := repositoryFunc(func(_ context.Context, definitions []task.Definition) error {
		if string(definitions[0].InputSchema) != `{"type":"integer"}` {
			t.Fatal("canonical schema was not passed to persistence")
		}
		return repositoryError
	})
	validator := func(context.Context, []byte) ([]byte, error) {
		return []byte(`{"type":"integer"}`), nil
	}
	registrar, err := task.NewService(repository, validator, task.DefaultPolicyLimits())
	if err != nil {
		t.Fatal(err)
	}

	original := definition()
	err = registrar.RegisterCatalog(t.Context(), []task.Definition{original})
	if !errors.Is(err, repositoryError) {
		t.Fatalf("repository error identity lost: %v", err)
	}
	if string(original.InputSchema) != "true" {
		t.Fatal("caller-owned definition was mutated")
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := registrar.RegisterCatalog(ctx, []task.Definition{original}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation was not preserved: %v", err)
	}
}
