//go:build integration

package integrationtest

import (
	"context"
	"testing"

	"github.com/vsinghania/el-capitan/sdk/go"
)

// HandlerFunc is the body of a test handler.
type HandlerFunc func(context.Context, elcapitan.Task) (elcapitan.HandlerResult, error)

type functionHandler struct {
	definition elcapitan.DefinitionReference
	run        HandlerFunc
}

// NewHandler lets a test write a handler inline.
func NewHandler(definition elcapitan.DefinitionReference, run HandlerFunc) elcapitan.TaskHandler {
	return functionHandler{definition: definition, run: run}
}

func (handler functionHandler) Metadata() elcapitan.HandlerMetadata {
	return elcapitan.HandlerMetadata{Definition: handler.definition}
}

func (handler functionHandler) Execute(ctx context.Context, task elcapitan.Task) (elcapitan.HandlerResult, error) {
	return handler.run(ctx, task)
}

func StartWorker(t *testing.T, parent context.Context, options elcapitan.WorkerOptions) (context.CancelFunc, <-chan struct{}) {
	t.Helper()
	worker, err := elcapitan.NewWorker(options)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := worker.Run(ctx); err != nil {
			t.Errorf("worker exited: %v", err)
		}
	}()
	t.Cleanup(func() { cancel(); <-done })
	return cancel, done
}
