//go:build integration

package integrationtest

import (
	"context"
	"testing"

	"github.com/vsinghania/workflow-engine/worker-sdk/go"
)

func StartWorker(t *testing.T, parent context.Context, options workflow.WorkerOptions) (context.CancelFunc, <-chan struct{}) {
	t.Helper()
	worker, err := workflow.NewWorker(options)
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
