//go:build integration

package main

import (
	"os"
	"testing"

	"github.com/vsinghania/workflow-engine/internal/integrationtest"
	"github.com/vsinghania/workflow-engine/worker-sdk/go"
)

func startWorkerProcess(t *testing.T, fixture lifecycleHTTPFixture, workerID, mode string) (*integrationtest.WorkerProcess, workflow.Task) {
	t.Helper()
	return integrationtest.StartWorkerProcess(t, fixture.ctx, integrationtest.WorkerProcessOptions{
		Endpoint: fixture.endpoint, APIKey: fixture.actor.key, BrokerURL: os.Getenv("TEST_BROKER_URL"),
		TaskName: fixture.taskName, WorkerID: workerID, Mode: mode,
	})
}

func TestPhaseFourWorkerProcess(t *testing.T) {
	integrationtest.RunWorkerProcess(t)
}
