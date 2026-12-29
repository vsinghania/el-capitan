// The SHA-256 worker executes the pinned global standard-library contract.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/vsinghania/el-capitan/sdk/go"
	"github.com/vsinghania/el-capitan/sdk/go/stdlib"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	reference, registration := stdlib.SHA256Registration()
	endpoint := os.Getenv("WORKFLOW_SERVICE_URL")
	if endpoint == "" {
		endpoint = "http://127.0.0.1:8080"
	}
	worker, err := workflow.NewWorker(workflow.WorkerOptions{
		ServiceURL:         endpoint,
		APIKey:             os.Getenv("WORKFLOW_API_KEY"),
		InsecureHTTPOrigin: os.Getenv("WORKFLOW_INSECURE_HTTP_ORIGIN"),
		BrokerURL:          os.Getenv("BROKER_URL"),
		WorkerID:           os.Getenv("WORKER_ID"),
		Handlers:           map[workflow.DefinitionReference]workflow.HandlerRegistration{reference: registration},
	})
	if err == nil {
		err = worker.Run(ctx)
	}
	if err != nil {
		slog.Error("SHA-256 worker exited", "error", err)
		os.Exit(1)
	}
}
