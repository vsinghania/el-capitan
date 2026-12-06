// The sum worker demonstrates an independent consumer of the public SDK.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math/big"
	"os"
	"os/signal"
	"syscall"

	"github.com/vsinghania/workflow-engine"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx)
	stop()
	if err != nil {
		slog.Error("sum worker exited", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	serviceURL := os.Getenv("WORKFLOW_SERVICE_URL")
	if serviceURL == "" {
		serviceURL = "http://127.0.0.1:8080"
	}
	worker, err := workflow.NewWorker(workflow.WorkerOptions{
		ServiceURL: serviceURL,
		BrokerURL:  os.Getenv("BROKER_URL"),
		WorkerID:   os.Getenv("WORKER_ID"),
		Handlers: map[string]workflow.Handler{
			"demo.sum.v1": sum,
		},
	})
	if err != nil {
		return err
	}
	return worker.Run(ctx)
}

func sum(ctx context.Context, task workflow.Task) (json.RawMessage, error) {
	var input struct {
		Numbers []json.RawMessage `json:"numbers"`
	}
	if err := json.Unmarshal(task.Input, &input); err != nil || input.Numbers == nil || len(input.Numbers) > 1000 {
		return nil, errors.New("expected an array of up to 1000 integers")
	}
	var total big.Int
	for _, raw := range input.Numbers {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(raw) == 0 || (raw[0] != '-' && (raw[0] < '0' || raw[0] > '9')) {
			return nil, errors.New("expected a signed 64-bit integer")
		}

		// JSON Schema treats values like 1.0 and 1e2 as integers. Parse
		// them exactly so the sum never rounds through a floating point value.
		var number big.Rat
		if _, valid := number.SetString(string(raw)); !valid || !number.IsInt() || !number.Num().IsInt64() {
			return nil, errors.New("expected a signed 64-bit integer")
		}
		total.Add(&total, number.Num())
	}
	if !total.IsInt64() {
		return nil, errors.New("sum exceeded the signed 64-bit range")
	}
	return json.Marshal(struct {
		Sum int64 `json:"sum"`
	}{Sum: total.Int64()})
}
