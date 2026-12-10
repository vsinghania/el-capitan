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

	"github.com/vsinghania/workflow-engine/worker-sdk/go"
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
		APIKey:     os.Getenv("WORKFLOW_API_KEY"),
		Handlers: map[workflow.DefinitionReference]workflow.HandlerRegistration{
			{Name: "demo.sum", Version: 1}: {Handler: sum},
			{Name: "demo.sum", Version: 2}: {Handler: sumV2},
		},
	})
	if err != nil {
		return err
	}
	return worker.Run(ctx)
}

func sum(ctx context.Context, task workflow.Task) (workflow.HandlerResult, error) {
	var sumInput struct {
		Numbers []json.RawMessage `json:"numbers"`
	}
	if err := json.Unmarshal(task.Input, &sumInput); err != nil {
		return workflow.HandlerResult{}, workflow.Permanent(errors.New("expected an object containing numbers"))
	}
	return sumNumbers(ctx, sumInput.Numbers)
}

func sumV2(ctx context.Context, task workflow.Task) (workflow.HandlerResult, error) {
	var input struct {
		Values []json.RawMessage `json:"values"`
	}
	if err := json.Unmarshal(task.Input, &input); err != nil {
		return workflow.HandlerResult{}, workflow.Permanent(errors.New("expected an object containing values"))
	}
	return sumNumbers(ctx, input.Values)
}

func sumNumbers(ctx context.Context, numbers []json.RawMessage) (workflow.HandlerResult, error) {
	if numbers == nil || len(numbers) > 1000 {
		return workflow.HandlerResult{}, workflow.Permanent(errors.New("expected an array of up to 1000 integers"))
	}
	var total big.Int
	for _, numberJSON := range numbers {
		if err := ctx.Err(); err != nil {
			return workflow.HandlerResult{}, err
		}
		if len(numberJSON) == 0 || (numberJSON[0] != '-' && (numberJSON[0] < '0' || numberJSON[0] > '9')) {
			return workflow.HandlerResult{}, workflow.Permanent(errors.New("expected a signed 64-bit integer"))
		}

		// JSON Schema treats values like 1.0 and 1e2 as integers. Parse
		// them exactly so the sum never rounds through a floating point value.
		var number big.Rat
		if _, valid := number.SetString(string(numberJSON)); !valid || !number.IsInt() || !number.Num().IsInt64() {
			return workflow.HandlerResult{}, workflow.Permanent(errors.New("expected a signed 64-bit integer"))
		}
		total.Add(&total, number.Num())
	}
	if !total.IsInt64() {
		return workflow.HandlerResult{}, workflow.Permanent(errors.New("sum exceeded the signed 64-bit range"))
	}
	output, err := json.Marshal(struct {
		Sum int64 `json:"sum"`
	}{Sum: total.Int64()})
	if err != nil {
		return workflow.HandlerResult{}, err
	}
	return workflow.Success(output), nil
}
