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

	"github.com/vsinghania/el-capitan/sdk/go"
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
	worker, err := elcapitan.NewWorker(elcapitan.WorkerOptions{
		ServiceURL: serviceURL,
		BrokerURL:  os.Getenv("BROKER_URL"),
		WorkerID:   os.Getenv("WORKER_ID"),
		APIKey:     os.Getenv("WORKFLOW_API_KEY"),
		Handlers:   []elcapitan.TaskHandler{sumHandler{}, sumV2Handler{}},
	})
	if err != nil {
		return err
	}
	return worker.Run(ctx)
}

type sumHandler struct{}

func (sumHandler) Metadata() elcapitan.HandlerMetadata {
	return elcapitan.HandlerMetadata{Definition: elcapitan.DefinitionReference{Name: "demo.sum", Version: 1}}
}

func (sumHandler) Execute(ctx context.Context, task elcapitan.Task) (elcapitan.HandlerResult, error) {
	var sumInput struct {
		Numbers []json.RawMessage `json:"numbers"`
	}
	if err := json.Unmarshal(task.Input, &sumInput); err != nil {
		return elcapitan.HandlerResult{}, elcapitan.Permanent(errors.New("expected an object containing numbers"))
	}
	return sumNumbers(ctx, sumInput.Numbers)
}

// sumV2Handler serves the second version of the same contract.
type sumV2Handler struct{}

func (sumV2Handler) Metadata() elcapitan.HandlerMetadata {
	return elcapitan.HandlerMetadata{Definition: elcapitan.DefinitionReference{Name: "demo.sum", Version: 2}}
}

func (sumV2Handler) Execute(ctx context.Context, task elcapitan.Task) (elcapitan.HandlerResult, error) {
	var input struct {
		Values []json.RawMessage `json:"values"`
	}
	if err := json.Unmarshal(task.Input, &input); err != nil {
		return elcapitan.HandlerResult{}, elcapitan.Permanent(errors.New("expected an object containing values"))
	}
	return sumNumbers(ctx, input.Values)
}

func sumNumbers(ctx context.Context, numbers []json.RawMessage) (elcapitan.HandlerResult, error) {
	if numbers == nil || len(numbers) > 1000 {
		return elcapitan.HandlerResult{}, elcapitan.Permanent(errors.New("expected an array of up to 1000 integers"))
	}
	var total big.Int
	for _, numberJSON := range numbers {
		if err := ctx.Err(); err != nil {
			return elcapitan.HandlerResult{}, err
		}
		if len(numberJSON) == 0 || (numberJSON[0] != '-' && (numberJSON[0] < '0' || numberJSON[0] > '9')) {
			return elcapitan.HandlerResult{}, elcapitan.Permanent(errors.New("expected a signed 64-bit integer"))
		}

		// JSON Schema treats values like 1.0 and 1e2 as integers. Parse
		// them exactly so the sum never rounds through a floating point value.
		var number big.Rat
		if _, valid := number.SetString(string(numberJSON)); !valid || !number.IsInt() || !number.Num().IsInt64() {
			return elcapitan.HandlerResult{}, elcapitan.Permanent(errors.New("expected a signed 64-bit integer"))
		}
		total.Add(&total, number.Num())
	}
	if !total.IsInt64() {
		return elcapitan.HandlerResult{}, elcapitan.Permanent(errors.New("sum exceeded the signed 64-bit range"))
	}
	output, err := json.Marshal(struct {
		Sum int64 `json:"sum"`
	}{Sum: total.Int64()})
	if err != nil {
		return elcapitan.HandlerResult{}, err
	}
	return elcapitan.Success(output), nil
}
