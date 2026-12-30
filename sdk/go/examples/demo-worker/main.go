// Run the Go handlers for the El Capitan development demo.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/vsinghania/el-capitan/sdk/go"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	worker, err := elcapitan.NewWorker(elcapitan.WorkerOptions{
		ServiceURL: os.Getenv("WORKFLOW_SERVICE_URL"),
		APIKey:     os.Getenv("WORKFLOW_API_KEY"),
		BrokerURL:  os.Getenv("BROKER_URL"),
		WorkerID:   "demo-go",
		Handlers:   []elcapitan.TaskHandler{validateHandler{}, processHandler{}, aggregateHandler{}},
	})
	if err != nil {
		log.Fatal("configure demo worker: ", err)
	}
	if err := worker.Run(ctx); err != nil {
		log.Fatal("run demo worker: ", err)
	}
}

func demoMetadata(name string) elcapitan.HandlerMetadata {
	return elcapitan.HandlerMetadata{
		Definition: elcapitan.DefinitionReference{Scope: elcapitan.TenantScope, Name: name, Version: 1},
	}
}

type validateHandler struct{}

func (validateHandler) Metadata() elcapitan.HandlerMetadata {
	return demoMetadata("demo.validate")
}

func (validateHandler) Execute(_ context.Context, task elcapitan.Task) (elcapitan.HandlerResult, error) {
	var input struct {
		Value string `json:"value"`
	}
	if err := json.Unmarshal(task.Input, &input); err != nil || strings.TrimSpace(input.Value) == "" {
		return elcapitan.HandlerResult{}, elcapitan.Permanent(errors.New("value must be non-empty text"))
	}
	return elcapitan.Success(task.Input), nil
}

type processHandler struct{}

func (processHandler) Metadata() elcapitan.HandlerMetadata {
	return demoMetadata("demo.process")
}

func (processHandler) Execute(_ context.Context, task elcapitan.Task) (elcapitan.HandlerResult, error) {
	var input struct {
		Value string `json:"value"`
	}
	if err := json.Unmarshal(task.Input, &input); err != nil {
		return elcapitan.HandlerResult{}, elcapitan.Permanent(err)
	}
	output, err := json.Marshal(map[string]string{"processed": strings.ToUpper(input.Value)})
	if err != nil {
		return elcapitan.HandlerResult{}, err
	}
	return elcapitan.Success(output), nil
}

type aggregateHandler struct{}

func (aggregateHandler) Metadata() elcapitan.HandlerMetadata {
	return demoMetadata("demo.aggregate")
}

func (aggregateHandler) Execute(_ context.Context, task elcapitan.Task) (elcapitan.HandlerResult, error) {
	return elcapitan.Success(task.Input), nil
}
