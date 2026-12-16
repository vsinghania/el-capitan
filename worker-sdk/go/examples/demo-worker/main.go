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

	workflow "github.com/vsinghania/workflow-engine/worker-sdk/go"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	worker, err := workflow.NewWorker(workflow.WorkerOptions{
		ServiceURL: os.Getenv("WORKFLOW_SERVICE_URL"),
		APIKey:     os.Getenv("WORKFLOW_API_KEY"),
		BrokerURL:  os.Getenv("BROKER_URL"),
		WorkerID:   "demo-go",
		Handlers: map[workflow.DefinitionReference]workflow.HandlerRegistration{
			demoDefinition("demo.validate"):  {Handler: validate},
			demoDefinition("demo.process"):   {Handler: process},
			demoDefinition("demo.aggregate"): {Handler: aggregate},
		},
	})
	if err != nil {
		log.Fatal("configure demo worker: ", err)
	}
	if err := worker.Run(ctx); err != nil {
		log.Fatal("run demo worker: ", err)
	}
}

func demoDefinition(name string) workflow.DefinitionReference {
	return workflow.DefinitionReference{Scope: workflow.TenantScope, Name: name, Version: 1}
}

func validate(_ context.Context, task workflow.Task) (workflow.HandlerResult, error) {
	var input struct {
		Value string `json:"value"`
	}
	if err := json.Unmarshal(task.Input, &input); err != nil || strings.TrimSpace(input.Value) == "" {
		return workflow.HandlerResult{}, workflow.Permanent(errors.New("value must be non-empty text"))
	}
	return workflow.Success(task.Input), nil
}

func process(_ context.Context, task workflow.Task) (workflow.HandlerResult, error) {
	var input struct {
		Value string `json:"value"`
	}
	if err := json.Unmarshal(task.Input, &input); err != nil {
		return workflow.HandlerResult{}, workflow.Permanent(err)
	}
	output, err := json.Marshal(map[string]string{"processed": strings.ToUpper(input.Value)})
	if err != nil {
		return workflow.HandlerResult{}, err
	}
	return workflow.Success(output), nil
}

func aggregate(_ context.Context, task workflow.Task) (workflow.HandlerResult, error) {
	return workflow.Success(task.Input), nil
}
