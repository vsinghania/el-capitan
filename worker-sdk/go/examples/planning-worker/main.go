// The planning worker demonstrates two external interactions on one task.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	workflow "github.com/vsinghania/workflow-engine/worker-sdk/go"
)

type plan struct {
	Stage       string `json:"stage"`
	MultiRegion bool   `json:"multi_region"`
	Database    string `json:"database,omitempty"`
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	endpoint := os.Getenv("WORKFLOW_SERVICE_URL")
	if endpoint == "" {
		endpoint = "http://127.0.0.1:8080"
	}
	key := os.Getenv("WORKFLOW_API_KEY")
	client, err := workflow.NewClient(workflow.ClientOptions{Endpoint: endpoint, APIKey: key})
	if err != nil {
		return err
	}

	name := fmt.Sprintf("demo.plan-%d", time.Now().UnixNano())
	version, _, err := client.RegisterTaskDefinition(ctx, workflow.RegisterTaskDefinitionRequest{
		IdempotencyKey: name, Name: name, InputSchema: json.RawMessage(`{"type":"object"}`),
		OutputSchema:     json.RawMessage(`{"type":"object","required":["database","multi_region"]}`),
		CheckpointSchema: json.RawMessage(`{"type":"object","required":["stage"]}`),
		Suspension:       &workflow.SuspensionSchemas{RequestSchema: json.RawMessage(`{"type":"object","required":["question"]}`)},
	})
	if err != nil {
		return err
	}
	reference := workflow.DefinitionReference{Name: version.Name, Version: version.Version}
	accepted, _, err := client.SubmitTask(ctx, workflow.SubmitTaskRequest{
		IdempotencyKey: name, Definition: reference, Input: json.RawMessage(`{"repository":"example"}`),
	})
	if err != nil {
		return err
	}
	options := workflow.WorkerOptions{
		ServiceURL: endpoint, APIKey: key, BrokerURL: os.Getenv("BROKER_URL"),
		Handlers: map[workflow.DefinitionReference]workflow.HandlerRegistration{reference: {Handler: planHandler}},
	}

	options.WorkerID = "planning-initial"
	first, err := runUntil(ctx, client, accepted.ID, options, "suspended")
	if err != nil {
		return err
	}
	history, err := client.GetTaskSuspension(ctx, accepted.ID, first.ActiveSuspension.ID)
	if err != nil {
		return err
	}
	fmt.Printf("Task %s first interaction %s: %s\n", accepted.ID, history.ID, history.Request)
	_, err = client.ResumeTask(ctx, accepted.ID, history.ID, workflow.ResumeTaskRequest{
		IdempotencyKey: "region-choice", Input: json.RawMessage(`"invalid"`),
	})
	var apiError *workflow.APIError
	if !errors.As(err, &apiError) || apiError.Code != "invalid_resume_input" {
		return fmt.Errorf("expected invalid resume input to be rejected, got %v", err)
	}
	if _, err := client.ResumeTask(ctx, accepted.ID, history.ID, workflow.ResumeTaskRequest{
		IdempotencyKey: "region-choice", Input: json.RawMessage("true"),
	}); err != nil {
		return err
	}

	options.WorkerID = "planning-replacement"
	second, err := runUntil(ctx, client, accepted.ID, options, "suspended")
	if err != nil {
		return err
	}
	history, err = client.GetTaskSuspension(ctx, accepted.ID, first.ActiveSuspension.ID)
	if err != nil {
		return err
	}
	if history.ResumeInputAcknowledgedAt == nil || first.ActiveSuspension.ID == second.ActiveSuspension.ID {
		return errors.New("expected the first interaction to be acknowledged before the second")
	}
	fmt.Printf("Task %s second interaction %s: %s\n", accepted.ID, second.ActiveSuspension.ID, second.ActiveSuspension.Request)
	if _, err := client.ResumeTask(ctx, accepted.ID, second.ActiveSuspension.ID, workflow.ResumeTaskRequest{
		IdempotencyKey: "database-choice", Input: json.RawMessage(`"postgresql"`),
	}); err != nil {
		return err
	}

	options.WorkerID = "planning-final"
	finished, err := runUntil(ctx, client, accepted.ID, options, "succeeded")
	if err != nil {
		return err
	}
	attempts, err := client.ListTaskAttempts(ctx, accepted.ID, workflow.ListTaskAttemptsOptions{})
	if err != nil {
		return err
	}
	for _, attempt := range attempts.Items {
		fmt.Printf("Task %s attempt %d ran on %s and ended %s\n", accepted.ID, attempt.Number, attempt.WorkerID, attempt.Status)
	}
	fmt.Printf("Task %s result: %s\n", finished.ID, finished.Result)
	return nil
}

func planHandler(ctx context.Context, task workflow.Task) (workflow.HandlerResult, error) {
	var state plan
	if len(task.CheckpointState) > 0 {
		if err := json.Unmarshal(task.CheckpointState, &state); err != nil {
			return workflow.HandlerResult{}, workflow.Permanent(err)
		}
	}
	if state.Stage == "" {
		state.Stage = "prepared"
		if err := savePlan(ctx, task, state, false); err != nil {
			return workflow.HandlerResult{}, err
		}
	}
	if state.Stage == "waiting_region" {
		if err := applyInput(task, &state.MultiRegion); err != nil {
			return workflow.HandlerResult{}, err
		}
		state.Stage = "region_chosen"
		if err := savePlan(ctx, task, state, true); err != nil {
			return workflow.HandlerResult{}, err
		}
	}
	switch state.Stage {
	case "prepared":
		state.Stage = "waiting_region"
		return ask(state, "Should the plan support multiple regions?", `{"type":"boolean"}`)
	case "region_chosen":
		state.Stage = "waiting_database"
		return ask(state, "Which database should the plan use?", `{"enum":["postgresql","sqlite"]}`)
	case "waiting_database":
		if err := applyInput(task, &state.Database); err != nil {
			return workflow.HandlerResult{}, err
		}
		state.Stage = "finished"
		if err := savePlan(ctx, task, state, true); err != nil {
			return workflow.HandlerResult{}, err
		}
	case "finished":
	default:
		return workflow.HandlerResult{}, workflow.Permanent(errors.New("unknown planning stage"))
	}
	output, err := json.Marshal(state)
	if err != nil {
		return workflow.HandlerResult{}, err
	}
	return workflow.Success(output), nil
}

func applyInput(task workflow.Task, target any) error {
	if task.PendingResume == nil {
		return workflow.Permanent(errors.New("planning stage requires resume input"))
	}
	if err := json.Unmarshal(task.PendingResume.Input, target); err != nil {
		return workflow.Permanent(err)
	}
	return nil
}

func savePlan(ctx context.Context, task workflow.Task, state plan, acknowledge bool) error {
	checkpoint, err := json.Marshal(state)
	if err != nil {
		return err
	}
	return task.Checkpoint(ctx, workflow.CheckpointRequest{State: checkpoint, ConsumeResumeInput: acknowledge})
}

func ask(state plan, question string, schema string) (workflow.HandlerResult, error) {
	checkpoint, err := json.Marshal(state)
	if err != nil {
		return workflow.HandlerResult{}, err
	}
	request, err := json.Marshal(struct {
		Question string `json:"question"`
	}{Question: question})
	if err != nil {
		return workflow.HandlerResult{}, err
	}
	return workflow.Suspend(workflow.Suspension{Checkpoint: checkpoint, Request: request, ResumeInputSchema: json.RawMessage(schema)}), nil
}

func runUntil(ctx context.Context, client *workflow.Client, taskID string, options workflow.WorkerOptions, want string) (workflow.TaskExecution, error) {
	worker, err := workflow.NewWorker(options)
	if err != nil {
		return workflow.TaskExecution{}, err
	}
	workerCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- worker.Run(workerCtx) }()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case err := <-done:
			stop()
			return workflow.TaskExecution{}, fmt.Errorf("worker exited before task reached %s: %v", want, err)
		case <-ctx.Done():
			stop()
			return workflow.TaskExecution{}, errors.Join(ctx.Err(), <-done)
		case <-ticker.C:
			task, err := client.GetTask(ctx, taskID)
			if err != nil || task.Status == want || task.Status == "failed" {
				stop()
				err = errors.Join(err, <-done)
				if task.Status == "failed" {
					err = errors.Join(err, fmt.Errorf("task failed: %s", task.ErrorCode))
				}
				return task, err
			}
		}
	}
}
