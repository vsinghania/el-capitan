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

	"github.com/vsinghania/el-capitan/sdk/go"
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
	client, err := elcapitan.NewClient(elcapitan.ClientOptions{Endpoint: endpoint, APIKey: key})
	if err != nil {
		return err
	}

	name := fmt.Sprintf("demo.plan-%d", time.Now().UnixNano())
	version, _, err := client.RegisterTaskDefinition(ctx, elcapitan.RegisterTaskDefinitionRequest{
		IdempotencyKey: name, Name: name, InputSchema: json.RawMessage(`{"type":"object"}`),
		OutputSchema:     json.RawMessage(`{"type":"object","required":["database","multi_region"]}`),
		CheckpointSchema: json.RawMessage(`{"type":"object","required":["stage"]}`),
		Suspension:       &elcapitan.SuspensionSchemas{RequestSchema: json.RawMessage(`{"type":"object","required":["question"]}`)},
	})
	if err != nil {
		return err
	}
	reference := elcapitan.DefinitionReference{Name: version.Name, Version: version.Version}
	accepted, _, err := client.SubmitTask(ctx, elcapitan.SubmitTaskRequest{
		IdempotencyKey: name, Definition: reference, Input: json.RawMessage(`{"repository":"example"}`),
	})
	if err != nil {
		return err
	}
	options := elcapitan.WorkerOptions{
		ServiceURL: endpoint, APIKey: key, BrokerURL: os.Getenv("BROKER_URL"),
		Handlers: []elcapitan.TaskHandler{planHandler{definition: reference}},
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
	_, err = client.ResumeTask(ctx, accepted.ID, history.ID, elcapitan.ResumeTaskRequest{
		IdempotencyKey: "region-choice", Input: json.RawMessage(`"invalid"`),
	})
	var apiError *elcapitan.APIError
	if !errors.As(err, &apiError) || apiError.Code != "invalid_resume_input" {
		return fmt.Errorf("expected invalid resume input to be rejected, got %v", err)
	}
	if _, err := client.ResumeTask(ctx, accepted.ID, history.ID, elcapitan.ResumeTaskRequest{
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
	if _, err := client.ResumeTask(ctx, accepted.ID, second.ActiveSuspension.ID, elcapitan.ResumeTaskRequest{
		IdempotencyKey: "database-choice", Input: json.RawMessage(`"postgresql"`),
	}); err != nil {
		return err
	}

	options.WorkerID = "planning-final"
	finished, err := runUntil(ctx, client, accepted.ID, options, "succeeded")
	if err != nil {
		return err
	}
	attempts, err := client.ListTaskAttempts(ctx, accepted.ID, elcapitan.ListTaskAttemptsOptions{})
	if err != nil {
		return err
	}
	for _, attempt := range attempts.Items {
		fmt.Printf("Task %s attempt %d ran on %s and ended %s\n", accepted.ID, attempt.Number, attempt.WorkerID, attempt.Status)
	}
	fmt.Printf("Task %s result: %s\n", finished.ID, finished.Result)
	return nil
}

type planHandler struct {
	definition elcapitan.DefinitionReference
}

func (handler planHandler) Metadata() elcapitan.HandlerMetadata {
	return elcapitan.HandlerMetadata{Definition: handler.definition}
}

func (planHandler) Execute(ctx context.Context, task elcapitan.Task) (elcapitan.HandlerResult, error) {
	var state plan
	if len(task.CheckpointState) > 0 {
		if err := json.Unmarshal(task.CheckpointState, &state); err != nil {
			return elcapitan.HandlerResult{}, elcapitan.Permanent(err)
		}
	}
	if state.Stage == "" {
		state.Stage = "prepared"
		if err := savePlan(ctx, task, state, false); err != nil {
			return elcapitan.HandlerResult{}, err
		}
	}
	if state.Stage == "waiting_region" {
		if err := applyInput(task, &state.MultiRegion); err != nil {
			return elcapitan.HandlerResult{}, err
		}
		state.Stage = "region_chosen"
		if err := savePlan(ctx, task, state, true); err != nil {
			return elcapitan.HandlerResult{}, err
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
			return elcapitan.HandlerResult{}, err
		}
		state.Stage = "finished"
		if err := savePlan(ctx, task, state, true); err != nil {
			return elcapitan.HandlerResult{}, err
		}
	case "finished":
	default:
		return elcapitan.HandlerResult{}, elcapitan.Permanent(errors.New("unknown planning stage"))
	}
	output, err := json.Marshal(state)
	if err != nil {
		return elcapitan.HandlerResult{}, err
	}
	return elcapitan.Success(output), nil
}

func applyInput(task elcapitan.Task, target any) error {
	if task.PendingResume == nil {
		return elcapitan.Permanent(errors.New("planning stage requires resume input"))
	}
	if err := json.Unmarshal(task.PendingResume.Input, target); err != nil {
		return elcapitan.Permanent(err)
	}
	return nil
}

func savePlan(ctx context.Context, task elcapitan.Task, state plan, acknowledge bool) error {
	checkpoint, err := json.Marshal(state)
	if err != nil {
		return err
	}
	return task.Checkpoint(ctx, elcapitan.CheckpointRequest{State: checkpoint, ConsumeResumeInput: acknowledge})
}

func ask(state plan, question string, schema string) (elcapitan.HandlerResult, error) {
	checkpoint, err := json.Marshal(state)
	if err != nil {
		return elcapitan.HandlerResult{}, err
	}
	request, err := json.Marshal(struct {
		Question string `json:"question"`
	}{Question: question})
	if err != nil {
		return elcapitan.HandlerResult{}, err
	}
	return elcapitan.Suspend(elcapitan.Suspension{Checkpoint: checkpoint, Request: request, ResumeInputSchema: json.RawMessage(schema)}), nil
}

func runUntil(ctx context.Context, client *elcapitan.Client, taskID string, options elcapitan.WorkerOptions, want string) (elcapitan.TaskExecution, error) {
	worker, err := elcapitan.NewWorker(options)
	if err != nil {
		return elcapitan.TaskExecution{}, err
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
			return elcapitan.TaskExecution{}, fmt.Errorf("worker exited before task reached %s: %v", want, err)
		case <-ctx.Done():
			stop()
			return elcapitan.TaskExecution{}, errors.Join(ctx.Err(), <-done)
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
