package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/vsinghania/el-capitan/sdk/go"
)

type echoHandler struct {
	definition         elcapitan.DefinitionReference
	releaseIndependent <-chan struct{}
}

func (handler echoHandler) Metadata() elcapitan.HandlerMetadata {
	return elcapitan.HandlerMetadata{Definition: handler.definition}
}

func (handler echoHandler) Execute(ctx context.Context, item elcapitan.Task) (elcapitan.HandlerResult, error) {
	var input struct {
		Value string `json:"value"`
	}
	if err := json.Unmarshal(item.Input, &input); err != nil {
		return elcapitan.HandlerResult{}, elcapitan.Permanent(err)
	}
	switch input.Value {
	case "reject":
		return elcapitan.HandlerResult{}, elcapitan.Permanent(errors.New("example branch rejected"))
	case "finish-independent":
		// The example releases E after inspecting the failed branch.
		select {
		case <-ctx.Done():
			return elcapitan.HandlerResult{}, ctx.Err()
		case <-handler.releaseIndependent:
		}
	case "clarify":
		return clarify(item)
	}
	return elcapitan.Success(item.Input), nil
}

func clarify(item elcapitan.Task) (elcapitan.HandlerResult, error) {
	if item.PendingResume == nil {
		return elcapitan.Suspend(elcapitan.Suspension{
			Checkpoint: json.RawMessage(`{"stage":"waiting_for_choice"}`),
			Request:    json.RawMessage(`{"question":"Which implementation should run?"}`),
		}), nil
	}
	var checkpoint struct {
		Stage string `json:"stage"`
	}
	if err := json.Unmarshal(item.CheckpointState, &checkpoint); err != nil || checkpoint.Stage != "waiting_for_choice" {
		return elcapitan.HandlerResult{}, elcapitan.Permanent(errors.New("missing clarification checkpoint"))
	}
	var answer struct {
		Choice string `json:"choice"`
	}
	if err := json.Unmarshal(item.PendingResume.Input, &answer); err != nil || answer.Choice == "" {
		return elcapitan.HandlerResult{}, elcapitan.Permanent(errors.New("missing implementation choice"))
	}
	output, err := json.Marshal(map[string]string{"value": answer.Choice})
	if err != nil {
		return elcapitan.HandlerResult{}, err
	}
	return elcapitan.Success(output), nil
}

func demonstrate(ctx context.Context, client *elcapitan.Client, definition elcapitan.WorkflowDefinitionVersionSummary,
	ref elcapitan.DefinitionReference, releaseIndependent chan<- struct{},
) error {
	key := "example-" + rand.Text()
	submission := elcapitan.SubmitWorkflowRequest{
		IdempotencyKey: key + "-registered", Input: json.RawMessage(`{"value":"demo"}`),
		Definition: &elcapitan.WorkflowDefinitionReference{Name: definition.Name, Version: definition.Version},
	}
	registered, err := submit(ctx, client, submission)
	if err != nil {
		return err
	}
	finished, err := waitForRun(ctx, client, registered, elcapitan.WorkflowRunSucceeded)
	if err != nil {
		return err
	}
	if string(finished.Result) != `{"other":"demo","value":"demo"}` {
		return fmt.Errorf("unexpected fan-in result %s", finished.Result)
	}
	replay, created, err := client.SubmitWorkflow(ctx, submission)
	if err != nil {
		return err
	}
	if created || replay.ID != registered || replay.Status != elcapitan.WorkflowRunSucceeded {
		return errors.New("workflow replay did not preserve the completed run")
	}
	fmt.Printf("Registered fan-out/fan-in run %s succeeded with %s\n", registered, finished.Result)

	if err := demonstrateBranchFailure(ctx, client, key, ref, releaseIndependent); err != nil {
		return err
	}
	return demonstrateClarification(ctx, client, key, ref)
}

func demonstrateBranchFailure(ctx context.Context, client *elcapitan.Client, key string, ref elcapitan.DefinitionReference,
	releaseIndependent chan<- struct{},
) error {
	runID, err := submit(ctx, client, elcapitan.SubmitWorkflowRequest{
		IdempotencyKey: key + "-failure", Input: json.RawMessage("null"),
		InlineDefinition: &elcapitan.InlineWorkflowDefinition{
			Nodes: []elcapitan.WorkflowNode{
				node(ref, "a", `{"value":"start"}`),
				node(ref, "b", `{"value":"reject"}`, "a"),
				node(ref, "c", `{"value":"continue"}`, "a"),
				node(ref, "d", `{"value":"unreachable"}`, "b"),
				node(ref, "e", `{"value":"finish-independent"}`, "c"),
			},
			Output: json.RawMessage("null"),
		},
	})
	if err != nil {
		return err
	}
	skipped, err := waitForTask(ctx, client, runID, "d", elcapitan.TaskStatusSkipped)
	if err != nil {
		return err
	}
	if skipped.AttemptCount != 0 || skipped.ErrorCode != "dependency_failed" {
		return fmt.Errorf("unexpected skipped task %s", skipped.ID)
	}
	if _, err := waitForTask(ctx, client, runID, "e", elcapitan.TaskStatusRunning); err != nil {
		return err
	}
	if err := requireRunning(ctx, client, runID); err != nil {
		return err
	}
	close(releaseIndependent)
	finished, err := waitForRun(ctx, client, runID, elcapitan.WorkflowRunFailed)
	if err != nil {
		return err
	}
	if finished.ErrorCode != "task_failed" {
		return fmt.Errorf("unexpected workflow error %q", finished.ErrorCode)
	}
	if _, err := waitForTask(ctx, client, runID, "e", elcapitan.TaskStatusSucceeded); err != nil {
		return err
	}
	fmt.Printf("Anonymous run %s skipped d, finished independent task e, and became failed\n", runID)
	return nil
}

func demonstrateClarification(ctx context.Context, client *elcapitan.Client, key string, ref elcapitan.DefinitionReference) error {
	runID, err := submit(ctx, client, elcapitan.SubmitWorkflowRequest{
		IdempotencyKey: key + "-clarification", Input: json.RawMessage("null"),
		InlineDefinition: &elcapitan.InlineWorkflowDefinition{
			OutputSchema: valueSchema,
			Nodes: []elcapitan.WorkflowNode{
				node(ref, "analyze", `{"value":"analyzed"}`),
				node(ref, "clarification", `{"value":"clarify"}`, "analyze"),
				node(ref, "implement", `{"$ref":{"source":"node_output","node":"clarification","pointer":""}}`, "clarification"),
			},
			Output: json.RawMessage(`{"$ref":{"source":"node_output","node":"implement","pointer":""}}`),
		},
	})
	if err != nil {
		return err
	}
	waiting, err := waitForTask(ctx, client, runID, "clarification", elcapitan.TaskStatusSuspended)
	if err != nil {
		return err
	}
	implementation, err := client.GetWorkflowNode(ctx, runID, "implement")
	if err != nil {
		return err
	}
	if implementation.Status != elcapitan.TaskStatusBlocked || waiting.ActiveSuspension == nil || waiting.CheckpointRevision == 0 {
		return errors.New("clarification did not persist its checkpoint with implementation blocked")
	}
	if err := requireRunning(ctx, client, runID); err != nil {
		return err
	}
	_, err = client.ResumeTask(ctx, waiting.ID, waiting.ActiveSuspension.ID, elcapitan.ResumeTaskRequest{
		IdempotencyKey: "choose-implementation", Input: json.RawMessage(`{"choice":"approved","notes":["sample",null]}`),
	})
	if err != nil {
		return err
	}
	finished, err := waitForRun(ctx, client, runID, elcapitan.WorkflowRunSucceeded)
	if err != nil {
		return err
	}
	if string(finished.Result) != `{"value":"approved"}` {
		return fmt.Errorf("unexpected resumed workflow output %s", finished.Result)
	}
	fmt.Printf("Anonymous run %s resumed clarification and finished implementation with %s\n", runID, finished.Result)
	return nil
}

func submit(ctx context.Context, client *elcapitan.Client, request elcapitan.SubmitWorkflowRequest) (string, error) {
	run, created, err := client.SubmitWorkflow(ctx, request)
	if err == nil && !created {
		err = errors.New("expected a new workflow run")
	}
	return run.ID, err
}

func requireRunning(ctx context.Context, client *elcapitan.Client, runID string) error {
	run, err := client.GetWorkflowRun(ctx, runID)
	if err == nil && run.Status != elcapitan.WorkflowRunRunning {
		err = fmt.Errorf("run %s became %s before its remaining work finished", runID, run.Status)
	}
	return err
}

func waitForRun(ctx context.Context, client *elcapitan.Client, runID string, status elcapitan.WorkflowRunStatus) (elcapitan.WorkflowRun, error) {
	var run elcapitan.WorkflowRun
	err := waitFor(ctx, func() (bool, error) {
		var err error
		run, err = client.GetWorkflowRun(ctx, runID)
		if err != nil || run.Status == elcapitan.WorkflowRunRunning {
			return false, err
		}
		if run.Status != status || run.FinishedAt == nil {
			return false, fmt.Errorf("run %s finished as %s with error %q", runID, run.Status, run.ErrorCode)
		}
		return true, nil
	})
	return run, err
}

func waitForTask(ctx context.Context, client *elcapitan.Client, runID, key, status string) (elcapitan.TaskExecution, error) {
	var item elcapitan.TaskExecution
	err := waitFor(ctx, func() (bool, error) {
		node, err := client.GetWorkflowNode(ctx, runID, key)
		if err != nil {
			return false, err
		}
		item, err = client.GetTask(ctx, node.TaskID)
		if err != nil || item.Status == status {
			return err == nil, err
		}
		switch item.Status {
		case elcapitan.TaskStatusFailed, elcapitan.TaskStatusSkipped, elcapitan.TaskStatusSucceeded:
			return false, fmt.Errorf("node %s finished as %s while waiting for %s", key, item.Status, status)
		}
		return false, nil
	})
	return item, err
}

func waitFor(ctx context.Context, check func() (bool, error)) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if done, err := check(); done || err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
