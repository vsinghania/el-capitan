//go:build integration && reliability

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/internal/execution"
	"github.com/vsinghania/workflow-engine/internal/integrationtest"
	"github.com/vsinghania/workflow-engine/internal/task"
	"github.com/vsinghania/workflow-engine/internal/workerwire"
	workflow "github.com/vsinghania/workflow-engine/worker-sdk/go"
)

func TestReliabilitySDKPayloadLimitsAcrossExecutionAndInspection(t *testing.T) {
	const pageSize = 10
	binary := buildReliabilityEngine(t)
	definition := integrationtest.DefaultContract(integrationtest.TaskName())
	definition.OutputSchema = []byte(`{"type":"object"}`)
	ctx, cancel := context.WithTimeout(t.Context(), 18*time.Second)
	defer cancel()
	fixture := newReliabilityFixtureForContract(t, os.Getenv("TEST_BROKER_URL"), definition)
	engine := startReliabilityEngine(t, ctx, binary, fixture.options.URL, fixture.brokerURL)
	client := integrationtest.Client(t, engine.endpoint, fixture.actor.Key)
	input := boundaryDocument(task.MaxInputBytes, "suspend")
	directInput := boundaryDocument(task.MaxInputBytes, "direct")
	result := boundaryDocument(workerwire.MaxResultBytes, "result")
	checkpoint := boundaryDocument(execution.MaxCheckpointBytes, "checkpoint")
	request := boundaryDocument(execution.MaxInteractionBytes, "request")
	resume := boundaryDocument(execution.MaxInteractionBytes, "resume")
	invocationErrors := make(chan error, pageSize+1)
	fixture.startWorker(t, ctx, engine.endpoint, "payload-worker", func(ctx context.Context, item workflow.Task) (outcome workflow.HandlerResult, err error) {
		defer func() {
			if err != nil {
				invocationErrors <- err
			}
		}()
		switch string(item.Input) {
		case string(directInput):
			return workflow.Success(result), nil
		case string(input):
		default:
			return outcome, workflow.Permanent(errors.New("assignment changed the accepted input"))
		}
		if item.PendingResume == nil {
			if err := item.Checkpoint(ctx, workflow.CheckpointRequest{State: checkpoint}); err != nil {
				return outcome, err
			}
			return workflow.Suspend(workflow.Suspension{Checkpoint: checkpoint, Request: request}), nil
		}
		if string(item.PendingResume.Input) != string(resume) || item.CheckpointRevision != 2 ||
			string(item.CheckpointState) != string(checkpoint) {
			return outcome, workflow.Permanent(errors.New("assignment changed the accepted resume or checkpoint"))
		}
		if err := item.Checkpoint(ctx, workflow.CheckpointRequest{State: checkpoint, ConsumeResumeInput: true}); err != nil {
			return outcome, err
		}
		return workflow.Success(result), nil
	})

	ref := workflow.DefinitionReference{Name: fixture.taskName, Version: 1}
	interaction, created, err := client.SubmitTask(ctx, workflow.SubmitTaskRequest{
		IdempotencyKey: "payload-interaction", Definition: ref, Input: input,
	})
	if err != nil || !created {
		t.Fatalf("submit maximum input: created=%t, %v", created, err)
	}
	waiting := awaitReliabilityTask(t, ctx, client, interaction.ID, workflow.TaskStatusSuspended)
	if waiting.ActiveSuspension == nil || string(waiting.ActiveSuspension.Request) != string(request) ||
		string(waiting.Input) != string(input) {
		t.Fatal("task inspection changed the accepted input or suspension request")
	}
	suspensionID := waiting.ActiveSuspension.ID
	_, err = client.ResumeTask(ctx, interaction.ID, suspensionID, workflow.ResumeTaskRequest{
		IdempotencyKey: "over-limit-resume", Input: boundaryDocument(execution.MaxInteractionBytes+1, "resume"),
	})
	integrationtest.CheckAPIError(t, err, http.StatusUnprocessableEntity, "invalid_resume_input")
	if _, err := client.ResumeTask(ctx, interaction.ID, suspensionID, workflow.ResumeTaskRequest{
		IdempotencyKey: "payload-resume", Input: resume,
	}); err != nil {
		t.Fatal(err)
	}
	finished := awaitReliabilityTask(t, ctx, client, interaction.ID, workflow.TaskStatusSucceeded)
	if finished.CheckpointRevision != 3 || finished.HasPendingResume || string(finished.Result) != string(result) {
		t.Fatal("maximum-size execution did not commit its result and acknowledged checkpoint")
	}
	history, err := client.GetTaskSuspension(ctx, interaction.ID, suspensionID)
	if err != nil || history.ResumeInputAcknowledgedAt == nil || string(history.Checkpoint) != string(checkpoint) ||
		string(history.Request) != string(request) || string(history.ResumeInput) != string(resume) {
		t.Fatalf("suspension history did not preserve accepted documents: %v", err)
	}

	for index := range pageSize {
		accepted, created, err := client.SubmitTask(ctx, workflow.SubmitTaskRequest{
			IdempotencyKey: fmt.Sprintf("payload-page-%d", index), Definition: ref, Input: directInput,
		})
		if err != nil || !created {
			t.Fatalf("submit payload page task %d: created=%t, %v", index, created, err)
		}
		awaitReliabilityTask(t, ctx, client, accepted.ID, workflow.TaskStatusSucceeded)
	}
	page, err := client.ListTasks(ctx, workflow.ListTasksOptions{Status: workflow.TaskStatusSucceeded, Limit: pageSize})
	if err != nil || len(page.Items) != pageSize || page.NextAfterID != page.Items[pageSize-1].ID {
		t.Fatalf("read populated task page: items=%d cursor=%q: %v", len(page.Items), page.NextAfterID, err)
	}
	remainder, err := client.ListTasks(ctx, workflow.ListTasksOptions{
		Status: workflow.TaskStatusSucceeded, Limit: pageSize, AfterID: page.NextAfterID,
	})
	if err != nil || len(remainder.Items) != 1 || remainder.NextAfterID != "" {
		t.Fatalf("read remaining task: items=%d cursor=%q: %v", len(remainder.Items), remainder.NextAfterID, err)
	}
	for _, item := range append(page.Items, remainder.Items...) {
		wantInput := directInput
		if item.ID == interaction.ID {
			wantInput = input
		}
		detail, err := client.GetTask(ctx, item.ID)
		if err != nil || string(detail.Input) != string(wantInput) || string(detail.Result) != string(result) {
			t.Fatalf("task inspection changed accepted documents for %s: %v", item.ID, err)
		}
	}
	select {
	case err := <-invocationErrors:
		t.Fatal(err)
	default:
	}
}

// Canonical JSON contains escaped characters, nested data, null and a number
// beyond IEEE-754's exact integer range. Padding sets the precise byte length.
func boundaryDocument(size int, marker string) json.RawMessage {
	const fields = `{"nested":{"escaped":"\\line\n\u003c","values":[null,9223372036854775807]},"padding":"`
	tail := `","stage":"` + marker + `"}`
	return json.RawMessage(fields + strings.Repeat("x", size-len(fields)-len(tail)) + tail)
}
