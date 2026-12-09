// Admit and inspect workflows using the same worker SDK as standalone tasks.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"slices"
	"time"

	workflow "github.com/vsinghania/workflow-engine"
)

const taskName = "example.workflow.echo"

var valueSchema = json.RawMessage(`{"type":"object","required":["value"],"properties":{"value":{"type":"string"}}}`)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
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
	apiKey, brokerURL := os.Getenv("WORKFLOW_API_KEY"), os.Getenv("BROKER_URL")
	client, err := workflow.NewClient(workflow.ClientOptions{Endpoint: endpoint, APIKey: apiKey})
	if err != nil {
		return err
	}
	version, _, err := client.RegisterTaskDefinition(ctx, workflow.RegisterTaskDefinitionRequest{
		IdempotencyKey: taskName + ".v1", Name: taskName, InputSchema: valueSchema, OutputSchema: valueSchema,
	})
	if err != nil {
		return err
	}
	ref := workflow.DefinitionReference{Scope: workflow.TenantScope, Name: version.Name, Version: version.Version}
	fanOut, _, err := client.RegisterWorkflowDefinition(ctx, fanOutRegistration(ref))
	if err != nil {
		return err
	}
	worker, err := workflow.NewWorker(workflow.WorkerOptions{
		ServiceURL: endpoint, APIKey: apiKey, BrokerURL: brokerURL, WorkerID: "workflow-example-" + rand.Text(),
		Handlers: map[workflow.DefinitionReference]workflow.HandlerRegistration{ref: {Handler: echo}},
	})
	if err != nil {
		return err
	}

	workerContext, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- worker.Run(workerContext) }()
	err = demonstrate(workerContext, client, fanOut, ref)
	cancel()
	return errors.Join(err, <-done)
}

func echo(_ context.Context, task workflow.Task) (workflow.HandlerResult, error) {
	return workflow.Success(task.Input), nil
}

func demonstrate(ctx context.Context, client *workflow.Client, definition workflow.WorkflowDefinitionVersionSummary, ref workflow.DefinitionReference) error {
	input := json.RawMessage(`{"value":"demo"}`)
	key := "example-" + rand.Text()
	registered, err := demonstrateRun(ctx, client, workflow.SubmitWorkflowRequest{
		IdempotencyKey: key + "-registered", Input: input,
		Definition: &workflow.WorkflowDefinitionReference{Name: definition.Name, Version: definition.Version},
	}, []string{"prepare"}, []string{"analyze-a", "analyze-b", "combine"})
	if err != nil {
		return err
	}

	anonymous, err := demonstrateRun(ctx, client, workflow.SubmitWorkflowRequest{
		IdempotencyKey: key + "-anonymous", Input: input,
		InlineDefinition: &workflow.InlineWorkflowDefinition{
			InputSchema: valueSchema, OutputSchema: valueSchema, Output: json.RawMessage(`{"$ref":{"source":"node_output","node":"root-a","pointer":""}}`),
			Nodes: []workflow.WorkflowNode{
				node(ref, "root-a", `{"$ref":{"source":"workflow_input","pointer":""}}`),
				node(ref, "root-b", `{"value":"independent"}`),
			},
		},
	}, []string{"root-a", "root-b"}, nil)
	if err != nil {
		return err
	}

	page, err := client.ListWorkflowRuns(ctx, workflow.ListWorkflowRunsOptions{})
	if err != nil {
		return err
	}
	fmt.Printf("Registered run %s and anonymous run %s. Listed %d run summaries.\n", registered, anonymous, len(page.Items))
	fmt.Println("Terminal task events are durable in PostgreSQL. Phase 5 will activate dependencies and compute the workflow outcome.")
	return nil
}

func demonstrateRun(ctx context.Context, client *workflow.Client, submission workflow.SubmitWorkflowRequest, roots, dependents []string) (string, error) {
	admitted, created, err := client.SubmitWorkflow(ctx, submission)
	if err != nil {
		return "", err
	}
	if !created {
		return "", errors.New("expected a newly admitted workflow")
	}
	page, err := client.ListWorkflowNodes(ctx, admitted.ID, workflow.ListWorkflowNodesOptions{})
	if err != nil {
		return "", err
	}
	if len(page.Items) != len(roots)+len(dependents) {
		return "", fmt.Errorf("unexpected runtime node count %d", len(page.Items))
	}
	nodes := make(map[string]workflow.WorkflowRunNode, len(page.Items))
	for _, node := range page.Items {
		nodes[node.Key] = node
	}
	for index, key := range slices.Concat(roots, dependents) {
		listed, exists := nodes[key]
		if !exists {
			return "", fmt.Errorf("runtime node %s is missing", key)
		}
		item, err := waitForNode(ctx, client, admitted.ID, listed, index < len(roots))
		if err != nil {
			return "", err
		}
		fmt.Printf("Run %s node %s (%s), task %s is %s, depends on %v\n",
			admitted.ID, item.Key, item.ID, item.TaskID, item.Status, item.DependsOn)
	}

	replay, created, err := client.SubmitWorkflow(ctx, submission)
	if err != nil {
		return "", err
	}
	run, err := client.GetWorkflowRun(ctx, replay.ID)
	if err != nil {
		return "", err
	}
	if created || replay.ID != admitted.ID || run.Status != workflow.WorkflowRunRunning {
		return "", fmt.Errorf("unexpected workflow replay or status for %s", admitted.ID)
	}
	return run.ID, nil
}

func waitForNode(ctx context.Context, client *workflow.Client, runID string, listed workflow.WorkflowRunNode, root bool) (workflow.WorkflowRunNode, error) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		node, err := client.GetWorkflowNode(ctx, runID, listed.Key)
		if err != nil {
			return node, err
		}
		if node.ID != listed.ID || node.TaskID != listed.TaskID {
			return node, fmt.Errorf("identity changed for node %s", listed.Key)
		}
		if !root {
			if node.Status != "blocked" {
				return node, fmt.Errorf("dependent node %s is %s", node.Key, node.Status)
			}
			return node, nil
		}
		switch node.Status {
		case "failed":
			return node, fmt.Errorf("root %s failed", node.Key)
		case "succeeded":
			item, err := client.GetTask(ctx, node.TaskID)
			if err != nil {
				return node, err
			}
			if item.WorkflowRunID != runID || len(item.Result) == 0 {
				return node, fmt.Errorf("missing workflow ownership or result for %s", item.ID)
			}
			return node, nil
		}
		select {
		case <-ctx.Done():
			return node, ctx.Err()
		case <-ticker.C:
		}
	}
}

func fanOutRegistration(ref workflow.DefinitionReference) workflow.RegisterWorkflowDefinitionRequest {
	return workflow.RegisterWorkflowDefinitionRequest{
		IdempotencyKey: "example.workflow.fan-out.v1", Name: "example.workflow.fan-out",
		InputSchema: valueSchema, OutputSchema: valueSchema,
		Output: json.RawMessage(`{"$ref":{"source":"node_output","node":"combine","pointer":""}}`),
		Nodes: []workflow.WorkflowNode{
			node(ref, "prepare", `{"$ref":{"source":"workflow_input","pointer":""}}`),
			node(ref, "analyze-a", `{"$ref":{"source":"node_output","node":"prepare","pointer":""}}`, "prepare"),
			node(ref, "analyze-b", `{"$ref":{"source":"node_output","node":"prepare","pointer":""}}`, "prepare"),
			node(ref, "combine", `{"value":{"$ref":{"source":"node_output","node":"analyze-a","pointer":"/value"}},"other":{"$ref":{"source":"node_output","node":"analyze-b","pointer":"/value"}}}`, "analyze-a", "analyze-b"),
		},
	}
}

func node(ref workflow.DefinitionReference, key, mapping string, predecessors ...string) workflow.WorkflowNode {
	return workflow.WorkflowNode{
		Key: key, Kind: workflow.WorkflowTaskNode, Definition: ref, DependsOn: predecessors, Input: json.RawMessage(mapping),
	}
}
