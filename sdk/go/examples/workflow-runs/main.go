// Execute and inspect complete workflows through the public Go SDK.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log"
	"os"
	"time"

	workflow "github.com/vsinghania/el-capitan/sdk/go"
)

const taskName = "example.workflow.echo"

var valueSchema = json.RawMessage(`{"type":"object","required":["value"],"properties":{"value":{"type":"string"}}}`)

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
	releaseIndependent := make(chan struct{})
	worker, err := workflow.NewWorker(workflow.WorkerOptions{
		ServiceURL: endpoint, APIKey: apiKey, BrokerURL: brokerURL, WorkerID: "workflow-example-" + rand.Text(),
		ConcurrencyPerSubscription: 2,
		Handlers:                   map[workflow.DefinitionReference]workflow.HandlerRegistration{ref: {Handler: handler(releaseIndependent)}},
	})
	if err != nil {
		return err
	}

	workerContext, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- worker.Run(workerContext) }()
	err = demonstrate(workerContext, client, fanOut, ref, releaseIndependent)
	cancel()
	return errors.Join(err, <-done)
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
