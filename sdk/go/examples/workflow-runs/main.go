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

	"github.com/vsinghania/el-capitan/sdk/go"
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
	client, err := elcapitan.NewClient(elcapitan.ClientOptions{Endpoint: endpoint, APIKey: apiKey})
	if err != nil {
		return err
	}
	version, _, err := client.RegisterTaskDefinition(ctx, elcapitan.RegisterTaskDefinitionRequest{
		IdempotencyKey: taskName + ".v1", Name: taskName, InputSchema: valueSchema, OutputSchema: valueSchema,
	})
	if err != nil {
		return err
	}
	ref := elcapitan.DefinitionReference{Scope: elcapitan.TenantScope, Name: version.Name, Version: version.Version}
	fanOut, _, err := client.RegisterWorkflowDefinition(ctx, fanOutRegistration(ref))
	if err != nil {
		return err
	}
	releaseIndependent := make(chan struct{})
	worker, err := elcapitan.NewWorker(elcapitan.WorkerOptions{
		ServiceURL: endpoint, APIKey: apiKey, BrokerURL: brokerURL, WorkerID: "workflow-example-" + rand.Text(),
		ConcurrencyPerSubscription: 2,
		Handlers:                   []elcapitan.TaskHandler{echoHandler{definition: ref, releaseIndependent: releaseIndependent}},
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

func fanOutRegistration(ref elcapitan.DefinitionReference) elcapitan.RegisterWorkflowDefinitionRequest {
	return elcapitan.RegisterWorkflowDefinitionRequest{
		IdempotencyKey: "example.workflow.fan-out.v1", Name: "example.workflow.fan-out",
		InputSchema: valueSchema, OutputSchema: valueSchema,
		Output: json.RawMessage(`{"$ref":{"source":"node_output","node":"combine","pointer":""}}`),
		Nodes: []elcapitan.WorkflowNode{
			node(ref, "prepare", `{"$ref":{"source":"workflow_input","pointer":""}}`),
			node(ref, "analyze-a", `{"$ref":{"source":"node_output","node":"prepare","pointer":""}}`, "prepare"),
			node(ref, "analyze-b", `{"$ref":{"source":"node_output","node":"prepare","pointer":""}}`, "prepare"),
			node(ref, "combine", `{"value":{"$ref":{"source":"node_output","node":"analyze-a","pointer":"/value"}},"other":{"$ref":{"source":"node_output","node":"analyze-b","pointer":"/value"}}}`, "analyze-a", "analyze-b"),
		},
	}
}

func node(ref elcapitan.DefinitionReference, key, mapping string, predecessors ...string) elcapitan.WorkflowNode {
	return elcapitan.WorkflowNode{
		Key: key, Kind: elcapitan.WorkflowTaskNode, Definition: ref, DependsOn: predecessors, Input: json.RawMessage(mapping),
	}
}
