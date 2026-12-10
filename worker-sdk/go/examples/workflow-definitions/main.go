// Register and inspect a fan-out/fan-in definition using only the public SDK.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	workflow "github.com/vsinghania/workflow-engine/worker-sdk/go"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	endpoint := os.Getenv("WORKFLOW_SERVICE_URL")
	if endpoint == "" {
		endpoint = "http://127.0.0.1:8080"
	}
	client, err := workflow.NewClient(workflow.ClientOptions{Endpoint: endpoint, APIKey: os.Getenv("WORKFLOW_API_KEY")})
	if err != nil {
		return err
	}
	registration := workflow.RegisterWorkflowDefinitionRequest{
		IdempotencyKey: "digest.workflow.example.v1",
		Name:           "digest.bundle",
		InputSchema:    json.RawMessage(`{"type":"object","required":["value"],"properties":{"value":{"type":"string"}}}`),
		OutputSchema:   json.RawMessage(`{"type":"object"}`),
		Output:         json.RawMessage(`{"bundle":{"$ref":{"source":"node_output","node":"bundle","pointer":"/sha256"}}}`),
		Nodes: []workflow.WorkflowNode{
			digestNode("original", nil, `{"value":{"$ref":{"source":"workflow_input","pointer":"/value"}}}`),
			digestNode("prefix", []string{"original"}, `{"value":{"$ref":{"source":"node_output","node":"original","pointer":"/sha256"}}}`),
			digestNode("reference", []string{"original"}, `{"value":"reference document"}`),
			digestNode("bundle", []string{"prefix", "reference"}, `{"value":{"$ref":{"source":"node_output","node":"prefix","pointer":"/sha256"}}}`),
		},
	}
	registered, created, err := client.RegisterWorkflowDefinition(ctx, registration)
	if err != nil {
		return err
	}
	contract, err := client.GetWorkflowDefinitionVersion(ctx, registered.Name, registered.Version)
	if err != nil {
		return err
	}
	fmt.Printf("%s v%d has %d nodes (created=%t)\n", contract.Name, contract.Version, len(contract.Nodes), created)
	return nil
}

func digestNode(key string, predecessors []string, input string) workflow.WorkflowNode {
	return workflow.WorkflowNode{
		Key: key, Kind: workflow.WorkflowTaskNode, DependsOn: predecessors, Input: json.RawMessage(input),
		Definition: workflow.DefinitionReference{Scope: workflow.GlobalScope, Name: "data.sha256", Version: 1},
	}
}
