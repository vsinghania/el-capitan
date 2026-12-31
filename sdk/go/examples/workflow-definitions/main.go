// Register and inspect a fan-out/fan-in definition using only the public SDK.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/vsinghania/el-capitan/sdk/go"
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
	client, err := elcapitan.NewClient(elcapitan.ClientOptions{Endpoint: endpoint, APIKey: os.Getenv("WORKFLOW_API_KEY")})
	if err != nil {
		return err
	}
	registration := elcapitan.RegisterWorkflowDefinitionRequest{
		IdempotencyKey: "digest.workflow.example.v1",
		Name:           "digest.bundle",
		InputSchema:    json.RawMessage(`{"type":"object","required":["value"],"properties":{"value":{"type":"string"}}}`),
		OutputSchema:   json.RawMessage(`{"type":"object"}`),
		Output:         json.RawMessage(`{"bundle":{"$ref":{"source":"node_output","node":"bundle","pointer":"/sha256"}}}`),
		Nodes: []elcapitan.WorkflowNode{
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
	// The display name can change at any time without a new version.
	if _, err := client.UpdateWorkflowDefinition(ctx, registered.Name, elcapitan.UpdateWorkflowDefinitionRequest{
		DisplayName: elcapitan.SetDisplayName("Digest bundle"),
	}); err != nil {
		return err
	}
	contract, err := client.GetWorkflowDefinitionVersion(ctx, registered.Name, registered.Version)
	if err != nil {
		return err
	}
	fmt.Printf("%s (%s) v%d has %d nodes (created=%t)\n", contract.DisplayName, contract.Name, contract.Version, len(contract.Nodes), created)
	return nil
}

func digestNode(key string, predecessors []string, input string) elcapitan.WorkflowNode {
	return elcapitan.WorkflowNode{
		Key: key, Kind: elcapitan.WorkflowTaskNode, DependsOn: predecessors, Input: json.RawMessage(input),
		Definition: elcapitan.DefinitionReference{Scope: elcapitan.GlobalScope, Name: "data.sha256", Version: 1},
	}
}
