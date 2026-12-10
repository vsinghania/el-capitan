//go:build integration

package integrationtest

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/internal/platform/postgres"
	workflow "github.com/vsinghania/workflow-engine/worker-sdk/go"
)

func WorkflowNode(key string, definition workflow.DefinitionReference, input string, dependencies ...string) workflow.WorkflowNode {
	return workflow.WorkflowNode{
		Key: key, Kind: workflow.WorkflowTaskNode, Definition: definition, Input: json.RawMessage(input), DependsOn: dependencies,
	}
}

func ExecSQL(t *testing.T, db *postgres.Database, query string, args ...any) {
	t.Helper()
	if err := db.ORM().Exec(query, args...).Error; err != nil {
		t.Fatal(err)
	}
}

func DatabaseTime(t *testing.T, database *postgres.Database) time.Time {
	t.Helper()
	var now time.Time
	if err := database.ORM().WithContext(t.Context()).Raw("SELECT clock_timestamp()").Row().Scan(&now); err != nil {
		t.Fatal(err)
	}
	return now
}
