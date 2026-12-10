//go:build integration

package integrationtest

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/vsinghania/workflow-engine/internal/workerwire"
)

func TestProtocolFixtures(t *testing.T) {
	contract, err := loadProtocolContract()
	if err != nil {
		t.Fatal(err)
	}
	fixtures, err := os.ReadFile("../../api/fixtures/protocol-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name   string
		Schema string
		Valid  bool
		Body   json.RawMessage
		Wire   string
	}
	if err := json.Unmarshal(fixtures, &cases); err != nil {
		t.Fatal(err)
	}
	for _, fixture := range cases {
		t.Run(fixture.Name, func(t *testing.T) {
			location := openAPIResource + "#/components/schemas/" + fixture.Schema
			if fixture.Schema == "TaskReadyNotification" {
				location = taskReadyResource
			}
			if _, err := contract.compile(location); err != nil {
				t.Fatal(err)
			}
			raw := fixture.Body
			if fixture.Wire != "" {
				raw = []byte(fixture.Wire)
			}
			err := contract.validate(location, raw)
			if (err == nil) != fixture.Valid {
				t.Fatalf("valid=%t, error=%v", fixture.Valid, err)
			}
		})
	}
}

func TestNotificationTopologyContract(t *testing.T) {
	raw, err := os.ReadFile("../../api/fixtures/task-ready-routing.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		TenantID            string `json:"tenant_id"`
		DefinitionVersionID string `json:"definition_version_id"`
		Ready               string
		Quarantine          string
		Exchange            string
		MaxBodyBytes        int `json:"max_body_bytes"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	if workerwire.ReadyQueue(fixture.TenantID, fixture.DefinitionVersionID) != fixture.Ready ||
		workerwire.QuarantineQueue(fixture.TenantID) != fixture.Quarantine ||
		workerwire.DeadLetterExchange(fixture.TenantID) != fixture.Exchange ||
		workerwire.MaxNotificationBytes != fixture.MaxBodyBytes {
		t.Fatal("server worker routing differs from the v1 fixture")
	}
}
