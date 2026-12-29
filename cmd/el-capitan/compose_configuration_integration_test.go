//go:build integration

package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/vsinghania/el-capitan/internal/config"
)

// composeEngineEnvironment resolves the engine's environment without starting
// containers or reading the developer's .env.
func composeEngineEnvironment(t *testing.T, files []string, settings string) (map[string]string, string) {
	t.Helper()
	environmentFile := filepath.Join(t.TempDir(), "env")
	if err := os.WriteFile(environmentFile, []byte("POSTGRES_PASSWORD=database\nRABBITMQ_PASSWORD=publisher\n"+settings), 0600); err != nil {
		t.Fatal(err)
	}
	arguments := []string{"compose", "--env-file", environmentFile}
	for _, file := range files {
		arguments = append(arguments, "--file", "../../"+file)
	}
	command := exec.CommandContext(t.Context(), "docker", append(arguments, "config", "--format", "json")...)
	command.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"), "WORKFLOW_COMPOSE_ENV_FILE=" + environmentFile}
	var diagnostics strings.Builder
	command.Stderr = &diagnostics
	output, err := command.Output()
	if err != nil {
		return nil, diagnostics.String()
	}
	var resolved struct {
		Services map[string]struct {
			Environment map[string]string `json:"environment"`
		} `json:"services"`
	}
	if err := json.Unmarshal(output, &resolved); err != nil {
		t.Fatal(err)
	}
	return resolved.Services["workflow-engine"].Environment, ""
}

func TestComposeAdvertisesTheBrokerItProvisions(t *testing.T) {
	const (
		local      = "RABBITMQ_MANAGEMENT_PASSWORD=local\nRABBITMQ_PORT=56001\n"
		publisher  = "COMPOSE_BROKER_URL=amqps://engine:secret@broker.example:5671/team\n"
		management = "COMPOSE_BROKER_MANAGEMENT_URL=https://manager:secret@broker.example:15671\n"
		worker     = "COMPOSE_WORKER_BROKER_URL=amqps://workers.example:5671/team\n"
	)
	platform, host := []string{"compose.yaml"}, []string{"compose.yaml", "compose.host.yaml"}
	for _, test := range []struct {
		name, settings string
		files          []string
		// An empty address means that provisioning is off.
		management, worker, virtualHost string
		failure                         string
	}{
		{name: "platform", files: platform, settings: local,
			management: "http://rabbitmq:15672", worker: "amqp://el-capitan-rabbitmq:5672/", virtualHost: "/"},
		{name: "host", files: host, settings: local,
			management: "http://rabbitmq:15672", worker: "amqp://127.0.0.1:56001/", virtualHost: "/"},
		{name: "platform without provisioning", files: platform},
		{name: "host without provisioning", files: host},
		{name: "platform with another broker", files: platform, settings: local + publisher + management + worker,
			management: "https://broker.example:15671", worker: "amqps://workers.example:5671/team", virtualHost: "team"},
		{name: "host with another broker", files: host, settings: local + publisher + management + worker,
			management: "https://broker.example:15671", worker: "amqps://workers.example:5671/team", virtualHost: "team"},
		{name: "another broker without local management", files: platform, settings: publisher + management,
			management: "https://broker.example:15671", worker: "amqps://broker.example:5671/team", virtualHost: "team"},
		{name: "platform with an unknown worker address", files: platform, settings: local + publisher + management,
			failure: "COMPOSE_WORKER_BROKER_URL"},
		{name: "host with an unknown worker address", files: host, settings: local + publisher + management,
			failure: "COMPOSE_WORKER_BROKER_URL"},
	} {
		t.Run(test.name, func(t *testing.T) {
			environment, failure := composeEngineEnvironment(t, test.files, test.settings)
			if test.failure != "" {
				if !strings.Contains(failure, test.failure) {
					t.Fatalf("Compose accepted the settings or failed with %q", failure)
				}
				return
			}
			if failure != "" {
				t.Fatal(failure)
			}
			for _, name := range []string{"BROKER_URL", "BROKER_MANAGEMENT_URL", "BROKER_MANAGEMENT_ALLOW_INSECURE", "WORKER_BROKER_URL"} {
				t.Setenv(name, environment[name])
			}
			provisioning, err := config.LoadProvisioning()
			if err != nil {
				t.Fatalf("engine rejects the Compose settings: %v", err)
			}
			if test.management == "" {
				if provisioning != nil {
					t.Fatal("provisioning is on without a management identity")
				}
				return
			}
			if provisioning == nil || provisioning.ManagementURL.String() != test.management ||
				provisioning.WorkerBrokerURL.String() != test.worker || provisioning.VirtualHost != test.virtualHost {
				t.Fatalf("engine resolved %+v", provisioning)
			}
		})
	}
}
