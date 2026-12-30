//go:build integration

package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/vsinghania/el-capitan/internal/config"
)

type composeService struct {
	Environment map[string]string `json:"environment"`
	Restart     string            `json:"restart"`
	Image       string            `json:"image"`
	Build       json.RawMessage   `json:"build"`
	NetworkMode string            `json:"network_mode"`
	Networks    map[string]*struct {
		Aliases []string `json:"aliases"`
	} `json:"networks"`
	Ports []struct {
		HostIP    string `json:"host_ip"`
		Published string `json:"published"`
		Target    int    `json:"target"`
	} `json:"ports"`
}

type composeConfiguration struct {
	Name    string `json:"name"`
	Volumes map[string]struct {
		Name string `json:"name"`
	} `json:"volumes"`
	Services map[string]composeService `json:"services"`
	Networks map[string]struct {
		Name     string `json:"name"`
		External bool   `json:"external"`
	} `json:"networks"`
}

// resolveComposeConfiguration resolves the files without starting containers or
// reading the developer's .env. It returns the diagnostics if Compose rejects them.
func resolveComposeConfiguration(t *testing.T, files []string, settings string) (composeConfiguration, string) {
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
		return composeConfiguration{}, diagnostics.String()
	}
	var resolved composeConfiguration
	if err := json.Unmarshal(output, &resolved); err != nil {
		t.Fatal(err)
	}
	return resolved, ""
}

// Only the engine and the broker are visible to other products, and nothing is
// published beyond loopback.
func TestComposeExposure(t *testing.T) {
	for _, test := range []struct {
		name  string
		files []string
		// Ports by service, as published:target.
		ports map[string][]string
		// Aliases by service on the network shared with other products.
		shared map[string]string
	}{
		{
			name:  "platform",
			files: []string{"compose.yaml"},
			ports: map[string][]string{
				"postgres":   {"54329:5432"},
				"el-capitan": {"8080:8080"},
			},
			shared: map[string]string{"el-capitan": "el-capitan", "rabbitmq": "el-capitan-rabbitmq"},
		},
		{
			name:  "host",
			files: []string{"compose.yaml", "compose.host.yaml"},
			ports: map[string][]string{
				"postgres":   {"54329:5432"},
				"rabbitmq":   {"56729:5672", "0:15672"},
				"el-capitan": {"8080:8080"},
			},
			shared: map[string]string{},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			resolved, failure := resolveComposeConfiguration(t, test.files, "")
			if failure != "" {
				t.Fatal(failure)
			}
			if platform, used := resolved.Networks["platform"]; used && (platform.Name != "dark-platform" || !platform.External) {
				t.Errorf("shared network is %+v", platform)
			}
			ports, shared := map[string][]string{}, map[string]string{}
			for name, service := range resolved.Services {
				for _, port := range service.Ports {
					if port.HostIP != "127.0.0.1" {
						t.Errorf("%s publishes port %d on %q", name, port.Target, port.HostIP)
					}
					ports[name] = append(ports[name], port.Published+":"+strconv.Itoa(port.Target))
				}
				if attachment, joined := service.Networks["platform"]; joined {
					shared[name] = strings.Join(attachment.Aliases, " ")
				}
				if service.NetworkMode == "host" {
					t.Errorf("%s uses the host network", name)
				}
			}
			if !reflect.DeepEqual(ports, test.ports) {
				t.Errorf("published ports are %v, want %v", ports, test.ports)
			}
			if !reflect.DeepEqual(shared, test.shared) {
				t.Errorf("aliases on dark-platform are %v, want %v", shared, test.shared)
			}
		})
	}
}

// A restarted one-shot service would hide its failure from the services that
// wait for it.
func TestComposeRestartsOnlyLongRunningServices(t *testing.T) {
	resolved, failure := resolveComposeConfiguration(t, []string{"compose.yaml"}, "")
	if failure != "" {
		t.Fatal(failure)
	}
	policies := map[string]string{}
	for name, service := range resolved.Services {
		policies[name] = service.Restart
	}
	want := map[string]string{
		"postgres": "unless-stopped", "rabbitmq": "unless-stopped", "el-capitan": "unless-stopped",
		"migrate": "no", "broker-init": "no",
	}
	if !reflect.DeepEqual(policies, want) {
		t.Fatalf("restart policies are %v, want %v", policies, want)
	}
}

func TestComposeAdvertisesTheBrokerItProvisions(t *testing.T) {
	const (
		key        = "BROKER_CREDENTIALS_ENCRYPTION_KEY=0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a\n"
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
		{name: "platform", files: platform, settings: key + local,
			management: "http://el-capitan-private-rabbitmq:15672", worker: "amqp://el-capitan-rabbitmq:5672/", virtualHost: "/"},
		{name: "host", files: host, settings: key + local,
			management: "http://el-capitan-private-rabbitmq:15672", worker: "amqp://127.0.0.1:56001/", virtualHost: "/"},
		{name: "platform without provisioning", files: platform},
		{name: "host without provisioning", files: host},
		{name: "platform with another broker", files: platform, settings: key + local + publisher + management + worker,
			management: "https://broker.example:15671", worker: "amqps://workers.example:5671/team", virtualHost: "team"},
		{name: "host with another broker", files: host, settings: key + local + publisher + management + worker,
			management: "https://broker.example:15671", worker: "amqps://workers.example:5671/team", virtualHost: "team"},
		{name: "another broker without local management", files: platform, settings: key + publisher + management,
			management: "https://broker.example:15671", worker: "amqps://broker.example:5671/team", virtualHost: "team"},
		{name: "platform with an unknown worker address", files: platform, settings: key + local + publisher + management,
			failure: "COMPOSE_WORKER_BROKER_URL"},
		{name: "host with an unknown worker address", files: host, settings: key + local + publisher + management,
			failure: "COMPOSE_WORKER_BROKER_URL"},
		{name: "local management without an encryption key", files: platform, settings: local,
			failure: "BROKER_CREDENTIALS_ENCRYPTION_KEY"},
		{name: "another broker without an encryption key", files: platform, settings: publisher + management,
			failure: "BROKER_CREDENTIALS_ENCRYPTION_KEY"},
	} {
		t.Run(test.name, func(t *testing.T) {
			resolved, failure := resolveComposeConfiguration(t, test.files, test.settings)
			if test.failure != "" {
				if !strings.Contains(failure, test.failure) {
					t.Fatalf("Compose accepted the settings or failed with %q", failure)
				}
				return
			}
			if failure != "" {
				t.Fatal(failure)
			}
			for _, name := range []string{"BROKER_URL", "BROKER_MANAGEMENT_URL", "BROKER_MANAGEMENT_ALLOW_INSECURE", "WORKER_BROKER_URL", "BROKER_CREDENTIALS_ENCRYPTION_KEY"} {
				t.Setenv(name, resolved.Services["el-capitan"].Environment[name])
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

// Renaming the project also changes its default volume names. An explicit old
// project name keeps access to the existing volumes without changing service identity.
func TestComposeProjectIdentity(t *testing.T) {
	for _, test := range []struct {
		project  string
		settings string
	}{
		{project: "el-capitan"},
		{project: "workflow-engine", settings: "COMPOSE_PROJECT_NAME=workflow-engine\n"},
	} {
		t.Run(test.project, func(t *testing.T) {
			resolved, failure := resolveComposeConfiguration(t, []string{"compose.yaml"}, test.settings)
			if failure != "" {
				t.Fatal(failure)
			}
			if resolved.Name != test.project {
				t.Errorf("project name = %q, want %q", resolved.Name, test.project)
			}
			for _, volume := range []string{"postgres_data", "rabbitmq_data"} {
				if got := resolved.Volumes[volume].Name; got != test.project+"_"+volume {
					t.Errorf("volume %s = %q, want %q", volume, got, test.project+"_"+volume)
				}
			}
			if engine, exists := resolved.Services["el-capitan"]; !exists || engine.Image != "el-capitan:dev" {
				t.Errorf("engine service or image is incorrect: %+v", engine)
			}
			if _, exists := resolved.Services["workflow-engine"]; exists {
				t.Error("legacy engine service name still exists")
			}
		})
	}
}

// Migrations must come from the engine's image, and two builds of one tag would
// give it alternating IDs.
func TestComposeBuildsTheEngineImageOnce(t *testing.T) {
	resolved, failure := resolveComposeConfiguration(t, []string{"compose.yaml"}, "")
	if failure != "" {
		t.Fatal(failure)
	}
	if migrate, engine := resolved.Services["migrate"].Image, resolved.Services["el-capitan"].Image; migrate != engine {
		t.Errorf("migrate runs %s and the engine runs %s", migrate, engine)
	}
	var builders []string
	for name, service := range resolved.Services {
		if service.Build != nil {
			builders = append(builders, name)
		}
	}
	if len(builders) != 1 {
		t.Errorf("services that build an image: %v, want one", builders)
	}
}
