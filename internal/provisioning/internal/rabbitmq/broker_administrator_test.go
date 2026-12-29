package rabbitmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/provisioning"
)

const longPolicy = `{"name":"long","pattern":"^workflow[.]v1[.]ready[.]","apply-to":"quorum_queues","priority":0,"definition":{"consumer-timeout":10800000}}`

func newTestAdministrator(t *testing.T, handler http.HandlerFunc) provisioning.IBrokerAdministrator {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	management, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	administrator, err := NewAdministrator(Options{
		ManagementURL: management, ManagementUsername: "manager", ManagementPassword: "manager-secret",
		WorkerURL: &url.URL{Scheme: "amqps", Host: "broker.example:5671", Path: "/team"}, VirtualHost: "team/a",
		MinimumAckTimeout: 2 * time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	return administrator
}

func TestPermissionsMatchTheOperatorScript(t *testing.T) {
	directory := t.TempDir()
	recorder := "#!/bin/sh\nprintf '%s\\n' \"$@\"\n"
	if err := os.WriteFile(filepath.Join(directory, "rabbitmqctl"), []byte(recorder), 0700); err != nil {
		t.Fatal(err)
	}
	command := exec.CommandContext(t.Context(), "sh", "../../../../scripts/tenant-broker-permissions.sh", "/", "user", "tenant_A-1")
	command.Env = append(os.Environ(), "PATH="+directory+string(os.PathListSeparator)+os.Getenv("PATH"))
	output, err := command.Output()
	if err != nil {
		t.Fatal(err)
	}
	granted := tenantPermissions("tenant_A-1")
	wanted := strings.Join([]string{"set_permissions", "-p", "/", "user", granted.Configure, granted.Write, granted.Read, ""}, "\n")
	if string(output) != wanted {
		t.Fatalf("script grants\n%s\nengine grants\n%s", output, wanted)
	}
}

func TestQueuePolicyFollowsBrokerSelection(t *testing.T) {
	shorter := strings.Replace(longPolicy, "10800000", "7200000", 1)
	raised := strings.Replace(shorter, `"priority":0`, `"priority":5`, 1)
	for _, test := range []struct {
		name, policies string
		accepted       bool
	}{
		{"long enough", longPolicy, true},
		{"none", "", false},
		{"not longer than the minimum", shorter, false},
		{"higher priority is too short", longPolicy + "," + raised, false},
		{"lower priority is too short", strings.Replace(longPolicy, `"priority":0`, `"priority":9`, 1) + "," + raised, true},
		{"tie with a short policy", longPolicy + "," + shorter, false},
		{"no timeout in the selected policy", `{"pattern":".*","apply-to":"all","priority":1,"definition":{"max-length":5}},` + longPolicy, false},
		{"classic queues only", strings.Replace(longPolicy, "quorum_queues", "classic_queues", 1), false},
		{"other queues only", strings.Replace(longPolicy, "ready", "quarantine", 1), false},
		{"unsupported pattern", strings.Replace(longPolicy, "^workflow", "(?=workflow)", 1), false},
	} {
		t.Run(test.name, func(t *testing.T) {
			administrator := newTestAdministrator(t, func(writer http.ResponseWriter, request *http.Request) {
				if request.URL.EscapedPath() != "/api/policies/team%2Fa" {
					t.Errorf("unexpected path %s", request.URL.EscapedPath())
				}
				_, _ = fmt.Fprintf(writer, "[%s]", test.policies)
			})
			err := administrator.CheckWorkerQueuePolicy(t.Context(), "tenant")
			if test.accepted && err != nil || !test.accepted && !errors.Is(err, provisioning.ErrWorkerQueuePolicy) {
				t.Fatalf("policy check returned %v", err)
			}
		})
	}
}

func TestCreateUserConfirmsEveryWrite(t *testing.T) {
	granted := tenantPermissions("tenant")
	stored := fmt.Sprintf(`{"configure":%q,"write":%q,"read":%q}`, granted.Configure, granted.Write, granted.Read)
	for _, test := range []struct {
		name, user, permissions       string
		userStatus, permissionsStatus int
		accepted                      bool
	}{
		{"as requested", `{"tags":[]}`, stored, http.StatusCreated, http.StatusCreated, true},
		{"existing user", `{"tags":[]}`, stored, http.StatusNoContent, http.StatusCreated, false},
		{"existing permissions", `{"tags":[]}`, stored, http.StatusCreated, http.StatusNoContent, false},
		{"tagged user", `{"tags":["administrator"]}`, stored, http.StatusCreated, http.StatusCreated, false},
		{"wider permissions", `{"tags":[]}`, `{"configure":".*","write":".*","read":".*"}`, http.StatusCreated, http.StatusCreated, false},
		{"not JSON", `<html>`, stored, http.StatusCreated, http.StatusCreated, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			administrator := newTestAdministrator(t, func(writer http.ResponseWriter, request *http.Request) {
				permissionRequest := strings.HasPrefix(request.URL.Path, "/api/permissions/")
				switch {
				case request.Method == http.MethodPut && permissionRequest:
					writer.WriteHeader(test.permissionsStatus)
				case request.Method == http.MethodPut:
					writer.WriteHeader(test.userStatus)
				case permissionRequest:
					_, _ = writer.Write([]byte(test.permissions))
				default:
					_, _ = writer.Write([]byte(test.user))
				}
			})
			err := administrator.CreateUser(t.Context(), provisioning.BrokerUser{TenantID: "tenant", Username: "user", Password: "new"})
			if test.accepted != (err == nil) || err != nil && !errors.Is(err, provisioning.ErrBrokerUnavailable) {
				t.Fatalf("creation returned %v", err)
			}
		})
	}
}

func TestManagementFailuresRevealNoCredentials(t *testing.T) {
	for name, handler := range map[string]http.HandlerFunc{
		"rejected": func(writer http.ResponseWriter, _ *http.Request) {
			http.Error(writer, "manager-secret tenant-secret", http.StatusUnauthorized)
		},
		"redirected": func(writer http.ResponseWriter, request *http.Request) {
			if request.URL.Path == "/elsewhere" {
				t.Error("management credentials followed a redirect")
			}
			http.Redirect(writer, request, "/elsewhere", http.StatusTemporaryRedirect)
		},
		"dropped": func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) },
		"stalled": func(_ http.ResponseWriter, request *http.Request) {
			// The server notices a lost client only after it read the body.
			_, _ = io.Copy(io.Discard, request.Body)
			<-request.Context().Done()
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer cancel()
			err := newTestAdministrator(t, handler).CreateUser(ctx, provisioning.BrokerUser{
				TenantID: "tenant", Username: "user-name", Password: "tenant-secret",
			})
			if !errors.Is(err, provisioning.ErrBrokerUnavailable) {
				t.Fatalf("failure was classified as %v", err)
			}
			for _, private := range []string{"manager", "secret", "user-name", "127.0.0.1"} {
				if strings.Contains(err.Error(), private) {
					t.Fatalf("error reveals %q: %v", private, err)
				}
			}
		})
	}
}

// revocationBroker answers for one user. connections decides how many are open
// at each read and is told when the listed ones are closed.
type revocationBroker struct {
	deleted, stays bool
	closed         int
	connections    func(sinceDeletion time.Duration, closed int) int
	deletedAt      time.Time
}

func (broker *revocationBroker) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	connections := strings.HasPrefix(request.URL.Path, "/api/connections/username/")
	switch {
	case connections && request.Method == http.MethodDelete:
		broker.closed++
		writer.WriteHeader(http.StatusNoContent)
	case connections:
		if !broker.deleted {
			writer.WriteHeader(http.StatusConflict)
			return
		}
		_ = json.NewEncoder(writer).Encode(make([]struct{}, broker.connections(time.Since(broker.deletedAt), broker.closed)))
	case request.Method == http.MethodDelete:
		broker.deleted, broker.deletedAt = true, time.Now()
		writer.WriteHeader(http.StatusNoContent)
	case broker.deleted && !broker.stays:
		writer.WriteHeader(http.StatusNotFound)
	default:
		_, _ = writer.Write([]byte(`{"tags":[]}`))
	}
}

// RabbitMQ can list a connection some time after it was opened. Two empty reads
// a poll apart are therefore no proof.
func TestRevokeUserClosesAConnectionThatIsListedLate(t *testing.T) {
	broker := &revocationBroker{connections: func(sinceDeletion time.Duration, closed int) int {
		if sinceDeletion > 6*connectionPollInterval && closed == 0 {
			return 1
		}
		return 0
	}}
	started := time.Now()
	if err := newTestAdministrator(t, broker.ServeHTTP).RevokeUser(t.Context(), "user"); err != nil || broker.closed != 1 {
		t.Fatalf("closed %d late connections: %v", broker.closed, err)
	}
	if elapsed := time.Since(started); elapsed < 6*connectionPollInterval+connectionQuietPeriod {
		t.Fatalf("revocation was confirmed %s after the deletion", elapsed)
	}
}

func TestRevokeUserFailsUnlessAccessEnded(t *testing.T) {
	for name, broker := range map[string]*revocationBroker{
		"connection remains": {connections: func(time.Duration, int) int { return 1 }},
		"user remains":       {stays: true, connections: func(time.Duration, int) int { return 0 }},
		"too little time":    {connections: func(time.Duration, int) int { return 0 }},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), connectionQuietPeriod/2)
			defer cancel()
			if err := newTestAdministrator(t, broker.ServeHTTP).RevokeUser(ctx, "user"); !errors.Is(err, provisioning.ErrBrokerUnavailable) {
				t.Fatalf("revocation returned %v", err)
			}
		})
	}
}

func TestWorkerURLEncodesCredentials(t *testing.T) {
	administrator := newTestAdministrator(t, nil)
	if worker := administrator.WorkerURL("user", "a/b@c"); worker != "amqps://user:a%2Fb%40c@broker.example:5671/team" {
		t.Fatalf("worker URL = %s", worker)
	}
}
