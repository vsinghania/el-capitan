package rabbitmq

import (
	"context"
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

func TestApplyUserVerifiesTheStoredUser(t *testing.T) {
	granted := tenantPermissions("tenant")
	stored := fmt.Sprintf(`{"configure":%q,"write":%q,"read":%q}`, granted.Configure, granted.Write, granted.Read)
	for _, test := range []struct {
		name, user, permissions string
		accepted                bool
	}{
		{"as requested", `{"tags":[]}`, stored, true},
		{"tagged user", `{"tags":["administrator"]}`, stored, false},
		{"wider permissions", `{"tags":[]}`, `{"configure":".*","write":".*","read":".*"}`, false},
		{"not JSON", `<html>`, stored, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			administrator := newTestAdministrator(t, func(writer http.ResponseWriter, request *http.Request) {
				switch {
				case request.Method == http.MethodPut:
					writer.WriteHeader(http.StatusNoContent)
				case strings.HasPrefix(request.URL.Path, "/api/permissions/"):
					_, _ = writer.Write([]byte(test.permissions))
				default:
					_, _ = writer.Write([]byte(test.user))
				}
			})
			err := administrator.ApplyUser(t.Context(), provisioning.BrokerUser{TenantID: "tenant", Username: "user", Password: "new"})
			if test.accepted != (err == nil) || err != nil && !errors.Is(err, provisioning.ErrBrokerUnavailable) {
				t.Fatalf("apply returned %v", err)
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
			err := newTestAdministrator(t, handler).ApplyUser(ctx, provisioning.BrokerUser{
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

// RabbitMQ lists a connection shortly after its login, so one empty read is not
// enough.
func TestCloseConnectionsWaitsForTwoEmptyReads(t *testing.T) {
	reads := []string{"[]", `[{"name":"late"}]`, "[]", "[]"}
	closed := 0
	administrator := newTestAdministrator(t, func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodDelete {
			closed++
			writer.WriteHeader(http.StatusNoContent)
			return
		}
		if len(reads) == 0 {
			t.Error("connections were read after two empty results")
			return
		}
		_, _ = writer.Write([]byte(reads[0]))
		reads = reads[1:]
	})
	if err := administrator.CloseConnections(t.Context(), "user"); err != nil || closed != 1 || len(reads) != 0 {
		t.Fatalf("closed %d times with %d reads left: %v", closed, len(reads), err)
	}
}

func TestCloseConnectionsFailsWhileAConnectionRemains(t *testing.T) {
	administrator := newTestAdministrator(t, func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodDelete {
			writer.WriteHeader(http.StatusNoContent)
			return
		}
		_, _ = writer.Write([]byte(`[{"name":"persistent"}]`))
	})
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	if err := administrator.CloseConnections(ctx, "user"); !errors.Is(err, provisioning.ErrBrokerUnavailable) {
		t.Fatalf("open connection was ignored: %v", err)
	}
}

func TestWorkerURLEncodesCredentials(t *testing.T) {
	administrator := newTestAdministrator(t, nil)
	if worker := administrator.WorkerURL("user", "a/b@c"); worker != "amqps://user:a%2Fb%40c@broker.example:5671/team" {
		t.Fatalf("worker URL = %s", worker)
	}
}
