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
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/provisioning"
	"github.com/vsinghania/el-capitan/internal/workerwire"
)

const deployedPolicy = `{"name":"el-capitan-worker-ack-timeout","pattern":"^workflow[.]v1[.]ready[.]","apply-to":"quorum_queues","priority":100,"definition":{"consumer-timeout":10800000}}`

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

func TestWorkerQueuePolicyMustOutrankEveryOther(t *testing.T) {
	other := func(target string, priority int) string {
		return fmt.Sprintf(`,{"name":"other","pattern":"^unrelated$","apply-to":%q,"priority":%d,"definition":{"max-length":5}}`, target, priority)
	}
	for _, test := range []struct {
		name, policies string
		accepted       bool
	}{
		{"deployed", deployedPolicy, true},
		{"with other settings", strings.Replace(deployedPolicy, `"definition":{`, `"definition":{"max-length":5,`, 1), true},
		{"none", "", false},
		{"another name", strings.Replace(deployedPolicy, "el-capitan-", "", 1), false},
		{"not longer than the minimum", strings.Replace(deployedPolicy, "10800000", "7200000", 1), false},
		{"no timeout", strings.Replace(deployedPolicy, "consumer-timeout", "max-length", 1), false},
		{"narrower pattern", strings.Replace(deployedPolicy, "ready[.]", "ready[.]tenant", 1), false},
		{"another queue type", strings.Replace(deployedPolicy, "quorum_queues", "classic_queues", 1), false},
		{"lower priority", deployedPolicy + other("all", 99), true},
		{"equal priority", deployedPolicy + other("queues", 100), false},
		{"higher priority", deployedPolicy + other("quorum_queues", 101), false},
		{"higher priority for exchanges", deployedPolicy + other("exchanges", 101), true},
		{"higher priority for other queue types", deployedPolicy + other("classic_queues", 101) + other("streams", 101), true},
		{"unknown target", deployedPolicy + other("future_queues", 101), false},
	} {
		t.Run(test.name, func(t *testing.T) {
			administrator := newTestAdministrator(t, func(writer http.ResponseWriter, request *http.Request) {
				if request.URL.EscapedPath() != "/api/policies/team%2Fa" {
					t.Errorf("unexpected path %s", request.URL.EscapedPath())
				}
				_, _ = fmt.Fprintf(writer, "[%s]", test.policies)
			})
			err := administrator.CheckWorkerQueuePolicy(t.Context())
			if test.accepted && err != nil || !test.accepted && !errors.Is(err, provisioning.ErrWorkerQueuePolicy) {
				t.Fatalf("policy check returned %v", err)
			}
		})
	}
}

// runPolicyScript answers list_policies with policies and returns the arguments
// of set_policy, one per line.
func runPolicyScript(t *testing.T, policies, maxAttemptTimeout string, arguments ...string) (string, error) {
	t.Helper()
	directory := t.TempDir()
	broker := `#!/bin/sh
shift
case "$1" in
    list_policies) printf '%b' "$POLICIES" ;;
    set_policy) printf '%s\n' "$@" > "$RECORD" ;;
esac
`
	if err := os.WriteFile(filepath.Join(directory, "rabbitmqctl"), []byte(broker), 0700); err != nil {
		t.Fatal(err)
	}
	record := filepath.Join(directory, "record")
	command := exec.CommandContext(t.Context(), "sh", append([]string{"../../../../scripts/worker-ack-timeout.sh"}, arguments...)...)
	command.Env = append(os.Environ(), "PATH="+directory+string(os.PathListSeparator)+os.Getenv("PATH"),
		"POLICIES="+policies, "RECORD="+record, "MAX_ATTEMPT_TIMEOUT="+maxAttemptTimeout)
	output, err := command.CombinedOutput()
	if err != nil {
		return string(output), err
	}
	installed, err := os.ReadFile(record)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	return string(installed), err
}

func installedPolicy(timeout string, priority string) string {
	return strings.Join([]string{"set_policy", "-p", "/", "--priority", priority, "--apply-to", workerQueuePolicyTarget,
		workerQueuePolicyName, workerQueuePolicyPattern, `{"consumer-timeout":` + timeout + "}", ""}, "\n")
}

func TestDeploymentScriptDerivesTheTimeout(t *testing.T) {
	if !regexp.MustCompile(workerQueuePolicyPattern).MatchString(workerwire.ReadyQueue("tenant_A-1", "version")) {
		t.Fatal("policy does not match the ready queues")
	}
	for _, test := range []struct{ maximum, argument, timeout string }{
		{"", "", "10800000"},
		{"1h", "", "10800000"},
		{"1500ms", "", "10800000"},
		{"90m", "", "16200000"},
		{"2h30m0.5s", "", "27001500"},
		{"2h", "14400001", "14400001"},
		{"2h", "14400000", ""},
		{"", "60000", ""},
		{"", "7200000", ""},
		{"", "7200001", "7200001"},
		{"500ms", "1500", "1500"},
		{"2 hours", "", ""},
		{"", "0", ""},
	} {
		arguments := []string{"/", test.argument}
		output, err := runPolicyScript(t, "", test.maximum, arguments...)
		if test.timeout == "" {
			if err == nil {
				t.Errorf("maximum %q with timeout %q installed %s", test.maximum, test.argument, output)
			}
			continue
		}
		if err != nil || output != installedPolicy(test.timeout, "100") {
			t.Errorf("maximum %q with timeout %q: %v\n%s", test.maximum, test.argument, err, output)
		}
	}
}

func TestDeploymentScriptKeepsOtherPolicies(t *testing.T) {
	deployed := func(definition, priority string) string {
		return strings.Join([]string{"/", workerQueuePolicyName, workerQueuePolicyPattern, workerQueuePolicyTarget, definition, priority}, `\t`) + `\n`
	}
	other := func(target, priority string) string {
		return strings.Join([]string{"/", "other", "^unrelated$", target, `{"max-length":5}`, priority}, `\t`) + `\n`
	}
	const long, short, extra = `{"consumer-timeout":10800000}`, `{"consumer-timeout":1000}`, `{"consumer-timeout":1000,"max-length":5}`
	for _, test := range []struct{ name, policies, installed, failure string }{
		{"already deployed", deployed(long, "100"), "", ""},
		{"deployed by an earlier release", deployed(long, "0"), "", ""},
		{"longer timeout", deployed(`{"consumer-timeout":20000000}`, "0") + other("all", "0"), installedPolicy("20000000", "100"), ""},
		{"too short", deployed(short, "150"), installedPolicy("10800000", "150"), ""},
		{"too short with other settings", deployed(extra, "100"), "", "has other settings"},
		{"changed pattern", strings.Replace(deployed(long, "100"), "ready", "other", 1), "", "another pattern"},
		{"lower rival", other("all", "99"), installedPolicy("10800000", "100"), ""},
		{"equal rival", other("queues", "100"), "", "Policy other has priority 100"},
		{"higher rival", deployed(long, "100") + other("quorum_queues", "101"), "", "Policy other has priority 101"},
		{"rival for exchanges", other("exchanges", "101"), installedPolicy("10800000", "100"), ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			// The longer existing timeout must win over a valid explicit one too.
			if test.name == "already deployed" {
				if output, err := runPolicyScript(t, test.policies, "", "/", "7200001"); err != nil || output != "" {
					t.Fatalf("script shortened a longer timeout: %v: %s", err, output)
				}
			}
			output, err := runPolicyScript(t, test.policies, "")
			if test.failure != "" {
				if err == nil || !strings.Contains(output, test.failure) {
					t.Fatalf("script returned %v: %s", err, output)
				}
			} else if err != nil || output != test.installed {
				t.Fatalf("script returned %v and installed\n%s", err, output)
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
