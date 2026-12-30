//go:build integration

package integrationtest

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
)

const managementPassword = "management-fixture"

// CredentialsKey is a BROKER_CREDENTIALS_ENCRYPTION_KEY for tests.
const CredentialsKey = "0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a"

// WorkerQueuePolicies is what scripts/worker-ack-timeout.sh installs by default.
const WorkerQueuePolicies = `[{"name":"el-capitan-worker-ack-timeout","pattern":"^workflow[.]v1[.]ready[.]",
	"apply-to":"quorum_queues","priority":100,"definition":{"consumer-timeout":10800000}}]`

// Fault selects how the management server mishandles one request.
type Fault int

const (
	NoFault Fault = iota
	// RejectRequest fails before the change is applied.
	RejectRequest
	// LoseResponse applies the change and drops the connection.
	LoseResponse
	// HoldRequest applies nothing and blocks until the client gives up.
	HoldRequest
	// DelayRequest drops the connection and applies the change only when the
	// test calls ApplyDelayed.
	DelayRequest
)

type BrokerUser struct {
	Password    string
	Tags        string
	Permissions map[string]string
}

// ManagementServer imitates the RabbitMQ Management API routes that
// provisioning uses, so tests can fail any single request.
type ManagementServer struct {
	server *httptest.Server

	mutex       sync.Mutex
	users       map[string]BrokerUser
	connections map[string]int
	policies    string
	requests    []string
	fault       func(method, path string) Fault
	delayed     []*http.Request
}

func NewManagementServer(t *testing.T) *ManagementServer {
	t.Helper()
	management := &ManagementServer{
		users:       make(map[string]BrokerUser),
		connections: make(map[string]int),
		policies:    WorkerQueuePolicies,
	}
	management.server = httptest.NewServer(management)
	t.Cleanup(management.server.Close)
	return management
}

// Environment returns the settings that connect an engine to this server.
func (management *ManagementServer) Environment() map[string]string {
	address, _ := url.Parse(management.server.URL)
	address.User = url.UserPassword("management", managementPassword)
	return map[string]string{
		"BROKER_URL":                        "amqp://publisher:unused@127.0.0.1:5672/",
		"BROKER_MANAGEMENT_URL":             address.String(),
		"BROKER_CREDENTIALS_ENCRYPTION_KEY": CredentialsKey,
	}
}

// SetFault installs a decision for later requests. Nil removes it.
func (management *ManagementServer) SetFault(fault func(method, path string) Fault) {
	management.mutex.Lock()
	defer management.mutex.Unlock()
	management.fault = fault
}

// ApplyDelayed applies the delayed requests in the order they arrived and
// returns their count.
func (management *ManagementServer) ApplyDelayed() int {
	management.mutex.Lock()
	delayed := management.delayed
	management.delayed = nil
	management.mutex.Unlock()
	for _, request := range delayed {
		management.apply(httptest.NewRecorder(), request, request.URL.EscapedPath())
	}
	return len(delayed)
}

func (management *ManagementServer) SetPolicies(policies string) {
	management.mutex.Lock()
	defer management.mutex.Unlock()
	management.policies = policies
}

func (management *ManagementServer) AddUser(name string, user BrokerUser) {
	management.mutex.Lock()
	defer management.mutex.Unlock()
	management.users[name] = user
}

func (management *ManagementServer) OpenConnections(name string, count int) {
	management.mutex.Lock()
	defer management.mutex.Unlock()
	management.connections[name] = count
}

func (management *ManagementServer) Users() map[string]BrokerUser {
	management.mutex.Lock()
	defer management.mutex.Unlock()
	return maps.Clone(management.users)
}

// Requests returns the methods and paths received so far.
func (management *ManagementServer) Requests() []string {
	management.mutex.Lock()
	defer management.mutex.Unlock()
	return slices.Clone(management.requests)
}

func (management *ManagementServer) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	path := request.URL.EscapedPath()
	management.mutex.Lock()
	management.requests = append(management.requests, request.Method+" "+path)
	decide := management.fault
	management.mutex.Unlock()
	fault := NoFault
	if decide != nil {
		fault = decide(request.Method, path)
	}
	if user, password, ok := request.BasicAuth(); !ok || user != "management" || password != managementPassword {
		writer.WriteHeader(http.StatusUnauthorized)
		return
	}
	switch fault {
	case RejectRequest:
		writer.WriteHeader(http.StatusInternalServerError)
		return
	case HoldRequest:
		// The server notices a lost client only after it read the body.
		_, _ = io.Copy(io.Discard, request.Body)
		<-request.Context().Done()
		return
	case LoseResponse:
		management.apply(httptest.NewRecorder(), request, path)
		panic(http.ErrAbortHandler)
	case DelayRequest:
		body, _ := io.ReadAll(request.Body)
		delayed := request.Clone(context.WithoutCancel(request.Context()))
		delayed.Body = io.NopCloser(bytes.NewReader(body))
		management.mutex.Lock()
		management.delayed = append(management.delayed, delayed)
		management.mutex.Unlock()
		panic(http.ErrAbortHandler)
	}
	management.apply(writer, request, path)
}

func (management *ManagementServer) apply(writer http.ResponseWriter, request *http.Request, path string) {
	management.mutex.Lock()
	defer management.mutex.Unlock()
	if path == "/api/policies/%2F" {
		_, _ = writer.Write([]byte(management.policies))
		return
	}
	if name, ok := strings.CutPrefix(path, "/api/users/"); ok {
		management.applyUser(writer, request, name)
		return
	}
	if name, ok := strings.CutPrefix(path, "/api/permissions/%2F/"); ok {
		management.applyPermissions(writer, request, name)
		return
	}
	if name, ok := strings.CutPrefix(path, "/api/connections/username/"); ok {
		if request.Method == http.MethodDelete {
			management.connections[name] = 0
			writer.WriteHeader(http.StatusNoContent)
			return
		}
		_ = json.NewEncoder(writer).Encode(make([]struct{}, management.connections[name]))
		return
	}
	writer.WriteHeader(http.StatusNotFound)
}

func (management *ManagementServer) applyUser(writer http.ResponseWriter, request *http.Request, name string) {
	user, exists := management.users[name]
	if request.Method == http.MethodDelete {
		if !exists {
			writer.WriteHeader(http.StatusNotFound)
			return
		}
		// Connections stay listed, which RabbitMQ allows for a moment.
		delete(management.users, name)
		writer.WriteHeader(http.StatusNoContent)
		return
	}
	if request.Method == http.MethodGet {
		if !exists {
			writer.WriteHeader(http.StatusNotFound)
			return
		}
		tags := []string{}
		if user.Tags != "" {
			tags = strings.Split(user.Tags, ",")
		}
		_ = json.NewEncoder(writer).Encode(map[string]any{"name": name, "tags": tags})
		return
	}
	var settings struct{ Password, Tags string }
	if err := json.NewDecoder(request.Body).Decode(&settings); err != nil {
		writer.WriteHeader(http.StatusBadRequest)
		return
	}
	user.Password, user.Tags = settings.Password, settings.Tags
	management.users[name] = user
	writeCreated(writer, exists)
}

func (management *ManagementServer) applyPermissions(writer http.ResponseWriter, request *http.Request, name string) {
	user, exists := management.users[name]
	if !exists || request.Method == http.MethodGet && user.Permissions == nil {
		writer.WriteHeader(http.StatusNotFound)
		return
	}
	if request.Method == http.MethodGet {
		_ = json.NewEncoder(writer).Encode(user.Permissions)
		return
	}
	granted := make(map[string]string)
	if err := json.NewDecoder(request.Body).Decode(&granted); err != nil {
		writer.WriteHeader(http.StatusBadRequest)
		return
	}
	replaced := user.Permissions != nil
	user.Permissions = granted
	management.users[name] = user
	writeCreated(writer, replaced)
}

func writeCreated(writer http.ResponseWriter, replaced bool) {
	if replaced {
		writer.WriteHeader(http.StatusNoContent)
		return
	}
	writer.WriteHeader(http.StatusCreated)
}
