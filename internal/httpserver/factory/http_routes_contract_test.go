package factory

import (
	"encoding/json"
	"net/http"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/vsinghania/el-capitan/internal/authentication"
	"github.com/vsinghania/el-capitan/internal/execution"
	"github.com/vsinghania/el-capitan/internal/httpserver"
	"github.com/vsinghania/el-capitan/internal/httpserver/internal/administration"
	httpauth "github.com/vsinghania/el-capitan/internal/httpserver/internal/authentication"
	"github.com/vsinghania/el-capitan/internal/httpserver/internal/taskdefinitions"
	"github.com/vsinghania/el-capitan/internal/httpserver/internal/tasks"
	"github.com/vsinghania/el-capitan/internal/provisioning"
	"github.com/vsinghania/el-capitan/internal/schedule"
	"github.com/vsinghania/el-capitan/internal/task"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/internal/workflowdefinition"
	"github.com/vsinghania/el-capitan/internal/workflowrun"
)

// The registered routes, including HEAD, are exactly the documented operations.
func TestRoutesMatchOpenAPI(t *testing.T) {
	handler, err := HandlerFactory{
		Tasks:   TaskHandlerDependencies{TaskService: struct{ task.IService }{}, AttemptHistory: struct{ tasks.IExecutionInspection }{}},
		Workers: WorkerHandlerDependencies{ExecutionService: struct{ execution.IService }{}},
		TaskDefinitions: TaskDefinitionHandlerDependencies{Service: struct{ taskdefinition.IService }{}, RegistrationObserver: struct {
			taskdefinitions.IRegistrationObserver
		}{}},
		WorkflowDefinitions: WorkflowDefinitionHandlerDependencies{Service: struct{ workflowdefinition.IService }{}},
		WorkflowRuns:        WorkflowRunHandlerDependencies{Service: struct{ workflowrun.IService }{}},
		Schedules:           ScheduleHandlerDependencies{Service: struct{ schedule.IService }{}},
		Tenants:             TenantHandlerDependencies{ProvisioningService: struct{ provisioning.IService }{}},
		Administration: AdministrationHandlerDependencies{
			TenantService:       struct{ tenant.IService }{},
			ProvisioningService: struct{ provisioning.IService }{},
			KeyService: struct {
				authentication.ITenantKeyService
			}{},
			Observer: struct{ administration.IObserver }{},
		},
		Authentication: AuthenticationDependencies{Service: struct{ authentication.IAuthenticator }{}, Observer: struct{ httpauth.IObserver }{}},
		Readiness:      struct{ httpserver.IReadiness }{},
		Options:        httpserver.Options{RequestTimeout: time.Second, Metrics: ignoredMetrics{}},
	}.Build()
	if err != nil {
		t.Fatal(err)
	}

	methods := []string{http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete}
	parameter := regexp.MustCompile(`\{[^}]+\}`)
	routes := make(map[string]map[string]uintptr)
	visit := func(method, route string, handler http.Handler, _ ...func(http.Handler) http.Handler) error {
		if routes[route] == nil {
			routes[route] = make(map[string]uintptr)
		}
		routes[route][method] = reflect.ValueOf(handler).Pointer()
		return nil
	}
	if err := chi.Walk(handler.(chi.Routes), visit); err != nil {
		t.Fatal(err)
	}
	var served []string
	for route, handlers := range routes {
		// The fallback that answers 405 serves every method. No operation uses TRACE.
		fallback, hasFallback := handlers[http.MethodTrace]
		for method, handler := range handlers {
			if slices.Contains(methods, method) && !(hasFallback && handler == fallback) {
				served = append(served, method+" "+parameter.ReplaceAllString(route, "{}"))
			}
		}
	}

	documented := readDocumentedOperations(t, methods, parameter)
	for _, operation := range served {
		if !slices.Contains(documented, operation) {
			t.Errorf("%s is served but not documented in api/openapi.json", operation)
		}
	}
	for _, operation := range documented {
		if !slices.Contains(served, operation) {
			t.Errorf("%s is documented in api/openapi.json but not served", operation)
		}
	}
}

func readDocumentedOperations(t *testing.T, methods []string, parameter *regexp.Regexp) []string {
	t.Helper()
	raw, err := os.ReadFile("../../../api/openapi.json")
	if err != nil {
		t.Fatal(err)
	}
	var contract struct {
		Paths map[string]map[string]json.RawMessage `json:"paths"`
	}
	if err := json.Unmarshal(raw, &contract); err != nil {
		t.Fatal(err)
	}
	var operations []string
	for path, members := range contract.Paths {
		for member := range members {
			if method := strings.ToUpper(member); slices.Contains(methods, method) {
				operations = append(operations, method+" "+parameter.ReplaceAllString(path, "{}"))
			}
		}
	}
	return operations
}

type ignoredMetrics struct{}

func (ignoredMetrics) ObserveHTTP(string, int, time.Duration) {}

func (ignoredMetrics) Handler() http.Handler {
	return http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
}
