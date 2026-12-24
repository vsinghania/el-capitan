//go:build integration

// Package integrationtest provides fixtures shared by the tagged integration suites.
package integrationtest

import (
	"crypto/rand"
	"strings"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/authentication"
	authenticationServiceFactory "github.com/vsinghania/el-capitan/internal/authentication/factory"
	"github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
	"github.com/vsinghania/el-capitan/internal/taskdefinition"
	taskDefinitionServiceFactory "github.com/vsinghania/el-capitan/internal/taskdefinition/factory"
	"github.com/vsinghania/el-capitan/internal/tenant"
	tenantServiceFactory "github.com/vsinghania/el-capitan/internal/tenant/factory"
)

type Actor struct {
	Scope tenant.TenantContext
	Key   string
}

func NewActor(t *testing.T, database *postgres.Database, name string) Actor {
	t.Helper()
	service, err := tenantServiceFactory.NewPostgresService(database)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := service.Create(t.Context(), name)
	if err != nil {
		t.Fatal(err)
	}
	credentials, err := authenticationServiceFactory.NewPostgresService(database)
	if err != nil {
		t.Fatal(err)
	}
	issued, err := credentials.CreateTenantKey(t.Context(), owner.ID, authentication.CreateKeyRequest{Name: name})
	if err != nil {
		t.Fatal(err)
	}
	return Actor{Scope: tenant.TenantContext{TenantID: owner.ID}, Key: issued.Token}
}

type Contract struct {
	Name         string
	Policy       taskpolicy.Policy
	InputSchema  []byte
	OutputSchema []byte
}

// DefinitionService constructs the registry used to seed test contracts.
func DefinitionService(t *testing.T, database *postgres.Database) taskdefinition.IService {
	t.Helper()
	service, err := taskDefinitionServiceFactory.NewPostgresService(database, taskdefinition.Options{
		Defaults: taskpolicy.DefaultPolicy(), Limits: taskpolicy.DefaultPolicyLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func RegisterDefinition(t *testing.T, service taskdefinition.IService, scope tenant.TenantContext, contract Contract) taskdefinition.Version {
	t.Helper()
	policy := contract.Policy
	var taskTimeout *time.Duration
	if policy.TaskTimeout != 0 {
		taskTimeout = &policy.TaskTimeout
	}
	version, _, err := service.Register(t.Context(), scope, taskdefinition.RegisterRequest{
		Key: contract.Name, Name: contract.Name, InputSchema: contract.InputSchema, OutputSchema: contract.OutputSchema,
		Policy: taskpolicy.Overrides{
			MaxAttempts: &policy.MaxAttempts, AttemptTimeout: &policy.AttemptTimeout,
			RetryBase: &policy.RetryBase, RetryCap: &policy.RetryCap,
			TaskTimeout: taskTimeout,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return version
}

func TaskName() string {
	return "test.phase3_" + strings.ToLower(rand.Text())
}

func DefaultContract(taskType string) Contract {
	return Contract{
		Name: taskType, Policy: taskpolicy.DefaultPolicy(),
		InputSchema:  []byte(`{"type":"object"}`),
		OutputSchema: []byte(`{"type":"object","required":["sum"],"properties":{"sum":{"type":"integer"}}}`),
	}
}
