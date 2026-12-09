//go:build integration

package main

import (
	"testing"

	"github.com/vsinghania/workflow-engine/internal/authentication"
	authenticationServiceFactory "github.com/vsinghania/workflow-engine/internal/authentication/factory"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/task/taskpolicy"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	taskDefinitionServiceFactory "github.com/vsinghania/workflow-engine/internal/taskdefinition/factory"
	"github.com/vsinghania/workflow-engine/internal/tenant"
	tenantServiceFactory "github.com/vsinghania/workflow-engine/internal/tenant/factory"
)

type integrationActor struct {
	scope tenant.TenantContext
	key   string
}

func newIntegrationActor(t *testing.T, database *postgres.Database, name string) integrationActor {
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
	return integrationActor{scope: tenant.TenantContext{TenantID: owner.ID}, key: issued.Token}
}

type integrationContract struct {
	Name         string
	Policy       taskpolicy.Policy
	InputSchema  []byte
	OutputSchema []byte
}

func testDefinitionService(t *testing.T, database *postgres.Database) taskdefinition.IService {
	t.Helper()
	service, err := taskDefinitionServiceFactory.NewPostgresService(database, taskdefinition.Options{
		Defaults: taskpolicy.DefaultPolicy(), Limits: taskpolicy.DefaultPolicyLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func registerIntegrationDefinition(t *testing.T, service taskdefinition.IService, scope tenant.TenantContext, contract integrationContract) taskdefinition.Version {
	t.Helper()
	policy := contract.Policy
	version, _, err := service.Register(t.Context(), scope, taskdefinition.RegisterRequest{
		Key: contract.Name, Name: contract.Name, InputSchema: contract.InputSchema, OutputSchema: contract.OutputSchema,
		Policy: taskpolicy.Overrides{
			MaxAttempts: &policy.MaxAttempts, AttemptTimeout: &policy.AttemptTimeout,
			RetryBase: &policy.RetryBase, RetryCap: &policy.RetryCap,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return version
}
