//go:build integration

package main

import (
	"testing"

	"github.com/vsinghania/workflow-engine/internal/integrationtest"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/taskdefinition"
	"github.com/vsinghania/workflow-engine/internal/tenant"
)

type integrationActor struct {
	scope tenant.TenantContext
	key   string
}

func newIntegrationActor(t *testing.T, database *postgres.Database, name string) integrationActor {
	t.Helper()
	actor := integrationtest.NewActor(t, database, name)
	return integrationActor{scope: actor.Scope, key: actor.Key}
}

type integrationContract = integrationtest.Contract

func testDefinitionService(t *testing.T, database *postgres.Database) taskdefinition.IService {
	t.Helper()
	return integrationtest.DefinitionService(t, database)
}

func registerIntegrationDefinition(t *testing.T, service taskdefinition.IService, scope tenant.TenantContext, contract integrationContract) taskdefinition.Version {
	t.Helper()
	return integrationtest.RegisterDefinition(t, service, scope, contract)
}
