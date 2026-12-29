//go:build integration

package integrationtest

import (
	"context"

	"github.com/vsinghania/el-capitan/internal/provisioning"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

// acceptingBroker activates tenants of tests that supply broker access
// themselves or never use the broker.
type acceptingBroker struct{}

func (acceptingBroker) CheckWorkerQueuePolicy(context.Context, tenant.TenantID) error { return nil }

func (acceptingBroker) UserExists(context.Context, string) (bool, error) { return false, nil }

func (acceptingBroker) ApplyUser(context.Context, provisioning.BrokerUser) error { return nil }

func (acceptingBroker) CloseConnections(context.Context, string) error { return nil }

func (acceptingBroker) WorkerURL(string, string) string { return "" }
