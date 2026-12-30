package main

import (
	"time"

	"github.com/vsinghania/el-capitan/internal/authentication"
	"github.com/vsinghania/el-capitan/internal/provisioning"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

type cliTenant struct {
	ID        tenant.TenantID    `json:"id"`
	Name      string             `json:"name"`
	Status    tenant.Status      `json:"status"`
	CreatedAt time.Time          `json:"created_at"`
	Broker    *cliBrokerIdentity `json:"broker"`
}

type cliBrokerIdentity struct {
	Username            *string    `json:"username"`
	CredentialsIssuedAt *time.Time `json:"credentials_issued_at"`
	ChangePending       bool       `json:"change_pending"`
}

func toCLITenant(value tenant.Tenant) cliTenant {
	return cliTenant{
		ID: value.ID, Name: value.Name, Status: value.Status, CreatedAt: value.CreatedAt,
		Broker: (*cliBrokerIdentity)(value.Broker),
	}
}

// cliCreatedTenant matches the HTTP response. A replay has no credentials.
type cliCreatedTenant struct {
	Tenant            cliTenant             `json:"tenant"`
	APIKey            cliInitialKey         `json:"api_key"`
	BrokerCredentials *cliBrokerCredentials `json:"broker_credentials,omitempty"`
}

type cliInitialKey struct {
	ID  string `json:"id"`
	Key string `json:"key,omitempty"`
}

type cliBrokerCredentials struct {
	URL string `json:"url"`
}

func toCLICreatedTenant(created provisioning.CreatedTenant) cliCreatedTenant {
	output := cliCreatedTenant{
		Tenant: toCLITenant(created.Tenant),
		APIKey: cliInitialKey{ID: created.InitialKeyID, Key: created.APIKey},
	}
	if created.Created {
		output.BrokerCredentials = &cliBrokerCredentials{URL: created.BrokerURL}
	}
	return output
}

type cliKey struct {
	ID        string          `json:"id"`
	TenantID  tenant.TenantID `json:"tenant_id,omitempty"`
	Name      string          `json:"name"`
	CreatedAt time.Time       `json:"created_at"`
	ExpiresAt *time.Time      `json:"expires_at"`
	RevokedAt *time.Time      `json:"revoked_at"`

	// Operator keys never have this right.
	CanReadBrokerCredentials bool `json:"can_read_broker_credentials,omitempty"`
}

type cliIssuedKey struct {
	cliKey
	APIKey string `json:"api_key"`
}

type cliPage[T any] struct {
	Items     []T    `json:"items"`
	NextAfter string `json:"next_after,omitempty"`
}

func cliKeys(page authentication.KeyPage) cliPage[cliKey] {
	items := make([]cliKey, 0, len(page.Items))
	for _, item := range page.Items {
		items = append(items, cliKey(item))
	}
	return cliPage[cliKey]{Items: items, NextAfter: page.NextAfter}
}
