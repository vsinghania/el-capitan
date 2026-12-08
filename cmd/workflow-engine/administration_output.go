package main

import (
	"time"

	"github.com/vsinghania/workflow-engine/internal/authentication"
	"github.com/vsinghania/workflow-engine/internal/tenant"
)

type cliTenant struct {
	ID        tenant.TenantID `json:"id"`
	Name      string          `json:"name"`
	CreatedAt time.Time       `json:"created_at"`
}

type cliKey struct {
	ID        string          `json:"id"`
	TenantID  tenant.TenantID `json:"tenant_id,omitempty"`
	Name      string          `json:"name"`
	CreatedAt time.Time       `json:"created_at"`
	ExpiresAt *time.Time      `json:"expires_at"`
	RevokedAt *time.Time      `json:"revoked_at"`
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
