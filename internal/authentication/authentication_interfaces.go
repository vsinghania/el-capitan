package authentication

import (
	"context"

	"github.com/vsinghania/workflow-engine/internal/tenant"
)

type IAuthenticator interface {
	AuthenticateTenant(context.Context, string) (tenant.TenantContext, error)
	AuthenticateOperator(context.Context, string) (OperatorIdentity, error)
}

type ITenantKeyService interface {
	CreateTenantKey(context.Context, tenant.TenantID, CreateKeyRequest) (IssuedKey, error)
	ListTenantKeys(context.Context, tenant.TenantID, KeyQuery) (KeyPage, error)
	RevokeTenantKey(context.Context, tenant.TenantID, tenant.APIKeyID) error
}

type IOperatorKeyService interface {
	CreateOperatorKey(context.Context, CreateKeyRequest) (IssuedKey, error)
	ListOperatorKeys(context.Context, KeyQuery) (KeyPage, error)
	RevokeOperatorKey(context.Context, OperatorKeyID) error
}

type ICredentialRepository interface {
	FindForAuthentication(context.Context, KeyClass, string) (StoredKey, error)
	Create(context.Context, KeyClass, StoredKey) (KeyMetadata, error)
	List(context.Context, KeyClass, tenant.TenantID, KeyQuery) ([]KeyMetadata, error)
	Revoke(context.Context, KeyClass, tenant.TenantID, string) error
}
