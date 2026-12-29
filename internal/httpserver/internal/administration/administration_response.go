package administration

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/vsinghania/el-capitan/internal/authentication"
	"github.com/vsinghania/el-capitan/internal/provisioning"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

// retryAfterSeconds suggests a short wait before repeating a failed request.
const retryAfterSeconds = "1"

type tenantResponse struct {
	ID        tenant.TenantID         `json:"id"`
	Name      string                  `json:"name"`
	Status    tenant.Status           `json:"status"`
	CreatedAt time.Time               `json:"created_at"`
	Broker    *brokerIdentityResponse `json:"broker"`
}

// brokerIdentityResponse never contains credentials.
type brokerIdentityResponse struct {
	Username            string     `json:"username"`
	CredentialsIssuedAt *time.Time `json:"credentials_issued_at"`
	ChangePending       bool       `json:"change_pending"`
}

func toTenantResponse(value tenant.Tenant) tenantResponse {
	return tenantResponse{
		ID: value.ID, Name: value.Name, Status: value.Status, CreatedAt: value.CreatedAt,
		Broker: (*brokerIdentityResponse)(value.Broker),
	}
}

type createdTenantResponse struct {
	Tenant            tenantResponse             `json:"tenant"`
	APIKey            initialKeyResponse         `json:"api_key"`
	BrokerCredentials *brokerCredentialsResponse `json:"broker_credentials,omitempty"`
}

type initialKeyResponse struct {
	ID  string `json:"id"`
	Key string `json:"key,omitempty"`
}

type brokerCredentialsResponse struct {
	URL string `json:"url"`
}

type rotatedCredentialsResponse struct {
	TenantID          tenant.TenantID           `json:"tenant_id"`
	BrokerCredentials brokerCredentialsResponse `json:"broker_credentials"`
}

// toCreatedTenantResponse omits the key and broker URL from a replay.
func toCreatedTenantResponse(created provisioning.CreatedTenant) createdTenantResponse {
	response := createdTenantResponse{
		Tenant: toTenantResponse(created.Tenant),
		APIKey: initialKeyResponse{ID: created.InitialKeyID, Key: created.APIKey},
	}
	if created.Created {
		response.BrokerCredentials = &brokerCredentialsResponse{URL: created.BrokerURL}
	}
	return response
}

type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// errorResponse names the reserved tenant when provisioning did not finish.
type errorResponse struct {
	Error    errorDetail     `json:"error"`
	TenantID tenant.TenantID `json:"tenant_id,omitempty"`
}

type keyResponse struct {
	ID        string          `json:"id"`
	TenantID  tenant.TenantID `json:"tenant_id"`
	Name      string          `json:"name"`
	CreatedAt time.Time       `json:"created_at"`
	ExpiresAt *time.Time      `json:"expires_at"`
	RevokedAt *time.Time      `json:"revoked_at"`
}

type issuedKeyResponse struct {
	keyResponse
	APIKey string `json:"api_key"`
}

type pageResponse[T any] struct {
	Items     []T    `json:"items"`
	NextAfter string `json:"next_after,omitempty"`
}

func writeJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value)
}

func administrationError(err error) (int, string, string) {
	switch {
	case errors.Is(err, tenant.ErrInvalid), errors.Is(err, authentication.ErrInvalid), errors.Is(err, provisioning.ErrInvalid):
		return http.StatusBadRequest, "invalid_input", "administrative request is invalid"
	case errors.Is(err, tenant.ErrNameTaken):
		return http.StatusConflict, "tenant_name_conflict", "tenant name is already registered"
	case errors.Is(err, provisioning.ErrIdempotencyConflict):
		return http.StatusConflict, "idempotency_conflict", "key already has different content"
	case errors.Is(err, tenant.ErrProvisioning):
		return http.StatusConflict, "tenant_provisioning", "tenant provisioning is incomplete"
	case errors.Is(err, provisioning.ErrBrokerUserConflict):
		return http.StatusConflict, "broker_user_conflict", "the tenant's broker username belongs to an unrelated user"
	case errors.Is(err, provisioning.ErrInProgress), errors.Is(err, provisioning.ErrAttemptLost):
		return http.StatusServiceUnavailable, "provisioning_in_progress", "another attempt is in progress; repeat the request"
	case errors.Is(err, provisioning.ErrBrokerNotConfigured):
		return http.StatusServiceUnavailable, "broker_not_configured", "broker provisioning is not configured"
	case errors.Is(err, provisioning.ErrWorkerQueuePolicy):
		return http.StatusServiceUnavailable, "broker_policy_missing", "the broker needs a longer acknowledgement timeout policy for worker queues"
	case errors.Is(err, provisioning.ErrBrokerUnavailable):
		return http.StatusServiceUnavailable, "broker_unavailable", "broker management is unavailable; repeat the request"
	case errors.Is(err, tenant.ErrNotFound), errors.Is(err, authentication.ErrNotFound):
		return http.StatusNotFound, "not_found", "tenant or credential not found"
	case errors.Is(err, errMediaType):
		return http.StatusUnsupportedMediaType, "unsupported_media_type", "use application/json"
	case errors.Is(err, errBodySize):
		return http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeded 4 KiB"
	case errors.Is(err, tenant.ErrUnavailable), errors.Is(err, authentication.ErrUnavailable), errors.Is(err, provisioning.ErrUnavailable),
		errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return http.StatusServiceUnavailable, "temporarily_unavailable", "service temporarily unavailable"
	default:
		return http.StatusInternalServerError, "internal_error", "internal operation failed"
	}
}
