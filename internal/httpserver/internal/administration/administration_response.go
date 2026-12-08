package administration

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/vsinghania/workflow-engine/internal/authentication"
	"github.com/vsinghania/workflow-engine/internal/tenant"
)

type tenantResponse struct {
	ID        tenant.TenantID `json:"id"`
	Name      string          `json:"name"`
	CreatedAt time.Time       `json:"created_at"`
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
	case errors.Is(err, tenant.ErrInvalid), errors.Is(err, authentication.ErrInvalid):
		return http.StatusBadRequest, "invalid_input", "administrative request is invalid"
	case errors.Is(err, tenant.ErrNameTaken):
		return http.StatusConflict, "tenant_name_conflict", "tenant name is already registered"
	case errors.Is(err, tenant.ErrNotFound), errors.Is(err, authentication.ErrNotFound):
		return http.StatusNotFound, "not_found", "tenant or credential not found"
	case errors.Is(err, errMediaType):
		return http.StatusUnsupportedMediaType, "unsupported_media_type", "use application/json"
	case errors.Is(err, errBodySize):
		return http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeded 4 KiB"
	case errors.Is(err, tenant.ErrUnavailable), errors.Is(err, authentication.ErrUnavailable),
		errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return http.StatusServiceUnavailable, "temporarily_unavailable", "service temporarily unavailable"
	default:
		return http.StatusInternalServerError, "internal_error", "internal operation failed"
	}
}
