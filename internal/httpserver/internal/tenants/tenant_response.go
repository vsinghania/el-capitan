package tenants

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/vsinghania/el-capitan/internal/authentication"
	httpauth "github.com/vsinghania/el-capitan/internal/httpserver/internal/authentication"
	"github.com/vsinghania/el-capitan/internal/provisioning"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

// retryAfterSeconds suggests a short wait before repeating a failed request.
const retryAfterSeconds = "1"

type currentTenantResponse struct {
	ID     tenant.TenantID `json:"id"`
	Status tenant.Status   `json:"status"`
}

type brokerCredentialsResponse struct {
	TenantID          tenant.TenantID   `json:"tenant_id"`
	BrokerCredentials brokerCredentials `json:"broker_credentials"`
}

type brokerCredentials struct {
	URL string `json:"url"`
}

type errorResponse struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value)
}

func writeCredentialsError(writer http.ResponseWriter, request *http.Request, current authentication.TenantIdentity, err error) {
	status, detail := credentialsError(err)
	logCredentialsRead(request.Context(), current, detail.Code, err)
	if status == http.StatusServiceUnavailable {
		writer.Header().Set("Retry-After", retryAfterSeconds)
	}
	writeJSON(writer, status, errorResponse{Error: detail})
}

func credentialsError(err error) (int, errorDetail) {
	switch {
	case errors.Is(err, provisioning.ErrCredentialsForbidden):
		return http.StatusForbidden, errorDetail{"permission_denied", "API key cannot read broker credentials"}
	case errors.Is(err, tenant.ErrSuspended):
		return http.StatusForbidden, errorDetail{httpauth.TenantSuspendedCode, httpauth.TenantSuspendedMessage}
	case errors.Is(err, provisioning.ErrCredentialsNotStored):
		return http.StatusConflict, errorDetail{"broker_credentials_not_stored", "an operator must rotate the tenant's broker credentials first"}
	case errors.Is(err, provisioning.ErrCredentialsPending):
		return http.StatusServiceUnavailable, errorDetail{"broker_credentials_pending", "broker credentials are being changed; repeat the request"}
	case errors.Is(err, provisioning.ErrBrokerNotConfigured):
		return http.StatusServiceUnavailable, errorDetail{"broker_not_configured", "broker provisioning is not configured"}
	case errors.Is(err, provisioning.ErrUnavailable), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return http.StatusServiceUnavailable, errorDetail{"temporarily_unavailable", "service temporarily unavailable"}
	default:
		return http.StatusInternalServerError, errorDetail{"internal_error", "internal operation failed"}
	}
}

// logCredentialsRead records who read credentials or was refused, never the
// credentials. An internal error includes a changed encryption key.
func logCredentialsRead(ctx context.Context, current authentication.TenantIdentity, outcome string, err error) {
	attributes := []any{"outcome", outcome, "tenant_id", current.TenantID, "api_key_id", current.APIKeyID}
	if outcome == "internal_error" {
		slog.ErrorContext(ctx, "broker credential read failed", append(attributes, "error", err)...)
		return
	}
	slog.InfoContext(ctx, "broker credential read processed", attributes...)
}
