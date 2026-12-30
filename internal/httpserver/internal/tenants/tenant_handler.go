// Package tenants lets a tenant credential identify its own tenant and read the
// tenant's broker credentials.
package tenants

import (
	"errors"
	"net/http"

	"github.com/go-chi/chi/v5"
	httpauth "github.com/vsinghania/el-capitan/internal/httpserver/internal/authentication"
	"github.com/vsinghania/el-capitan/internal/provisioning"
)

type Handler struct {
	provisioningService provisioning.IService
	auth                *httpauth.Middleware
}

func NewHandler(provisioningService provisioning.IService, auth *httpauth.Middleware) (*Handler, error) {
	if provisioningService == nil || auth == nil {
		return nil, errors.New("tenant routes require a provisioning service and authentication")
	}
	return &Handler{provisioningService: provisioningService, auth: auth}, nil
}

func (handler *Handler) RegisterRoutes(router chi.Router) {
	// A suspended tenant can still read its status.
	router.With(handler.auth.TenantOfAnyStatus).Get("/v1/tenants/me", handler.getCurrentTenant)
	router.With(handler.auth.Tenant).Get("/v1/tenants/me/broker-credentials", handler.getBrokerCredentials)
}

func (handler *Handler) getCurrentTenant(writer http.ResponseWriter, request *http.Request) {
	current := httpauth.TenantIdentityFrom(request.Context())
	writeJSON(writer, http.StatusOK, currentTenantResponse{ID: current.TenantID, Status: current.Status})
}

func (handler *Handler) getBrokerCredentials(writer http.ResponseWriter, request *http.Request) {
	current := httpauth.TenantIdentityFrom(request.Context())
	brokerURL, err := handler.provisioningService.ReadBrokerCredentials(request.Context(), current)
	if err != nil {
		writeCredentialsError(writer, request, current, err)
		return
	}
	logCredentialsRead(request.Context(), current, "read", nil)
	writeJSON(writer, http.StatusOK, brokerCredentialsResponse{
		TenantID: current.TenantID, BrokerCredentials: brokerCredentials{URL: brokerURL},
	})
}
