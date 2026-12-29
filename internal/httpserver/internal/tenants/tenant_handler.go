// Package tenants lets a tenant credential identify its own tenant.
package tenants

import (
	"encoding/json"
	"net/http"

	"github.com/go-chi/chi/v5"
	httpauth "github.com/vsinghania/el-capitan/internal/httpserver/internal/authentication"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

type Handler struct {
	auth *httpauth.Middleware
}

func NewHandler(auth *httpauth.Middleware) *Handler {
	return &Handler{auth: auth}
}

func (handler *Handler) RegisterRoutes(router chi.Router) {
	// A suspended tenant can still read its status.
	router.With(handler.auth.TenantOfAnyStatus).Get("/v1/tenants/me", handler.getCurrentTenant)
}

type currentTenantResponse struct {
	ID     tenant.TenantID `json:"id"`
	Status tenant.Status   `json:"status"`
}

func (handler *Handler) getCurrentTenant(writer http.ResponseWriter, request *http.Request) {
	current := httpauth.TenantIdentityFrom(request.Context())
	writer.Header().Set("Content-Type", "application/json")
	writer.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(writer).Encode(currentTenantResponse{ID: current.TenantID, Status: current.Status})
}
