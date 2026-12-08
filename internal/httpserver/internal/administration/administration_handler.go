// Package administration exposes operator-only tenant and credential provisioning.
package administration

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/vsinghania/workflow-engine/internal/authentication"
	httpauth "github.com/vsinghania/workflow-engine/internal/httpserver/internal/authentication"
	"github.com/vsinghania/workflow-engine/internal/tenant"
)

const tenantsPath = "/v1/admin/tenants"

type IObserver interface {
	ObserveAdministration(operation, outcome string)
}

type Handler struct {
	tenants  tenant.IService
	keys     authentication.ITenantKeyService
	auth     *httpauth.Middleware
	observer IObserver
}

func NewHandler(tenants tenant.IService, keys authentication.ITenantKeyService, auth *httpauth.Middleware, observer IObserver) (*Handler, error) {
	if tenants == nil || keys == nil || auth == nil || observer == nil {
		return nil, errors.New("administration requires tenant and key services, authentication and metrics")
	}
	return &Handler{tenants: tenants, keys: keys, auth: auth, observer: observer}, nil
}

func (handler *Handler) RegisterRoutes(router chi.Router) {
	router = router.With(handler.auth.Operator)
	router.Post(tenantsPath, handler.createTenant)
	router.Get(tenantsPath, handler.listTenants)
	router.Get(tenantsPath+"/{id}", handler.getTenant)
	router.Post(tenantsPath+"/{id}/api-keys", handler.createKey)
	router.Get(tenantsPath+"/{id}/api-keys", handler.listKeys)
	router.Delete(tenantsPath+"/{id}/api-keys/{key_id}", handler.revokeKey)
}

func (handler *Handler) createTenant(writer http.ResponseWriter, request *http.Request) {
	var body createTenantRequest
	if err := decodeBody(writer, request, &body, "name"); err != nil {
		handler.fail(writer, request, "create_tenant", err)
		return
	}
	value, err := handler.tenants.Create(request.Context(), body.Name)
	if err != nil {
		handler.fail(writer, request, "create_tenant", err)
		return
	}
	handler.observe(request, "create_tenant", "created", value.ID, "")
	writer.Header().Set("Location", tenantsPath+"/"+string(value.ID))
	writeJSON(writer, http.StatusCreated, tenantResponse(value))
}

func (handler *Handler) listTenants(writer http.ResponseWriter, request *http.Request) {
	after, limit, err := pageQuery(request)
	if err != nil {
		handler.fail(writer, request, "list_tenants", err)
		return
	}
	page, err := handler.tenants.List(request.Context(), tenant.Query{After: tenant.TenantID(after), Limit: limit})
	if err != nil {
		handler.fail(writer, request, "list_tenants", err)
		return
	}
	handler.observe(request, "list_tenants", "read", "", "")
	items := make([]tenantResponse, 0, len(page.Items))
	for _, item := range page.Items {
		items = append(items, tenantResponse(item))
	}
	writeJSON(writer, http.StatusOK, pageResponse[tenantResponse]{Items: items, NextAfter: string(page.NextAfter)})
}

func (handler *Handler) getTenant(writer http.ResponseWriter, request *http.Request) {
	value, err := handler.tenants.Get(request.Context(), tenant.TenantID(request.PathValue("id")))
	if err != nil {
		handler.fail(writer, request, "read_tenant", err)
		return
	}
	handler.observe(request, "read_tenant", "read", value.ID, "")
	writeJSON(writer, http.StatusOK, tenantResponse(value))
}

func (handler *Handler) createKey(writer http.ResponseWriter, request *http.Request) {
	var body createKeyRequest
	if err := decodeBody(writer, request, &body, "name", "expires_at"); err != nil {
		handler.fail(writer, request, "create_key", err)
		return
	}
	owner := tenant.TenantID(request.PathValue("id"))
	issued, err := handler.keys.CreateTenantKey(request.Context(), owner, authentication.CreateKeyRequest(body))
	if err != nil {
		handler.fail(writer, request, "create_key", err)
		return
	}
	handler.observe(request, "create_key", "created", owner, issued.Metadata.ID)
	writeJSON(writer, http.StatusCreated, issuedKeyResponse{keyResponse: keyResponse(issued.Metadata), APIKey: issued.Token})
}

func (handler *Handler) listKeys(writer http.ResponseWriter, request *http.Request) {
	after, limit, err := pageQuery(request)
	if err != nil {
		handler.fail(writer, request, "list_keys", err)
		return
	}
	owner := tenant.TenantID(request.PathValue("id"))
	page, err := handler.keys.ListTenantKeys(request.Context(), owner, authentication.KeyQuery{After: after, Limit: limit})
	if err != nil {
		handler.fail(writer, request, "list_keys", err)
		return
	}
	handler.observe(request, "list_keys", "read", owner, "")
	items := make([]keyResponse, 0, len(page.Items))
	for _, item := range page.Items {
		items = append(items, keyResponse(item))
	}
	writeJSON(writer, http.StatusOK, pageResponse[keyResponse]{Items: items, NextAfter: page.NextAfter})
}

func (handler *Handler) revokeKey(writer http.ResponseWriter, request *http.Request) {
	owner := tenant.TenantID(request.PathValue("id"))
	key := tenant.APIKeyID(request.PathValue("key_id"))
	if err := handler.keys.RevokeTenantKey(request.Context(), owner, key); err != nil {
		handler.fail(writer, request, "revoke_key", err)
		return
	}
	handler.observe(request, "revoke_key", "revoked", owner, string(key))
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(http.StatusNoContent)
}

func (handler *Handler) fail(writer http.ResponseWriter, request *http.Request, operation string, err error) {
	status, code, message := administrationError(err)
	handler.observe(request, operation, code, "", "")
	writeJSON(writer, status, map[string]map[string]string{"error": {"code": code, "message": message}})
}

func (handler *Handler) observe(request *http.Request, operation, outcome string, owner tenant.TenantID, key string) {
	handler.observer.ObserveAdministration(operation, outcome)
	logLevel := slog.LevelInfo
	if outcome == "read" {
		logLevel = slog.LevelDebug
	}
	slog.Log(request.Context(), logLevel, "administrative request processed",
		"operation", operation, "outcome", outcome,
		"operator_api_key_id", httpauth.OperatorFrom(request.Context()).APIKeyID, "tenant_id", owner, "api_key_id", key)
}
