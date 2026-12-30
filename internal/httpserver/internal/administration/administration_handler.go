// Package administration exposes operator-only tenant and credential provisioning.
package administration

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/vsinghania/el-capitan/internal/authentication"
	httpauth "github.com/vsinghania/el-capitan/internal/httpserver/internal/authentication"
	"github.com/vsinghania/el-capitan/internal/provisioning"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

const tenantsPath = "/v1/admin/tenants"

type IObserver interface {
	ObserveAdministration(operation, outcome string)
}

// Services groups the operations that the administration routes expose.
type Services struct {
	Tenants      tenant.IService
	Provisioning provisioning.IService
	Keys         authentication.ITenantKeyService
}

type Handler struct {
	services Services
	auth     *httpauth.Middleware
	observer IObserver
}

func NewHandler(services Services, auth *httpauth.Middleware, observer IObserver) (*Handler, error) {
	if services.Tenants == nil || services.Provisioning == nil || services.Keys == nil || auth == nil || observer == nil {
		return nil, errors.New("administration requires tenant, provisioning and key services, authentication and metrics")
	}
	return &Handler{services: services, auth: auth, observer: observer}, nil
}

func (handler *Handler) RegisterRoutes(router chi.Router) {
	router = router.With(handler.auth.Operator)
	router.Post(tenantsPath, handler.createTenant)
	router.Get(tenantsPath, handler.listTenants)
	router.Get(tenantsPath+"/{id}", handler.getTenant)
	router.Patch(tenantsPath+"/{id}", handler.changeTenantStatus)
	router.Post(tenantsPath+"/{id}/broker-credentials/rotate", handler.rotateBrokerCredentials)
	router.Post(tenantsPath+"/{id}/api-keys", handler.createKey)
	router.Get(tenantsPath+"/{id}/api-keys", handler.listKeys)
	router.Delete(tenantsPath+"/{id}/api-keys/{key_id}", handler.revokeKey)
}

func (handler *Handler) createTenant(writer http.ResponseWriter, request *http.Request) {
	var body createTenantRequest
	if err := decodeBody(writer, request, &body, "name", "initial_api_key_name", "initial_api_key_can_read_broker_credentials"); err != nil {
		handler.fail(writer, request, "create_tenant", err)
		return
	}
	key, keyErr := idempotencyKey(request)
	initialKeyName, nameErr := body.initialKeyName()
	if err := errors.Join(keyErr, nameErr); err != nil {
		handler.fail(writer, request, "create_tenant", err)
		return
	}
	created, err := handler.services.Provisioning.CreateTenant(request.Context(), provisioning.CreateRequest{
		IdempotencyKey: key, Name: body.Name, InitialKeyName: initialKeyName,
		InitialKeyCanReadBrokerCredentials: body.InitialAPIKeyCanReadBrokerCredentials,
	})
	if err != nil {
		handler.fail(writer, request, "create_tenant", err)
		return
	}
	status, outcome := http.StatusOK, "replayed"
	if created.Created {
		status, outcome = http.StatusCreated, "created"
	}
	handler.observe(request, "create_tenant", outcome, created.Tenant.ID, created.InitialKeyID)
	writer.Header().Set("Location", tenantsPath+"/"+string(created.Tenant.ID))
	writeJSON(writer, status, toCreatedTenantResponse(created))
}

func (handler *Handler) changeTenantStatus(writer http.ResponseWriter, request *http.Request) {
	var body changeTenantRequest
	if err := decodeBody(writer, request, &body, "status"); err != nil {
		handler.fail(writer, request, "change_tenant_status", err)
		return
	}
	value, err := handler.services.Tenants.ChangeStatus(request.Context(), tenant.TenantID(request.PathValue("id")), tenant.Status(body.Status))
	if err != nil {
		handler.fail(writer, request, "change_tenant_status", err)
		return
	}
	handler.observe(request, "change_tenant_status", string(value.Status), value.ID, "")
	writeJSON(writer, http.StatusOK, toTenantResponse(value))
}

func (handler *Handler) rotateBrokerCredentials(writer http.ResponseWriter, request *http.Request) {
	owner := tenant.TenantID(request.PathValue("id"))
	brokerURL, err := handler.services.Provisioning.RotateBrokerCredentials(request.Context(), owner)
	if err != nil {
		handler.fail(writer, request, "rotate_broker_credentials", err)
		return
	}
	handler.observe(request, "rotate_broker_credentials", "rotated", owner, "")
	writeJSON(writer, http.StatusOK, rotatedCredentialsResponse{
		TenantID: owner, BrokerCredentials: brokerCredentialsResponse{URL: brokerURL},
	})
}

func (handler *Handler) listTenants(writer http.ResponseWriter, request *http.Request) {
	after, limit, err := pageQuery(request)
	if err != nil {
		handler.fail(writer, request, "list_tenants", err)
		return
	}
	page, err := handler.services.Tenants.List(request.Context(), tenant.Query{After: tenant.TenantID(after), Limit: limit})
	if err != nil {
		handler.fail(writer, request, "list_tenants", err)
		return
	}
	handler.observe(request, "list_tenants", "read", "", "")
	items := make([]tenantResponse, 0, len(page.Items))
	for _, item := range page.Items {
		items = append(items, toTenantResponse(item))
	}
	writeJSON(writer, http.StatusOK, pageResponse[tenantResponse]{Items: items, NextAfter: string(page.NextAfter)})
}

func (handler *Handler) getTenant(writer http.ResponseWriter, request *http.Request) {
	value, err := handler.services.Tenants.Get(request.Context(), tenant.TenantID(request.PathValue("id")))
	if err != nil {
		handler.fail(writer, request, "read_tenant", err)
		return
	}
	handler.observe(request, "read_tenant", "read", value.ID, "")
	writeJSON(writer, http.StatusOK, toTenantResponse(value))
}

func (handler *Handler) createKey(writer http.ResponseWriter, request *http.Request) {
	var body createKeyRequest
	if err := decodeBody(writer, request, &body, "name", "expires_at", "can_read_broker_credentials"); err != nil {
		handler.fail(writer, request, "create_key", err)
		return
	}
	owner := tenant.TenantID(request.PathValue("id"))
	issued, err := handler.services.Keys.CreateTenantKey(request.Context(), owner, authentication.CreateKeyRequest(body))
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
	page, err := handler.services.Keys.ListTenantKeys(request.Context(), owner, authentication.KeyQuery{After: after, Limit: limit})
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
	if err := handler.services.Keys.RevokeTenantKey(request.Context(), owner, key); err != nil {
		handler.fail(writer, request, "revoke_key", err)
		return
	}
	handler.observe(request, "revoke_key", "revoked", owner, string(key))
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(http.StatusNoContent)
}

func (handler *Handler) fail(writer http.ResponseWriter, request *http.Request, operation string, err error) {
	status, code, message := administrationError(err)
	response := errorResponse{Error: errorDetail{Code: code, Message: message}}
	var incomplete *provisioning.IncompleteError
	if errors.As(err, &incomplete) {
		response.TenantID = incomplete.TenantID
	}
	handler.observe(request, operation, code, response.TenantID, "")
	if status == http.StatusServiceUnavailable {
		writer.Header().Set("Retry-After", retryAfterSeconds)
	}
	writeJSON(writer, status, response)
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
