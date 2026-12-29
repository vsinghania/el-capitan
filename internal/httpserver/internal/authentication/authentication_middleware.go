// Package authentication authenticates HTTP requests before capability handlers run.
package authentication

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"

	"github.com/vsinghania/el-capitan/internal/authentication"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

// Handlers report a suspension found in their transaction with this error too.
const (
	TenantSuspendedCode    = "tenant_suspended"
	TenantSuspendedMessage = "tenant is suspended"
)

type IObserver interface {
	ObserveAuthentication(credentialClass, outcome string)
}

type Middleware struct {
	authenticator authentication.IAuthenticator
	observer      IObserver
}

type contextKey int

const (
	tenantKey contextKey = iota
	operatorKey
)

func NewMiddleware(authenticator authentication.IAuthenticator, observer IObserver) (*Middleware, error) {
	if authenticator == nil || observer == nil {
		return nil, errors.New("HTTP authentication requires a service and metrics")
	}
	return &Middleware{authenticator: authenticator, observer: observer}, nil
}

// Tenant admits requests of active tenants. Handlers that change work check the
// status again in their transaction.
func (middleware *Middleware) Tenant(next http.Handler) http.Handler {
	return middleware.authenticateTenant(next, tenant.Status.RequireActive)
}

// TenantOfAnyStatus also admits suspended tenants. It serves the worker
// protocol, which must settle accepted work, and tenant introspection.
func (middleware *Middleware) TenantOfAnyStatus(next http.Handler) http.Handler {
	return middleware.authenticateTenant(next, func(tenant.Status) error { return nil })
}

func (middleware *Middleware) authenticateTenant(next http.Handler, admit func(tenant.Status) error) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		principal, err := middleware.authenticator.AuthenticateTenant(request.Context(), bearerToken(request))
		if err == nil {
			err = admit(principal.Status)
		}
		if err != nil {
			middleware.reject(writer, request, "tenant", err)
			return
		}
		middleware.observer.ObserveAuthentication("tenant", "authenticated")
		slog.DebugContext(request.Context(), "tenant request authenticated", "tenant_id", principal.TenantID, "api_key_id", principal.APIKeyID)
		ctx := context.WithValue(request.Context(), tenantKey, principal)
		forwardAuthenticated(next, writer, request, ctx)
	})
}

func (middleware *Middleware) Operator(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		principal, err := middleware.authenticator.AuthenticateOperator(request.Context(), bearerToken(request))
		if err != nil {
			middleware.reject(writer, request, "operator", err)
			return
		}
		middleware.observer.ObserveAuthentication("operator", "authenticated")
		slog.DebugContext(request.Context(), "operator request authenticated", "operator_api_key_id", principal.APIKeyID)
		ctx := context.WithValue(request.Context(), operatorKey, principal)
		forwardAuthenticated(next, writer, request, ctx)
	})
}

func forwardAuthenticated(next http.Handler, writer http.ResponseWriter, request *http.Request, ctx context.Context) {
	authenticated := request.WithContext(ctx)
	authenticated.Header = request.Header.Clone()
	authenticated.Header.Del("Authorization")
	next.ServeHTTP(writer, authenticated)
}

func TenantFrom(ctx context.Context) tenant.TenantContext {
	return TenantIdentityFrom(ctx).TenantContext
}

func TenantIdentityFrom(ctx context.Context) authentication.TenantIdentity {
	principal, _ := ctx.Value(tenantKey).(authentication.TenantIdentity)
	return principal
}

func OperatorFrom(ctx context.Context) authentication.OperatorIdentity {
	principal, _ := ctx.Value(operatorKey).(authentication.OperatorIdentity)
	return principal
}

func bearerToken(request *http.Request) string {
	values := request.Header.Values("Authorization")
	if len(values) != 1 {
		return ""
	}
	scheme, token, found := strings.Cut(values[0], " ")
	if !found || !strings.EqualFold(scheme, "Bearer") || strings.ContainsAny(token, " \t\r\n,") {
		return ""
	}
	return token
}

func (middleware *Middleware) reject(writer http.ResponseWriter, request *http.Request, class string, err error) {
	writer.Header().Set("Cache-Control", "no-store")
	writer.Header().Set("Content-Type", "application/json")
	status, code, message := http.StatusUnauthorized, "unauthorized", "valid credentials are required"
	switch {
	case errors.Is(err, authentication.ErrUnauthorized):
		writer.Header().Set("WWW-Authenticate", "Bearer")
		middleware.observer.ObserveAuthentication(class, "rejected")
		slog.DebugContext(request.Context(), "API authentication rejected", "credential_class", class)
	case errors.Is(err, tenant.ErrSuspended):
		status, code, message = http.StatusForbidden, TenantSuspendedCode, TenantSuspendedMessage
		middleware.observer.ObserveAuthentication(class, "suspended")
		slog.DebugContext(request.Context(), "request of suspended tenant rejected", "credential_class", class)
	default:
		status, code, message = http.StatusServiceUnavailable, "temporarily_unavailable", "service temporarily unavailable"
		middleware.observer.ObserveAuthentication(class, "unavailable")
		slog.WarnContext(request.Context(), "API authentication unavailable", "credential_class", class, "error", "credential validation unavailable")
	}
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(map[string]map[string]string{"error": {"code": code, "message": message}})
}
