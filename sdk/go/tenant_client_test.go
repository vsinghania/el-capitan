package workflow

import (
	"net/http"
	"testing"
)

func TestGetCurrentTenantReadsTheAuthenticatedTenant(t *testing.T) {
	client := newDefinitionTestClient(t)
	client.httpClient.Transport = definitionRoundTripper(func(request *http.Request) (*http.Response, error) {
		if request.Method != http.MethodGet || request.URL.Path != "/api/v1/tenants/me" || request.URL.RawQuery != "" {
			t.Fatalf("unexpected request %s %s", request.Method, request.URL)
		}
		return definitionTestResponse(http.StatusOK, `{"id":"tenant-1","status":"suspended","future":true}`), nil
	})
	current, err := client.GetCurrentTenant(t.Context())
	if err != nil || current != (CurrentTenant{ID: "tenant-1", Status: TenantSuspended}) {
		t.Fatalf("current tenant = %+v, %v", current, err)
	}
}
