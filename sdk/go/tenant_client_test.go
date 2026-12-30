package elcapitan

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

func TestGetBrokerCredentialsReadsTheAuthenticatedTenant(t *testing.T) {
	client := newDefinitionTestClient(t)
	client.httpClient.Transport = definitionRoundTripper(func(request *http.Request) (*http.Response, error) {
		if request.Method != http.MethodGet || request.URL.Path != "/api/v1/tenants/me/broker-credentials" || request.URL.RawQuery != "" {
			t.Fatalf("unexpected request %s %s", request.Method, request.URL)
		}
		return definitionTestResponse(http.StatusOK, `{"tenant_id":"tenant-1","broker_credentials":{"url":"amqps://user:secret@broker.example/","future":true}}`), nil
	})
	credentials, err := client.GetBrokerCredentials(t.Context())
	expected := TenantBrokerCredentials{TenantID: "tenant-1", BrokerCredentials: BrokerCredentials{URL: "amqps://user:secret@broker.example/"}}
	if err != nil || credentials != expected {
		t.Fatalf("broker credentials were read incorrectly: %v", err)
	}
}
