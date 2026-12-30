//go:build integration

package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/tenant"
	"github.com/vsinghania/el-capitan/sdk/go"
)

func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &logs
}

func TestTenantReadsItsCurrentBrokerCredentials(t *testing.T) {
	fixture := newProvisioningFixture(t)
	logs := captureLogs(t)
	left := fixture.createReader(t, "left")
	right := runRegistryCLI[cliCreatedTenant](t, fixture.options, "tenant", "create", "--name", "right", "--idempotency-key", "right",
		"--initial-api-key-can-read-broker-credentials")

	requests, rows := len(fixture.management.Requests()), fixture.accountRows(t)
	for range 3 {
		for _, created := range []cliCreatedTenant{left, right} {
			current := fixture.readCredentials(t, created.APIKey.Key)
			if current.TenantID != created.Tenant.ID || current.BrokerCredentials.URL != created.BrokerCredentials.URL {
				t.Fatal("a tenant read other credentials than its own")
			}
			fixture.requireBrokerPassword(t, current.BrokerCredentials.URL)
		}
	}
	if len(fixture.management.Requests()) != requests || fixture.accountRows(t) != rows {
		t.Fatal("reading credentials changed the broker or the account")
	}

	rotated := fixture.rotate(t, left.Tenant.ID)
	if current := fixture.readCredentials(t, left.APIKey.Key); current != rotated {
		t.Fatal("the read did not return the credentials of the rotation")
	}
	fixture.requireBrokerPassword(t, rotated.BrokerCredentials.URL)
	if current := fixture.readCredentials(t, right.APIKey.Key); current.BrokerCredentials.URL != right.BrokerCredentials.URL {
		t.Fatal("the rotation affected another tenant")
	}

	// A replay has no credentials, and the right is part of the request.
	replay := fixture.send(t, http.MethodPost, adminTenantsPath, "left",
		`{"name":"left","initial_api_key_can_read_broker_credentials":true}`, http.StatusOK, nil)
	fixture.send(t, http.MethodPost, adminTenantsPath, "left", `{"name":"left"}`, http.StatusConflict, nil)
	listing := fixture.send(t, http.MethodGet, adminTenantsPath+"/"+string(left.Tenant.ID), "", "", http.StatusOK, nil)
	outputs := map[string]string{"replay": replay, "listing": listing, "logs": logs.String(), "accounts": fixture.accountRows(t)}
	for _, workerURL := range []string{left.BrokerCredentials.URL, right.BrokerCredentials.URL, rotated.BrokerCredentials.URL} {
		_, password := brokerIdentity(t, workerURL)
		for name, output := range outputs {
			if strings.Contains(output, password) || strings.Contains(output, hex.EncodeToString([]byte(password))) {
				t.Errorf("%s contains a broker password", name)
			}
		}
	}
	if !strings.Contains(outputs["logs"], `msg="broker credential read processed" outcome=read tenant_id=`+string(left.Tenant.ID)) {
		t.Error("the read was not recorded")
	}
}

func TestBrokerCredentialReadNeedsAnExplicitRight(t *testing.T) {
	fixture := newProvisioningFixture(t)
	created := fixture.create(t, "ordinary", http.StatusCreated)
	id := created.Tenant.ID
	path := adminTenantsPath + "/" + string(id)
	fixture.readFails(t, created.APIKey.Key, http.StatusForbidden, "permission_denied")
	fixture.readFails(t, fixture.operator, http.StatusUnauthorized, "unauthorized")
	fixture.readFails(t, "unknown", http.StatusUnauthorized, "unauthorized")

	ordinary := fixture.issueKey(t, id, `{"name":"ordinary"}`)
	reader := fixture.issueKey(t, id, `{"name":"reader","can_read_broker_credentials":true}`)
	expiring := fixture.issueKey(t, id, `{"name":"expiring","can_read_broker_credentials":true,"expires_at":"2099-01-01T00:00:00Z"}`)
	fromCLI := runRegistryCLI[cliIssuedKey](t, fixture.options, "api-key", "create", "--tenant-id", string(id), "--name", "cli",
		"--can-read-broker-credentials")
	if ordinary.CanReadBrokerCredentials || !reader.CanReadBrokerCredentials || !fromCLI.CanReadBrokerCredentials {
		t.Fatal("issued keys do not show the requested right")
	}
	fixture.readFails(t, ordinary.APIKey, http.StatusForbidden, "permission_denied")
	for _, key := range []cliIssuedKey{reader, expiring, fromCLI} {
		if fixture.readCredentials(t, key.APIKey).BrokerCredentials.URL != created.BrokerCredentials.URL {
			t.Fatalf("key %s read other credentials", key.Name)
		}
	}
	var keys cliPage[cliKey]
	fixture.send(t, http.MethodGet, path+"/api-keys", "", "", http.StatusOK, &keys)
	for _, key := range keys.Items {
		if key.CanReadBrokerCredentials != (key.Name == "reader" || key.Name == "expiring" || key.Name == "cli") {
			t.Errorf("listed key %s has right %t", key.Name, key.CanReadBrokerCredentials)
		}
	}
	fixture.send(t, http.MethodPost, path+"/api-keys", "", `{"name":"text","can_read_broker_credentials":"true"}`, http.StatusBadRequest, nil)
	if _, err := parseAdminCommand([]string{"operator-key", "create", "--name", "operator", "--can-read-broker-credentials"}); err == nil {
		t.Error("an operator key accepted the right")
	}

	integrationtest.ExecSQL(t, fixture.database, `UPDATE api_keys SET created_at = clock_timestamp() - interval '2 hours',
		expires_at = clock_timestamp() - interval '1 hour' WHERE id = ?`, expiring.ID)
	fixture.readFails(t, expiring.APIKey, http.StatusUnauthorized, "unauthorized")
	fixture.send(t, http.MethodDelete, path+"/api-keys/"+fromCLI.ID, "", "", http.StatusNoContent, nil)
	fixture.readFails(t, fromCLI.APIKey, http.StatusUnauthorized, "unauthorized")

	fixture.send(t, http.MethodPatch, path, "", `{"status":"suspended"}`, http.StatusOK, nil)
	fixture.readFails(t, reader.APIKey, http.StatusForbidden, "tenant_suspended")
	fixture.send(t, http.MethodPatch, path, "", `{"status":"active"}`, http.StatusOK, nil)
	fixture.readCredentials(t, reader.APIKey)
}

func TestBrokerCredentialReadWaitsForAnUnfinishedRotation(t *testing.T) {
	fixture := newProvisioningFixture(t)
	created := fixture.createReader(t, "rotating")
	id, key := created.Tenant.ID, created.APIKey.Key
	for _, fault := range []struct {
		method, path string
		kind         integrationtest.Fault
	}{
		{http.MethodPut, "/api/users/", integrationtest.LoseResponse},
		{http.MethodDelete, "/api/connections/", integrationtest.RejectRequest},
	} {
		fixture.management.OpenConnections(currentUsername(fixture.readTenant(t, id)), 1)
		fixture.management.SetFault(faultFor(fault.method, fault.path, fault.kind))
		fixture.rotationFails(t, id)
		fixture.readFails(t, key, http.StatusServiceUnavailable, "broker_credentials_pending")
	}
	fixture.management.SetFault(nil)
	rotated := fixture.rotate(t, id)
	if fixture.readCredentials(t, key) != rotated {
		t.Fatal("recovery stored other credentials than it returned")
	}
	fixture.requireBrokerPassword(t, rotated.BrokerCredentials.URL)

	// Only the attempt that activated the tenant stores its password.
	fixture.management.SetFault(faultFor(http.MethodPut, "/api/permissions/", integrationtest.LoseResponse))
	const body = `{"name":"resumed","initial_api_key_can_read_broker_credentials":true}`
	fixture.send(t, http.MethodPost, adminTenantsPath, "resumed", body, http.StatusServiceUnavailable, nil)
	fixture.management.SetFault(nil)
	resumed := fixture.createReader(t, "resumed")
	if fixture.readCredentials(t, resumed.APIKey.Key).BrokerCredentials.URL != resumed.BrokerCredentials.URL {
		t.Fatal("a resumed creation stored other credentials than it returned")
	}
}

func TestBrokerCredentialsOfOlderTenantsNeedARotation(t *testing.T) {
	fixture := newProvisioningFixture(t)
	integrationtest.ExecSQL(t, fixture.database, "INSERT INTO tenants (id, name, status) VALUES ('manual', 'manual', 'active')")
	older := fixture.create(t, "older", http.StatusCreated)
	integrationtest.ExecSQL(t, fixture.database, "UPDATE tenant_broker_accounts SET current_password_ciphertext = NULL")
	users := len(fixture.management.Users())
	for _, id := range []tenant.TenantID{"manual", older.Tenant.ID} {
		key := fixture.issueKey(t, id, `{"name":"reader","can_read_broker_credentials":true}`).APIKey
		fixture.readFails(t, key, http.StatusConflict, "broker_credentials_not_stored")
		if len(fixture.management.Users()) != users {
			t.Fatal("a refused read changed the broker")
		}
		rotated := fixture.rotate(t, id)
		if fixture.readCredentials(t, key) != rotated {
			t.Fatal("the rotation did not store its credentials")
		}
		users = len(fixture.management.Users())
	}
}

func TestStoredBrokerCredentialsBelongToOneKeyAndTenant(t *testing.T) {
	fixture := newProvisioningFixture(t)
	left, right := fixture.createReader(t, "left"), fixture.createReader(t, "right")
	_, password := brokerIdentity(t, left.BrokerCredentials.URL)
	logs := captureLogs(t)

	t.Run("another encryption key", func(t *testing.T) {
		t.Setenv("BROKER_CREDENTIALS_ENCRYPTION_KEY", strings.Repeat("0b", 32))
		other := fixture
		other.server = registryTestServer(t, fixture.database)
		other.readFails(t, left.APIKey.Key, http.StatusInternalServerError, "internal_error")
		if rotated := other.rotate(t, right.Tenant.ID); other.readCredentials(t, right.APIKey.Key) != rotated {
			t.Fatal("a rotation did not recover from the changed key")
		}
	})
	fixture.readCredentials(t, left.APIKey.Key)

	integrationtest.ExecSQL(t, fixture.database, `UPDATE tenant_broker_accounts SET current_password_ciphertext =
		(SELECT current_password_ciphertext FROM tenant_broker_accounts WHERE tenant_id = ?) WHERE tenant_id = ?`, left.Tenant.ID, right.Tenant.ID)
	fixture.readFails(t, right.APIKey.Key, http.StatusInternalServerError, "internal_error")
	if output := logs.String(); !strings.Contains(output, "level=ERROR msg=\"broker credential read failed\"") || strings.Contains(output, password) {
		t.Fatal("the failure was not recorded or its record contains the password")
	}

	clearProvisioningSettings(t)
	fixture.server = registryTestServer(t, fixture.database)
	fixture.readFails(t, left.APIKey.Key, http.StatusServiceUnavailable, "broker_not_configured")
}

// Every successful read returns a complete generation that was current at some
// time, never the username of one with the password of another.
func TestConcurrentRotationAndBrokerCredentialReads(t *testing.T) {
	fixture := newProvisioningFixture(t)
	created := fixture.createReader(t, "raced")
	client := registryTestClient(t, fixture.server.URL, created.APIKey.Key)
	stop := make(chan struct{})
	reads := make(chan string, 4096)
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				response, err := getBrokerCredentialsOnce(t, fixture.server.URL, created.APIKey.Key)
				if err != nil {
					t.Error(err)
					return
				}
				if response != "" {
					select {
					case reads <- response:
					default:
					}
				}
			}
		})
	}
	issued := map[string]bool{created.BrokerCredentials.URL: true}
	latest := ""
	for range 3 {
		latest = fixture.rotate(t, created.Tenant.ID).BrokerCredentials.URL
		issued[latest] = true
	}
	close(stop)
	readers.Wait()
	close(reads)
	if len(reads) == 0 {
		t.Fatal("no read succeeded")
	}
	for workerURL := range reads {
		if !issued[workerURL] {
			t.Fatal("a read returned credentials that were never issued")
		}
	}
	current, err := client.GetBrokerCredentials(t.Context())
	if err != nil || current.BrokerCredentials.URL != latest {
		t.Fatalf("the last rotation is not current: %v", err)
	}
	fixture.requireBrokerPassword(t, latest)
}

// getBrokerCredentialsOnce returns an empty URL while a rotation is unfinished.
func getBrokerCredentialsOnce(t *testing.T, endpoint, key string) (string, error) {
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, endpoint+brokerCredentialsPath, nil)
	if err != nil {
		return "", err
	}
	request.Header.Set("Authorization", "Bearer "+key)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusOK:
		var credentials elcapitan.TenantBrokerCredentials
		err := json.NewDecoder(response.Body).Decode(&credentials)
		return credentials.BrokerCredentials.URL, err
	case http.StatusServiceUnavailable:
		return "", nil
	default:
		return "", errors.New("concurrent read returned " + response.Status)
	}
}
