//go:build integration

package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

const (
	adminTenantsPath      = "/v1/admin/tenants"
	brokerCredentialsPath = "/v1/tenants/me/broker-credentials"
)

type provisioningError struct {
	Error struct {
		Code string `json:"code"`
	} `json:"error"`
	TenantID tenant.TenantID `json:"tenant_id"`
}

type rotatedCredentials struct {
	TenantID          tenant.TenantID `json:"tenant_id"`
	BrokerCredentials struct {
		URL string `json:"url"`
	} `json:"broker_credentials"`
}

type provisioningFixture struct {
	management *integrationtest.ManagementServer
	database   *postgres.Database
	options    postgres.Options
	server     *httptest.Server
	operator   string
}

func newProvisioningFixture(t *testing.T) provisioningFixture {
	t.Helper()
	management := useManagementServer(t)
	database, options := postgrestest.New(t, true)
	operator := runRegistryCLI[cliIssuedKey](t, options, "operator-key", "create", "--name", "operator")
	return provisioningFixture{
		management: management, database: database, options: options,
		server: registryTestServer(t, database), operator: operator.APIKey,
	}
}

func (fixture provisioningFixture) send(t *testing.T, method, path, key, body string, status int, target any) string {
	t.Helper()
	raw, headers := registryHTTP(t, fixture.server.URL, method, path, fixture.operator, key, body, status)
	if headers.Get("Cache-Control") != "no-store" {
		t.Fatalf("%s %s HTTP %d may be cached", method, path, status)
	}
	if status == http.StatusServiceUnavailable && headers.Get("Retry-After") == "" {
		t.Fatalf("%s %s does not say when to retry", method, path)
	}
	if target != nil {
		if err := json.Unmarshal([]byte(raw), target); err != nil {
			t.Fatal(err)
		}
	}
	return raw
}

func (fixture provisioningFixture) create(t *testing.T, name string, status int) cliCreatedTenant {
	t.Helper()
	var created cliCreatedTenant
	fixture.send(t, http.MethodPost, adminTenantsPath, name, `{"name":"`+name+`"}`, status, &created)
	return created
}

func (fixture provisioningFixture) createFails(t *testing.T, name string, status int, code string) tenant.TenantID {
	t.Helper()
	var failure provisioningError
	fixture.send(t, http.MethodPost, adminTenantsPath, name, `{"name":"`+name+`"}`, status, &failure)
	if failure.Error.Code != code {
		t.Fatalf("creation of %s failed with %q, want %q", name, failure.Error.Code, code)
	}
	return failure.TenantID
}

func (fixture provisioningFixture) readTenant(t *testing.T, id tenant.TenantID) cliTenant {
	t.Helper()
	var value cliTenant
	fixture.send(t, http.MethodGet, adminTenantsPath+"/"+string(id), "", "", http.StatusOK, &value)
	return value
}

func (fixture provisioningFixture) count(t *testing.T, query string, arguments ...any) int64 {
	t.Helper()
	var count int64
	if err := fixture.database.ORM().Raw(query, arguments...).Row().Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func (fixture provisioningFixture) createReader(t *testing.T, name string) cliCreatedTenant {
	t.Helper()
	var created cliCreatedTenant
	fixture.send(t, http.MethodPost, adminTenantsPath, name,
		`{"name":"`+name+`","initial_api_key_can_read_broker_credentials":true}`, http.StatusCreated, &created)
	return created
}

func (fixture provisioningFixture) issueKey(t *testing.T, owner tenant.TenantID, body string) cliIssuedKey {
	t.Helper()
	var issued cliIssuedKey
	fixture.send(t, http.MethodPost, adminTenantsPath+"/"+string(owner)+"/api-keys", "", body, http.StatusCreated, &issued)
	return issued
}

func (fixture provisioningFixture) readCredentials(t *testing.T, key string) rotatedCredentials {
	t.Helper()
	fixture.operator = key
	var current rotatedCredentials
	fixture.send(t, http.MethodGet, brokerCredentialsPath, "", "", http.StatusOK, &current)
	return current
}

func (fixture provisioningFixture) readFails(t *testing.T, key string, status int, code string) {
	t.Helper()
	fixture.operator = key
	var failure provisioningError
	raw := fixture.send(t, http.MethodGet, brokerCredentialsPath, "", "", status, &failure)
	if failure.Error.Code != code || strings.Contains(raw, "amqp") {
		t.Fatalf("read failed with %q, want %q", failure.Error.Code, code)
	}
}

func (fixture provisioningFixture) accountRows(t *testing.T) string {
	t.Helper()
	var rows string
	if err := fixture.database.ORM().Raw("SELECT json_agg(a ORDER BY tenant_id)::text FROM tenant_broker_accounts a").Row().Scan(&rows); err != nil {
		t.Fatal(err)
	}
	return rows
}

func brokerIdentity(t *testing.T, workerURL string) (string, string) {
	t.Helper()
	address, err := url.Parse(workerURL)
	if err != nil {
		t.Fatal("worker URL is invalid")
	}
	password, _ := address.User.Password()
	if address.User.Username() == "" || password == "" {
		t.Fatal("worker URL has no credentials")
	}
	return address.User.Username(), password
}

func currentUsername(value cliTenant) string {
	if value.Broker == nil || value.Broker.Username == nil {
		return ""
	}
	return *value.Broker.Username
}

func (fixture provisioningFixture) requireBrokerPassword(t *testing.T, workerURL string) {
	t.Helper()
	username, password := brokerIdentity(t, workerURL)
	user, exists := fixture.management.Users()[username]
	if !exists || user.Password != password || user.Tags != "" || len(user.Permissions) != 3 {
		t.Fatalf("broker user %s does not match the returned credentials", username)
	}
}

func faultFor(wantedMethod, prefix string, fault integrationtest.Fault) func(method, path string) integrationtest.Fault {
	return func(method, path string) integrationtest.Fault {
		if method == wantedMethod && strings.HasPrefix(path, prefix) {
			return fault
		}
		return integrationtest.NoFault
	}
}

func TestTenantCreationReturnsCredentialsOnce(t *testing.T) {
	fixture := newProvisioningFixture(t)
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(previous)

	created := fixture.create(t, "acme", http.StatusCreated)
	path := adminTenantsPath + "/" + string(created.Tenant.ID)
	username, password := brokerIdentity(t, created.BrokerCredentials.URL)
	if created.Tenant.Status != tenant.StatusActive || created.Tenant.Broker == nil || currentUsername(created.Tenant) != username ||
		created.Tenant.Broker.CredentialsIssuedAt == nil || created.Tenant.Broker.ChangePending ||
		!strings.HasPrefix(username, "wfe-tenant-"+string(created.Tenant.ID)+".") {
		t.Fatalf("unexpected tenant %+v", created.Tenant)
	}
	fixture.requireBrokerPassword(t, created.BrokerCredentials.URL)

	body, _ := registryHTTP(t, fixture.server.URL, http.MethodGet, "/v1/tenants/me", created.APIKey.Key, "", "", http.StatusOK)
	if !strings.Contains(body, `"id":"`+string(created.Tenant.ID)+`"`) || !strings.Contains(body, `"status":"active"`) {
		t.Fatalf("current tenant = %s", body)
	}
	registryHTTP(t, fixture.server.URL, http.MethodGet, "/v1/tenants/me", fixture.operator, "", "", http.StatusUnauthorized)
	for _, route := range []struct{ method, path, body string }{
		{http.MethodPost, adminTenantsPath, `{"name":"other"}`},
		{http.MethodPatch, path, `{"status":"suspended"}`},
		{http.MethodPost, path + "/broker-credentials/rotate", ""},
	} {
		registryHTTP(t, fixture.server.URL, route.method, route.path, created.APIKey.Key, "tenant-key", route.body, http.StatusUnauthorized)
	}

	var replayed cliCreatedTenant
	replies := []string{fixture.send(t, http.MethodPost, adminTenantsPath, "acme", `{"name":"acme"}`, http.StatusOK, &replayed)}
	if replayed.Tenant.ID != created.Tenant.ID || replayed.APIKey.ID != created.APIKey.ID {
		t.Fatalf("replay returned another tenant: %+v", replayed)
	}
	// The default key name is part of the request.
	fixture.send(t, http.MethodPost, adminTenantsPath, "acme", `{"name":"acme","initial_api_key_name":"initial"}`, http.StatusOK, nil)
	for _, changed := range []string{`{"name":"renamed"}`, `{"name":"acme","initial_api_key_name":"other"}`} {
		var conflict provisioningError
		fixture.send(t, http.MethodPost, adminTenantsPath, "acme", changed, http.StatusConflict, &conflict)
		if conflict.Error.Code != "idempotency_conflict" {
			t.Fatalf("changed request returned %q", conflict.Error.Code)
		}
	}
	fixture.send(t, http.MethodPost, adminTenantsPath, "", `{"name":"keyless"}`, http.StatusBadRequest, nil)
	fixture.send(t, http.MethodPost, adminTenantsPath, "empty", `{"name":"empty","initial_api_key_name":""}`, http.StatusBadRequest, nil)
	var taken provisioningError
	fixture.send(t, http.MethodPost, adminTenantsPath, "another-key", `{"name":"acme"}`, http.StatusConflict, &taken)
	if taken.Error.Code != "tenant_name_conflict" {
		t.Fatalf("taken name returned %q", taken.Error.Code)
	}

	replies = append(replies,
		fixture.send(t, http.MethodGet, path, "", "", http.StatusOK, nil),
		fixture.send(t, http.MethodGet, adminTenantsPath+"?limit=100", "", "", http.StatusOK, nil),
		fixture.send(t, http.MethodGet, path+"/api-keys", "", "", http.StatusOK, nil),
		logs.String())
	for _, table := range []string{"tenants", "tenant_creations", "tenant_broker_accounts", "api_keys"} {
		var rows string
		err := fixture.database.ORM().Raw("SELECT coalesce(json_agg(item)::text, '') FROM " + table + " item").Row().Scan(&rows)
		if err != nil {
			t.Fatal(err)
		}
		replies = append(replies, rows)
	}
	managementURL, err := url.Parse(fixture.management.Environment()["BROKER_MANAGEMENT_URL"])
	if err != nil {
		t.Fatal(err)
	}
	managementPassword, _ := managementURL.User.Password()
	// PostgreSQL prints binary columns in hexadecimal.
	encoded := hex.EncodeToString([]byte(password))
	for _, reply := range replies {
		for _, secret := range []string{password, encoded, created.APIKey.Key, managementPassword} {
			if strings.Contains(reply, secret) {
				t.Fatal("a secret appeared in a replay, listing, log or table")
			}
		}
	}
}

func TestTenantCreationResumesAfterBrokerFailures(t *testing.T) {
	t.Setenv("BROKER_MANAGEMENT_TIMEOUT", "2s")
	fixture := newProvisioningFixture(t)
	for _, test := range []struct {
		name, method, path string
		fault              integrationtest.Fault
	}{
		{"policy-rejected", http.MethodGet, "/api/policies/", integrationtest.RejectRequest},
		{"user-rejected", http.MethodPut, "/api/users/", integrationtest.RejectRequest},
		{"user-uncertain", http.MethodPut, "/api/users/", integrationtest.LoseResponse},
		{"user-stalled", http.MethodPut, "/api/users/", integrationtest.HoldRequest},
		{"permissions-rejected", http.MethodPut, "/api/permissions/", integrationtest.RejectRequest},
		{"permissions-uncertain", http.MethodPut, "/api/permissions/", integrationtest.LoseResponse},
		{"verification-lost", http.MethodGet, "/api/users/", integrationtest.LoseResponse},
		{"permission-check-rejected", http.MethodGet, "/api/permissions/", integrationtest.RejectRequest},
	} {
		t.Run(test.name, func(t *testing.T) {
			others := len(fixture.management.Users())
			fixture.management.SetFault(faultFor(test.method, test.path, test.fault))
			id := fixture.createFails(t, test.name, http.StatusServiceUnavailable, "broker_unavailable")
			path := adminTenantsPath + "/" + string(id)
			if stored := fixture.readTenant(t, id); stored.Status != tenant.StatusProvisioning || !stored.Broker.ChangePending ||
				stored.Broker.CredentialsIssuedAt != nil {
				t.Fatalf("incomplete tenant = %+v", stored)
			}
			for _, route := range []struct{ method, path, body string }{
				{http.MethodPost, path + "/api-keys", `{"name":"early"}`},
				{http.MethodPatch, path, `{"status":"active"}`},
				{http.MethodPost, path + "/broker-credentials/rotate", ""},
			} {
				var refused provisioningError
				fixture.send(t, route.method, route.path, "", route.body, http.StatusConflict, &refused)
				if refused.Error.Code != "tenant_provisioning" {
					t.Fatalf("%s %s returned %q", route.method, route.path, refused.Error.Code)
				}
			}

			fixture.management.SetFault(nil)
			created := fixture.create(t, test.name, http.StatusCreated)
			if created.Tenant.ID != id || created.Tenant.Status != tenant.StatusActive || created.Tenant.Broker.ChangePending {
				t.Fatalf("retry returned %+v, want tenant %s", created.Tenant, id)
			}
			fixture.requireBrokerPassword(t, created.BrokerCredentials.URL)
			if users := len(fixture.management.Users()); users != others+1 {
				t.Fatalf("creation left %d broker users", users-others)
			}
			if keys := fixture.count(t, "SELECT count(*) FROM api_keys WHERE tenant_id = ?", id); keys != 1 {
				t.Fatalf("tenant has %d API keys", keys)
			}
		})
	}
}

func TestTenantCreationRequiresTheQueuePolicy(t *testing.T) {
	fixture := newProvisioningFixture(t)
	fixture.management.SetPolicies("[]")
	id := fixture.createFails(t, "policy", http.StatusServiceUnavailable, "broker_policy_missing")
	if len(fixture.management.Users()) != 0 || fixture.readTenant(t, id).Status != tenant.StatusProvisioning {
		t.Fatal("tenant changed the broker without the queue policy")
	}
}

// A crashed instance leaves its lease behind. It must block other attempts
// until it expires, and a superseded attempt must not commit.
func TestTenantCreationLeaseSurvivesACrashAndRejectsLateCommits(t *testing.T) {
	fixture := newProvisioningFixture(t)
	fixture.management.SetPolicies("[]")
	id := fixture.createFails(t, "crashed", http.StatusServiceUnavailable, "broker_policy_missing")
	fixture.management.SetPolicies(integrationtest.WorkerQueuePolicies)
	const takeLease = `UPDATE tenant_broker_accounts SET attempt_id = 'other-instance',
		attempt_expires_at = clock_timestamp() + interval '1 hour' WHERE tenant_id = ?`
	const expireLease = "UPDATE tenant_broker_accounts SET attempt_expires_at = clock_timestamp() WHERE tenant_id = ?"
	integrationtest.ExecSQL(t, fixture.database, takeLease, id)
	fixture.createFails(t, "crashed", http.StatusServiceUnavailable, "provisioning_in_progress")
	if len(fixture.management.Users()) != 0 {
		t.Fatal("an attempt without the lease changed the broker")
	}
	integrationtest.ExecSQL(t, fixture.database, expireLease, id)

	fixture.management.SetFault(func(method, path string) integrationtest.Fault {
		if method == http.MethodGet && strings.HasPrefix(path, "/api/permissions/") {
			if err := fixture.database.ORM().Exec(takeLease, id).Error; err != nil {
				t.Error(err)
			}
		}
		return integrationtest.NoFault
	})
	fixture.createFails(t, "crashed", http.StatusServiceUnavailable, "provisioning_in_progress")
	fixture.management.SetFault(nil)
	if fixture.readTenant(t, id).Status != tenant.StatusProvisioning ||
		fixture.count(t, "SELECT count(*) FROM api_keys WHERE tenant_id = ?", id) != 0 ||
		fixture.count(t, "SELECT count(*) FROM tenant_broker_accounts WHERE attempt_id = 'other-instance'") != 1 {
		t.Fatal("a superseded attempt changed the tenant or released another lease")
	}
	integrationtest.ExecSQL(t, fixture.database, expireLease, id)
	if created := fixture.create(t, "crashed", http.StatusCreated); created.Tenant.ID != id {
		t.Fatal("recovery created another tenant")
	}
}

func TestTenantActivationCommitsTogether(t *testing.T) {
	fixture := newProvisioningFixture(t)
	integrationtest.ExecSQL(t, fixture.database, `
		CREATE FUNCTION reject_key() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected failure'; END $$;
		CREATE TRIGGER reject_key BEFORE INSERT ON api_keys FOR EACH ROW EXECUTE FUNCTION reject_key();
	`)
	var failure provisioningError
	fixture.send(t, http.MethodPost, adminTenantsPath, "atomic", `{"name":"atomic"}`, http.StatusInternalServerError, &failure)
	stored := fixture.readTenant(t, failure.TenantID)
	if stored.Status != tenant.StatusProvisioning || stored.Broker.CredentialsIssuedAt != nil || len(fixture.management.Users()) != 1 ||
		fixture.count(t, "SELECT count(current_password_ciphertext) FROM tenant_broker_accounts") != 0 {
		t.Fatalf("activation was partly committed: %+v", stored)
	}
	integrationtest.ExecSQL(t, fixture.database, "DROP TRIGGER reject_key ON api_keys")
	created := fixture.create(t, "atomic", http.StatusCreated)
	if created.Tenant.ID != failure.TenantID || len(fixture.management.Users()) != 1 {
		t.Fatal("retry did not replace the unfinished broker user")
	}
	fixture.requireBrokerPassword(t, created.BrokerCredentials.URL)
}

func TestConcurrentTenantCreationOnTwoInstances(t *testing.T) {
	fixture := newProvisioningFixture(t)
	secondDatabase, err := postgres.Open(t.Context(), fixture.options)
	if err != nil {
		t.Fatal(err)
	}
	defer secondDatabase.Close()
	second := registryTestServer(t, secondDatabase)

	type reply struct {
		status  int
		created cliCreatedTenant
	}
	replies := make(chan reply, 10)
	start := make(chan struct{})
	var group sync.WaitGroup
	for index := range cap(replies) {
		endpoint := []string{fixture.server.URL, second.URL}[index%2]
		group.Go(func() {
			<-start
			request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, endpoint+adminTenantsPath, strings.NewReader(`{"name":"raced"}`))
			if err != nil {
				t.Error(err)
				return
			}
			request.Header.Set("Authorization", "Bearer "+fixture.operator)
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Idempotency-Key", "raced")
			response, err := http.DefaultClient.Do(request)
			if err != nil {
				t.Error(err)
				return
			}
			defer response.Body.Close()
			raw, err := io.ReadAll(response.Body)
			result := reply{status: response.StatusCode}
			if err == nil && response.StatusCode < 300 {
				err = json.Unmarshal(raw, &result.created)
			}
			if err != nil {
				t.Error(err)
			}
			replies <- result
		})
	}
	close(start)
	group.Wait()
	close(replies)
	var winner cliCreatedTenant
	created := 0
	for result := range replies {
		switch result.status {
		case http.StatusCreated:
			created++
			winner = result.created
		case http.StatusOK, http.StatusServiceUnavailable:
		default:
			t.Errorf("concurrent creation returned HTTP %d", result.status)
		}
	}
	if created != 1 || len(fixture.management.Users()) != 1 ||
		fixture.count(t, "SELECT count(*) FROM tenants WHERE name = 'raced'") != 1 ||
		fixture.count(t, "SELECT count(*) FROM api_keys WHERE tenant_id = ?", winner.Tenant.ID) != 1 {
		t.Fatalf("%d requests created the tenant", created)
	}
	fixture.requireBrokerPassword(t, winner.BrokerCredentials.URL)
	if replay := fixture.create(t, "raced", http.StatusOK); replay.Tenant.ID != winner.Tenant.ID {
		t.Fatal("replay returned another tenant")
	}
}

func (fixture provisioningFixture) rotate(t *testing.T, id tenant.TenantID) rotatedCredentials {
	t.Helper()
	var rotated rotatedCredentials
	fixture.send(t, http.MethodPost, adminTenantsPath+"/"+string(id)+"/broker-credentials/rotate", "", "", http.StatusOK, &rotated)
	return rotated
}

func (fixture provisioningFixture) rotationFails(t *testing.T, id tenant.TenantID) {
	t.Helper()
	var failure provisioningError
	fixture.send(t, http.MethodPost, adminTenantsPath+"/"+string(id)+"/broker-credentials/rotate", "", "",
		http.StatusServiceUnavailable, &failure)
	if failure.Error.Code != "broker_unavailable" || failure.TenantID != id || !fixture.readTenant(t, id).Broker.ChangePending {
		t.Fatalf("unfinished rotation = %+v", failure)
	}
}

func TestBrokerCredentialRotation(t *testing.T) {
	fixture := newProvisioningFixture(t)
	created := fixture.create(t, "rotated", http.StatusCreated)
	id := created.Tenant.ID
	username, _ := brokerIdentity(t, created.BrokerCredentials.URL)
	before := fixture.management.Users()[username]
	fixture.management.OpenConnections(username, 2)
	rotated := fixture.rotate(t, id)
	fixture.requireBrokerPassword(t, rotated.BrokerCredentials.URL)
	current, _ := brokerIdentity(t, rotated.BrokerCredentials.URL)
	users := fixture.management.Users()
	if rotated.TenantID != id || current == username || len(users) != 1 || !maps.Equal(users[current].Permissions, before.Permissions) ||
		currentUsername(fixture.readTenant(t, id)) != current {
		t.Fatal("rotation did not replace the broker user")
	}
	requests := strings.Join(fixture.management.Requests(), "\n")
	if strings.LastIndex(requests, "DELETE /api/users/") > strings.LastIndex(requests, "DELETE /api/connections/") {
		t.Fatal("connections were closed before the user was deleted")
	}
	registryHTTP(t, fixture.server.URL, http.MethodGet, "/v1/tenants/me", created.APIKey.Key, "", "", http.StatusOK)

	// Until the new user is ready, a failed rotation keeps the current one.
	fixture.management.SetFault(faultFor(http.MethodPut, "/api/permissions/", integrationtest.LoseResponse))
	fixture.rotationFails(t, id)
	fixture.requireBrokerPassword(t, rotated.BrokerCredentials.URL)

	// Old connections may still be open, so this rotation is not complete.
	fixture.management.OpenConnections(current, 1)
	fixture.management.SetFault(faultFor(http.MethodDelete, "/api/connections/", integrationtest.RejectRequest))
	fixture.rotationFails(t, id)
	if _, exists := fixture.management.Users()[current]; exists {
		t.Fatal("connections were closed while their user still existed")
	}

	// Rotation does not depend on the tenant's status.
	fixture.management.SetFault(nil)
	fixture.send(t, http.MethodPatch, adminTenantsPath+"/"+string(id), "", `{"status":"suspended"}`, http.StatusOK, nil)
	fixture.requireBrokerPassword(t, fixture.rotate(t, id).BrokerCredentials.URL)
	if stored := fixture.readTenant(t, id); stored.Broker.ChangePending || stored.Status != tenant.StatusSuspended ||
		len(fixture.management.Users()) != 1 {
		t.Fatalf("tenant after rotation = %+v", stored)
	}
	fixture.send(t, http.MethodPost, adminTenantsPath+"/missing/broker-credentials/rotate", "", "", http.StatusNotFound, nil)
	fixture.send(t, http.MethodPost, adminTenantsPath+"/system/broker-credentials/rotate", "", "", http.StatusBadRequest, nil)
}

// A management request that failed here can still take effect in RabbitMQ after
// later attempts, and even later rotations, have completed.
func TestDelayedBrokerWritesNeverReachIssuedCredentials(t *testing.T) {
	fixture := newProvisioningFixture(t)
	delay := func(path string) {
		fixture.management.SetFault(faultFor(http.MethodPut, path, integrationtest.DelayRequest))
	}
	issued := make(map[string]string)
	record := func(workerURL string) {
		username, password := brokerIdentity(t, workerURL)
		if _, reused := issued[username]; reused {
			t.Fatal("a broker username was issued twice")
		}
		issued[username] = password
	}
	delay("/api/users/")
	id := fixture.createFails(t, "delayed", http.StatusServiceUnavailable, "broker_unavailable")
	delay("/api/permissions/")
	fixture.createFails(t, "delayed", http.StatusServiceUnavailable, "broker_unavailable")
	fixture.management.SetFault(nil)
	created := fixture.create(t, "delayed", http.StatusCreated)
	record(created.BrokerCredentials.URL)

	delay("/api/users/")
	fixture.rotationFails(t, id)
	delay("/api/permissions/")
	fixture.rotationFails(t, id)
	fixture.management.SetFault(nil)
	record(fixture.rotate(t, id).BrokerCredentials.URL)
	latest := fixture.rotate(t, id).BrokerCredentials.URL
	record(latest)

	if applied := fixture.management.ApplyDelayed(); applied != 4 {
		t.Fatalf("%d writes were delayed", applied)
	}
	fixture.requireBrokerPassword(t, latest)
	current, _ := brokerIdentity(t, latest)
	for username, user := range fixture.management.Users() {
		if username == current {
			continue
		}
		if _, wasIssued := issued[username]; wasIssued || slices.Contains(slices.Collect(maps.Values(issued)), user.Password) {
			t.Fatal("a delayed write restored revoked credentials")
		}
		if user.Permissions != nil {
			t.Fatal("a delayed write granted permissions to an abandoned user")
		}
	}
}

func (fixture provisioningFixture) pendingUsername(t *testing.T, id tenant.TenantID) string {
	t.Helper()
	var username string
	err := fixture.database.ORM().Raw("SELECT COALESCE(pending_username, '') FROM tenant_broker_accounts WHERE tenant_id = ?", id).
		Row().Scan(&username)
	if err != nil {
		t.Fatal(err)
	}
	return username
}

// requireRetainedCandidate repeats an attempt while the unfinished user cannot
// be deleted. No attempt may forget that user or create another one.
func (fixture provisioningFixture) requireRetainedCandidate(t *testing.T, id tenant.TenantID, attemptFails func()) {
	t.Helper()
	pending := fixture.pendingUsername(t, id)
	issued := currentUsername(fixture.readTenant(t, id))
	before := slices.Sorted(maps.Keys(fixture.management.Users()))
	if pending == issued || !slices.Contains(before, pending) {
		t.Fatalf("pending user %q does not match broker users %v", pending, before)
	}
	fixture.management.SetFault(faultFor(http.MethodDelete, "/api/users/", integrationtest.RejectRequest))
	for range 2 {
		attemptFails()
		if after := slices.Sorted(maps.Keys(fixture.management.Users())); !slices.Equal(after, before) {
			t.Fatalf("failed cleanup changed broker users from %v to %v", before, after)
		}
	}
	// This deletion takes effect, but the engine cannot know that.
	fixture.management.SetFault(faultFor(http.MethodDelete, "/api/users/", integrationtest.LoseResponse))
	attemptFails()
	if after := fixture.pendingUsername(t, id); after != pending || currentUsername(fixture.readTenant(t, id)) != issued {
		t.Fatalf("unconfirmed cleanup changed the pending user from %q to %q", pending, after)
	}
	fixture.management.SetFault(nil)
}

func (fixture provisioningFixture) requireOnlyIssuedUser(t *testing.T, id tenant.TenantID, workerURL string) {
	t.Helper()
	fixture.requireBrokerPassword(t, workerURL)
	username, _ := brokerIdentity(t, workerURL)
	if currentUsername(fixture.readTenant(t, id)) != username || fixture.pendingUsername(t, id) != "" ||
		len(fixture.management.Users()) != 1 {
		t.Fatal("recovery left another broker user behind")
	}
}

func TestFailedCleanupKeepsThePendingBrokerUser(t *testing.T) {
	fixture := newProvisioningFixture(t)
	loseNewUser := faultFor(http.MethodPut, "/api/users/", integrationtest.LoseResponse)

	fixture.management.SetFault(loseNewUser)
	id := fixture.createFails(t, "cleanup", http.StatusServiceUnavailable, "broker_unavailable")
	fixture.requireRetainedCandidate(t, id, func() {
		fixture.createFails(t, "cleanup", http.StatusServiceUnavailable, "broker_unavailable")
	})
	created := fixture.create(t, "cleanup", http.StatusCreated)
	fixture.requireOnlyIssuedUser(t, id, created.BrokerCredentials.URL)

	fixture.management.SetFault(loseNewUser)
	fixture.rotationFails(t, id)
	fixture.requireRetainedCandidate(t, id, func() { fixture.rotationFails(t, id) })
	fixture.requireOnlyIssuedUser(t, id, fixture.rotate(t, id).BrokerCredentials.URL)
}

func TestRotationAdoptsATenantWithAManualBrokerUser(t *testing.T) {
	fixture := newProvisioningFixture(t)
	integrationtest.ExecSQL(t, fixture.database, "INSERT INTO tenants (id, name, status) VALUES ('legacy', 'legacy', 'active')")
	fixture.management.AddUser("manual-worker", integrationtest.BrokerUser{Password: "manual"})
	if stored := fixture.readTenant(t, "legacy"); stored.Broker != nil || stored.Status != tenant.StatusActive {
		t.Fatalf("legacy tenant = %+v", stored)
	}
	var rotated rotatedCredentials
	fixture.send(t, http.MethodPost, adminTenantsPath+"/legacy/broker-credentials/rotate", "", "", http.StatusOK, &rotated)
	fixture.requireBrokerPassword(t, rotated.BrokerCredentials.URL)
	if stored := fixture.readTenant(t, "legacy"); !strings.HasPrefix(currentUsername(stored), "wfe-tenant-legacy.") {
		t.Fatalf("adopted tenant = %+v", stored)
	}
	if fixture.management.Users()["manual-worker"].Password != "manual" {
		t.Fatal("adoption changed the operator's broker user")
	}
}

func TestTenantCreationResumesAfterAManagementOutage(t *testing.T) {
	fixture := newProvisioningFixture(t)
	reachable := fixture.server
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	unreachable := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("BROKER_MANAGEMENT_URL", "http://management:unused@"+unreachable)
	fixture.server = registryTestServer(t, fixture.database)
	id := fixture.createFails(t, "outage", http.StatusServiceUnavailable, "broker_unavailable")
	if again := fixture.createFails(t, "outage", http.StatusServiceUnavailable, "broker_unavailable"); id == "" || again != id {
		t.Fatalf("outage reserved %q, then %q", id, again)
	}
	if stored := fixture.readTenant(t, id); stored.Status != tenant.StatusProvisioning || !stored.Broker.ChangePending ||
		currentUsername(stored) != "" || fixture.count(t, "SELECT count(*) FROM api_keys WHERE tenant_id = ?", id) != 0 {
		t.Fatalf("tenant during the outage = %+v", stored)
	}
	fixture.server = reachable
	if created := fixture.create(t, "outage", http.StatusCreated); created.Tenant.ID != id {
		t.Fatal("recovery created another tenant")
	}
}

func TestProvisioningWithoutBrokerManagement(t *testing.T) {
	fixture := newProvisioningFixture(t)
	created := fixture.create(t, "before", http.StatusCreated)
	clearProvisioningSettings(t)
	fixture.server = registryTestServer(t, fixture.database)
	if replay := fixture.create(t, "before", http.StatusOK); replay.Tenant.ID != created.Tenant.ID {
		t.Fatal("completed creation did not replay")
	}
	if id := fixture.createFails(t, "after", http.StatusServiceUnavailable, "broker_not_configured"); id != "" {
		t.Fatal("tenant was reserved")
	}
	var failure provisioningError
	fixture.send(t, http.MethodPost, adminTenantsPath+"/"+string(created.Tenant.ID)+"/broker-credentials/rotate", "", "",
		http.StatusServiceUnavailable, &failure)
	if failure.Error.Code != "broker_not_configured" ||
		fixture.count(t, "SELECT count(*) FROM tenants WHERE name = 'after'") != 0 {
		t.Fatalf("rotation returned %q", failure.Error.Code)
	}
}

func TestTenantCLISharesProvisioningWithHTTP(t *testing.T) {
	fixture := newProvisioningFixture(t)
	fixture.management.SetFault(func(method, _ string) integrationtest.Fault {
		if method == http.MethodPut {
			return integrationtest.RejectRequest
		}
		return integrationtest.NoFault
	})
	id := fixture.createFails(t, "shared", http.StatusServiceUnavailable, "broker_unavailable")
	fixture.management.SetFault(nil)
	arguments := []string{"tenant", "create", "--name", "shared", "--idempotency-key", "shared"}
	created := runRegistryCLI[cliCreatedTenant](t, fixture.options, arguments...)
	if created.Tenant.ID != id || created.Tenant.Status != tenant.StatusActive || created.APIKey.Key == "" {
		t.Fatalf("command did not finish the HTTP creation: %+v", created.Tenant)
	}
	fixture.requireBrokerPassword(t, created.BrokerCredentials.URL)
	replay := runRegistryCLI[cliCreatedTenant](t, fixture.options, arguments...)
	if replay.Tenant.ID != id || replay.APIKey.ID != created.APIKey.ID || replay.APIKey.Key != "" || replay.BrokerCredentials != nil {
		t.Fatal("command replay does not match the HTTP replay")
	}
	command, err := parseAdminCommand([]string{"tenant", "create", "--name", "keyless"})
	if err != nil {
		t.Fatal(err)
	}
	if err := runAdministration(t.Context(), registryCLIConfig(fixture.options), command, io.Discard); err == nil {
		t.Fatal("command created a tenant without an idempotency key")
	}
}
