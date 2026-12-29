//go:build integration

package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/vsinghania/el-capitan/internal/integrationtest"
	"github.com/vsinghania/el-capitan/internal/platform/postgres"
	"github.com/vsinghania/el-capitan/internal/platform/postgres/postgrestest"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

const adminTenantsPath = "/v1/admin/tenants"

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

func (fixture provisioningFixture) requireBrokerPassword(t *testing.T, workerURL string) {
	t.Helper()
	username, password := brokerIdentity(t, workerURL)
	user, exists := fixture.management.Users()[username]
	if !exists || user.Password != password || user.Tags != "" || len(user.Permissions) != 3 {
		t.Fatalf("broker user %s does not match the returned credentials", username)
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
	if created.Tenant.Status != tenant.StatusActive || created.Tenant.Broker == nil || created.Tenant.Broker.Username != username ||
		created.Tenant.Broker.CredentialsIssuedAt == nil || created.Tenant.Broker.ChangePending ||
		username != "wfe-tenant-"+string(created.Tenant.ID) {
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
	for _, reply := range replies {
		for _, secret := range []string{password, created.APIKey.Key, managementPassword} {
			if strings.Contains(reply, secret) {
				t.Fatal("a secret appeared in a replay, listing, log or table")
			}
		}
	}
}

func TestTenantCreationResumesAfterBrokerFailures(t *testing.T) {
	t.Setenv("BROKER_MANAGEMENT_TIMEOUT", "1s")
	fixture := newProvisioningFixture(t)
	for _, test := range []struct {
		name, method, path string
		// skip leaves earlier matching requests alone.
		skip  int
		fault integrationtest.Fault
	}{
		{"policy-rejected", http.MethodGet, "/api/policies/", 0, integrationtest.RejectRequest},
		{"lookup-rejected", http.MethodGet, "/api/users/", 0, integrationtest.RejectRequest},
		{"user-rejected", http.MethodPut, "/api/users/", 0, integrationtest.RejectRequest},
		{"user-uncertain", http.MethodPut, "/api/users/", 0, integrationtest.LoseResponse},
		{"user-stalled", http.MethodPut, "/api/users/", 0, integrationtest.HoldRequest},
		{"permissions-rejected", http.MethodPut, "/api/permissions/", 0, integrationtest.RejectRequest},
		{"permissions-uncertain", http.MethodPut, "/api/permissions/", 0, integrationtest.LoseResponse},
		{"verification-lost", http.MethodGet, "/api/users/", 1, integrationtest.LoseResponse},
		{"permission-check-rejected", http.MethodGet, "/api/permissions/", 0, integrationtest.RejectRequest},
	} {
		t.Run(test.name, func(t *testing.T) {
			var mutex sync.Mutex
			seen := 0
			fixture.management.SetFault(func(method, path string) integrationtest.Fault {
				mutex.Lock()
				defer mutex.Unlock()
				if method != test.method || !strings.HasPrefix(path, test.path) {
					return integrationtest.NoFault
				}
				seen++
				if seen <= test.skip {
					return integrationtest.NoFault
				}
				return test.fault
			})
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
			unfinished := fixture.management.Users()["wfe-tenant-"+string(id)]

			fixture.management.SetFault(nil)
			created := fixture.create(t, test.name, http.StatusCreated)
			if created.Tenant.ID != id || created.Tenant.Status != tenant.StatusActive || created.Tenant.Broker.ChangePending {
				t.Fatalf("retry returned %+v, want tenant %s", created.Tenant, id)
			}
			fixture.requireBrokerPassword(t, created.BrokerCredentials.URL)
			if _, password := brokerIdentity(t, created.BrokerCredentials.URL); unfinished.Password != "" && unfinished.Password != password {
				t.Fatal("attempts at one creation used different passwords")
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

func TestTenantCreationNeverTakesOverAnUnrelatedBrokerUser(t *testing.T) {
	fixture := newProvisioningFixture(t)
	fixture.management.SetFault(func(_, path string) integrationtest.Fault {
		if strings.HasPrefix(path, "/api/users/") {
			return integrationtest.RejectRequest
		}
		return integrationtest.NoFault
	})
	id := fixture.createFails(t, "occupied", http.StatusServiceUnavailable, "broker_unavailable")
	fixture.management.SetFault(nil)
	username := "wfe-tenant-" + string(id)
	fixture.management.AddUser(username, integrationtest.BrokerUser{Password: "unrelated", Tags: "administrator"})
	for range 2 {
		fixture.createFails(t, "occupied", http.StatusConflict, "broker_user_conflict")
	}
	if user := fixture.management.Users()[username]; user.Password != "unrelated" || user.Tags != "administrator" || user.Permissions != nil {
		t.Fatal("unrelated broker user was changed")
	}
}

// A crashed instance leaves its lease behind. It must block other attempts
// until it expires, and a superseded attempt must not commit.
func TestTenantCreationLeaseSurvivesACrashAndRejectsLateCommits(t *testing.T) {
	fixture := newProvisioningFixture(t)
	fixture.management.SetPolicies("[]")
	id := fixture.createFails(t, "crashed", http.StatusServiceUnavailable, "broker_policy_missing")
	longPolicy := `[{"pattern":"^workflow","apply-to":"queues","priority":1,"definition":{"consumer-timeout":10800000}}]`
	fixture.management.SetPolicies(longPolicy)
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
	applied := fixture.management.Users()[stored.Broker.Username]
	if stored.Status != tenant.StatusProvisioning || stored.Broker.CredentialsIssuedAt != nil || applied.Password == "" {
		t.Fatalf("activation was partly committed: %+v", stored)
	}
	integrationtest.ExecSQL(t, fixture.database, "DROP TRIGGER reject_key ON api_keys")
	created := fixture.create(t, "atomic", http.StatusCreated)
	if _, password := brokerIdentity(t, created.BrokerCredentials.URL); created.Tenant.ID != failure.TenantID || password != applied.Password {
		t.Fatal("retry did not continue the applied broker change")
	}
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

func TestBrokerCredentialRotation(t *testing.T) {
	fixture := newProvisioningFixture(t)
	created := fixture.create(t, "rotated", http.StatusCreated)
	username, original := brokerIdentity(t, created.BrokerCredentials.URL)
	before := fixture.management.Users()[username]
	path := adminTenantsPath + "/" + string(created.Tenant.ID)
	rotate := func(status int, target any) {
		t.Helper()
		fixture.send(t, http.MethodPost, path+"/broker-credentials/rotate", "", "", status, target)
	}

	fixture.management.OpenConnections(username, 2)
	var rotated rotatedCredentials
	rotate(http.StatusOK, &rotated)
	_, replaced := brokerIdentity(t, rotated.BrokerCredentials.URL)
	fixture.requireBrokerPassword(t, rotated.BrokerCredentials.URL)
	after := fixture.management.Users()[username]
	if rotated.TenantID != created.Tenant.ID || replaced == original || after.Permissions["read"] != before.Permissions["read"] {
		t.Fatal("rotation changed more than the password")
	}
	requests := strings.Join(fixture.management.Requests(), "\n")
	if strings.LastIndex(requests, "PUT /api/users/") > strings.LastIndex(requests, "DELETE /api/connections/") {
		t.Fatal("connections were closed before the password changed")
	}
	registryHTTP(t, fixture.server.URL, http.MethodGet, "/v1/tenants/me", created.APIKey.Key, "", "", http.StatusOK)

	// Old connections may still be open, so the rotation is not complete.
	fixture.management.OpenConnections(username, 1)
	fixture.management.SetFault(func(method, _ string) integrationtest.Fault {
		if method == http.MethodDelete {
			return integrationtest.RejectRequest
		}
		return integrationtest.NoFault
	})
	var failure provisioningError
	rotate(http.StatusServiceUnavailable, &failure)
	if failure.Error.Code != "broker_unavailable" || failure.TenantID != created.Tenant.ID || !fixture.readTenant(t, created.Tenant.ID).Broker.ChangePending {
		t.Fatalf("unfinished rotation = %+v", failure)
	}
	pending := fixture.management.Users()[username].Password
	fixture.management.SetFault(nil)

	// Rotation does not depend on the tenant's status.
	fixture.send(t, http.MethodPatch, path, "", `{"status":"suspended"}`, http.StatusOK, nil)
	rotate(http.StatusOK, &rotated)
	if _, password := brokerIdentity(t, rotated.BrokerCredentials.URL); password != pending {
		t.Fatal("retry replaced a password that was already applied")
	}
	if stored := fixture.readTenant(t, created.Tenant.ID); stored.Broker.ChangePending || stored.Status != tenant.StatusSuspended {
		t.Fatalf("tenant after rotation = %+v", stored)
	}
	fixture.send(t, http.MethodPost, adminTenantsPath+"/missing/broker-credentials/rotate", "", "", http.StatusNotFound, nil)
	fixture.send(t, http.MethodPost, adminTenantsPath+"/system/broker-credentials/rotate", "", "", http.StatusBadRequest, nil)
}

func TestUnfinishedChangeSurvivesAnEncryptionKeyChange(t *testing.T) {
	fixture := newProvisioningFixture(t)
	fixture.management.SetFault(func(method, _ string) integrationtest.Fault {
		if method == http.MethodPut {
			return integrationtest.LoseResponse
		}
		return integrationtest.NoFault
	})
	id := fixture.createFails(t, "rekeyed", http.StatusServiceUnavailable, "broker_unavailable")
	fixture.management.SetFault(nil)
	t.Setenv("BROKER_CREDENTIAL_KEY", base64.StdEncoding.EncodeToString(bytes.Repeat([]byte("n"), 32)))
	fixture.server = registryTestServer(t, fixture.database)
	created := fixture.create(t, "rekeyed", http.StatusCreated)
	if created.Tenant.ID != id {
		t.Fatal("key change created another tenant")
	}
	fixture.requireBrokerPassword(t, created.BrokerCredentials.URL)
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
	if stored := fixture.readTenant(t, "legacy"); stored.Broker == nil || stored.Broker.Username != "wfe-tenant-legacy" {
		t.Fatalf("adopted tenant = %+v", stored)
	}
	if fixture.management.Users()["manual-worker"].Password != "manual" {
		t.Fatal("adoption changed the operator's broker user")
	}
}

func TestProvisioningWithoutBrokerManagement(t *testing.T) {
	fixture := newProvisioningFixture(t)
	created := fixture.create(t, "before", http.StatusCreated)
	for _, name := range []string{"BROKER_MANAGEMENT_URL", "BROKER_CREDENTIAL_KEY"} {
		t.Setenv(name, "")
	}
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
