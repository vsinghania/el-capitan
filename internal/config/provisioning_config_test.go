package config_test

import (
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/config"
)

var testCredentialKey = base64.StdEncoding.EncodeToString(make([]byte, 32))

func setProvisioningEnvironment(t *testing.T, overrides map[string]string) {
	t.Helper()
	values := map[string]string{
		"BROKER_URL":                       "amqps://publisher:hidden-publisher@broker.example:5671/team%2Fa",
		"BROKER_MANAGEMENT_URL":            "https://manager:hidden-manager@broker.example:15671/rabbit",
		"BROKER_CREDENTIAL_KEY":            testCredentialKey,
		"BROKER_MANAGEMENT_ALLOW_INSECURE": "", "BROKER_MANAGEMENT_TIMEOUT": "", "WORKER_BROKER_URL": "",
	}
	for name, value := range overrides {
		values[name] = value
	}
	for name, value := range values {
		t.Setenv(name, value)
	}
}

func TestProvisioningIsDisabledWithoutAManagementURL(t *testing.T) {
	setProvisioningEnvironment(t, map[string]string{"BROKER_MANAGEMENT_URL": "", "BROKER_CREDENTIAL_KEY": ""})
	if configuration, err := config.LoadProvisioning(); err != nil || configuration != nil {
		t.Fatalf("provisioning = %+v, %v", configuration, err)
	}
}

func TestProvisioningSeparatesAddressesFromCredentials(t *testing.T) {
	setProvisioningEnvironment(t, nil)
	configuration, err := config.LoadProvisioning()
	if err != nil {
		t.Fatal(err)
	}
	if configuration.ManagementURL.String() != "https://broker.example:15671/rabbit" ||
		configuration.ManagementUsername != "manager" || configuration.ManagementPassword != "hidden-manager" ||
		configuration.WorkerBrokerURL.String() != "amqps://broker.example:5671/team%2Fa" ||
		configuration.VirtualHost != "team/a" || configuration.Timeout != 3*time.Second || len(configuration.CredentialKey) != 32 {
		t.Fatalf("unexpected provisioning settings for %s", configuration.ManagementURL)
	}

	setProvisioningEnvironment(t, map[string]string{
		"WORKER_BROKER_URL": "amqps://workers.example/team%2Fa", "BROKER_MANAGEMENT_TIMEOUT": "750ms",
	})
	configuration, err = config.LoadProvisioning()
	if err != nil || configuration.WorkerBrokerURL.Host != "workers.example" || configuration.Timeout != 750*time.Millisecond {
		t.Fatalf("overrides were not applied: %v", err)
	}
}

func TestInvalidProvisioningFailsWithoutRevealingValues(t *testing.T) {
	for name, overrides := range map[string]map[string]string{
		"key without management":     {"BROKER_MANAGEMENT_URL": ""},
		"missing key":                {"BROKER_CREDENTIAL_KEY": ""},
		"short key":                  {"BROKER_CREDENTIAL_KEY": base64.StdEncoding.EncodeToString([]byte("hidden-short"))},
		"plain HTTP":                 {"BROKER_MANAGEMENT_URL": "http://manager:hidden-manager@broker.example:15672"},
		"no password":                {"BROKER_MANAGEMENT_URL": "https://manager@broker.example"},
		"publisher identity":         {"BROKER_MANAGEMENT_URL": "https://publisher:hidden-publisher@broker.example"},
		"wrong scheme":               {"BROKER_MANAGEMENT_URL": "amqp://manager:hidden-manager@broker.example"},
		"unparsable":                 {"BROKER_MANAGEMENT_URL": "https://manager:hidden-manager@%xx"},
		"worker credentials":         {"WORKER_BROKER_URL": "amqps://someone:hidden-worker@workers.example/team%2Fa"},
		"worker in another vhost":    {"WORKER_BROKER_URL": "amqps://workers.example/other"},
		"timeout without unit":       {"BROKER_MANAGEMENT_TIMEOUT": "3"},
		"timeout too short":          {"BROKER_MANAGEMENT_TIMEOUT": "1ms"},
		"ambiguous insecure setting": {"BROKER_MANAGEMENT_ALLOW_INSECURE": "maybe"},
	} {
		t.Run(name, func(t *testing.T) {
			setProvisioningEnvironment(t, overrides)
			_, err := config.LoadProvisioning()
			if err == nil {
				t.Fatal("invalid configuration was accepted")
			}
			if strings.Contains(err.Error(), "hidden") {
				t.Fatalf("error reveals a value: %v", err)
			}
		})
	}
}

func TestPlainManagementHTTPNeedsLoopbackOrConsent(t *testing.T) {
	for _, overrides := range []map[string]string{
		{"BROKER_MANAGEMENT_URL": "http://manager:hidden@127.0.0.1:15672"},
		{"BROKER_MANAGEMENT_URL": "http://manager:hidden@localhost:15672"},
		{"BROKER_MANAGEMENT_URL": "http://manager:hidden@rabbitmq:15672", "BROKER_MANAGEMENT_ALLOW_INSECURE": "true"},
	} {
		setProvisioningEnvironment(t, overrides)
		if _, err := config.LoadProvisioning(); err != nil {
			t.Error(err)
		}
	}
}
