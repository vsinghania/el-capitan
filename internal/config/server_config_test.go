package config_test

import (
	"strings"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/internal/config"
)

func TestServerConfiguration(t *testing.T) {
	t.Setenv("BROKER_URL", "amqp://localhost/")
	t.Setenv("HTTP_ADDRESS", "")
	t.Setenv("HTTP_REQUEST_TIMEOUT", "")
	t.Setenv("HTTP_SHUTDOWN_TIMEOUT", "")
	configuration, err := config.LoadServer(true)
	if err != nil {
		t.Fatal(err)
	}
	if configuration.Address != "127.0.0.1:8080" || configuration.RequestTimeout != 5*time.Second {
		t.Fatal("unexpected server defaults")
	}

	for _, invalid := range []struct {
		name  string
		value string
	}{
		{"BROKER_URL", "http://hidden-user:hidden-password@localhost/"},
		{"HTTP_ADDRESS", "localhost:999999"},
		{"HTTP_REQUEST_TIMEOUT", "0s"},
	} {
		t.Run(invalid.name, func(t *testing.T) {
			t.Setenv(invalid.name, invalid.value)
			_, err := config.LoadServer(true)
			if err == nil {
				t.Fatal("invalid server configuration accepted")
			}
			if strings.Contains(err.Error(), "hidden-password") {
				t.Fatal("server configuration error exposed credentials")
			}
		})
	}
}

func TestLoadServerValidatesLifecycleOverrides(t *testing.T) {
	t.Setenv("BROKER_URL", "amqp://localhost")
	t.Setenv("EXECUTION_LEASE", "900ms")
	t.Setenv("EXECUTION_HEARTBEAT_INTERVAL", "250ms")
	t.Setenv("EXECUTION_BATCH_SIZE", "32")
	configuration, err := config.LoadServer(true)
	if err != nil || configuration.Lifecycle.Lease.Duration.Milliseconds() != 900 ||
		configuration.Lifecycle.Lease.Heartbeat.Milliseconds() != 250 || configuration.Lifecycle.BatchSize != 32 {
		t.Fatalf("unexpected lifecycle options: %+v, %v", configuration.Lifecycle, err)
	}
	t.Setenv("EXECUTION_HEARTBEAT_INTERVAL", "450ms")
	if _, err := config.LoadServer(true); err == nil {
		t.Fatal("server accepted a heartbeat outside the lease safety margin")
	}
}

func TestRegistryServerTransportAndLegacyOptIn(t *testing.T) {
	t.Setenv("BROKER_URL", "invalid")
	t.Setenv("EXECUTION_LEASE", "invalid")
	t.Setenv("HTTP_ADDRESS", "")
	t.Setenv("HTTP_TLS_CERT_FILE", "")
	t.Setenv("HTTP_TLS_KEY_FILE", "")
	configuration, err := config.LoadServer(false)
	if err != nil || configuration.LegacyExecution || configuration.BrokerURL != "" || configuration.Lifecycle.Lease.Duration != 0 {
		t.Fatalf("standalone registry loaded legacy dependencies: %+v, %v", configuration, err)
	}
	t.Setenv("HTTP_ADDRESS", "0.0.0.0:8080")
	if _, err := config.LoadServer(false); err == nil {
		t.Fatal("non-loopback HTTP listener allowed without TLS")
	}
	t.Setenv("HTTP_TLS_CERT_FILE", "/example/cert.pem")
	t.Setenv("HTTP_TLS_KEY_FILE", "/example/key.pem")
	if _, err := config.LoadServer(false); err != nil {
		t.Fatalf("TLS-configured registry rejected: %v", err)
	}
	if _, err := config.LoadServer(true); err == nil || !strings.Contains(err.Error(), "loopback") {
		t.Fatalf("development legacy listener was allowed on a public address: %v", err)
	}
}
