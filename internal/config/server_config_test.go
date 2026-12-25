package config_test

import (
	"strings"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/config"
)

func TestServerConfiguration(t *testing.T) {
	t.Setenv("BROKER_URL", "amqp://localhost/")
	t.Setenv("HTTP_ADDRESS", "")
	t.Setenv("HTTP_REQUEST_TIMEOUT", "")
	t.Setenv("HTTP_SHUTDOWN_TIMEOUT", "")
	configuration, err := config.LoadServer()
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
		{"HTTP_ALLOW_INSECURE", "maybe"},
		{"HTTP_REQUEST_TIMEOUT", "0s"},
	} {
		t.Run(invalid.name, func(t *testing.T) {
			t.Setenv(invalid.name, invalid.value)
			_, err := config.LoadServer()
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
	configuration, err := config.LoadServer()
	if err != nil || configuration.Lifecycle.Lease.Duration.Milliseconds() != 900 ||
		configuration.Lifecycle.Lease.Heartbeat.Milliseconds() != 250 || configuration.Lifecycle.BatchSize != 32 {
		t.Fatalf("unexpected lifecycle options: %+v, %v", configuration.Lifecycle, err)
	}
	t.Setenv("EXECUTION_HEARTBEAT_INTERVAL", "450ms")
	if _, err := config.LoadServer(); err == nil {
		t.Fatal("server accepted a heartbeat outside the lease safety margin")
	}
}

func TestServerRequiresTLSOnNonLoopback(t *testing.T) {
	t.Setenv("BROKER_URL", "amqp://localhost")
	t.Setenv("HTTP_ADDRESS", "0.0.0.0:8080")
	t.Setenv("HTTP_ALLOW_INSECURE", "")
	t.Setenv("HTTP_TLS_CERT_FILE", "")
	t.Setenv("HTTP_TLS_KEY_FILE", "")
	if _, err := config.LoadServer(); err == nil {
		t.Fatal("non-loopback HTTP listener allowed without TLS")
	}
	t.Setenv("HTTP_TLS_CERT_FILE", "/example/cert.pem")
	t.Setenv("HTTP_TLS_KEY_FILE", "/example/key.pem")
	if _, err := config.LoadServer(); err != nil {
		t.Fatalf("TLS-configured server rejected: %v", err)
	}

	t.Setenv("HTTP_ALLOW_INSECURE", "true")
	t.Setenv("HTTP_TLS_CERT_FILE", "")
	if _, err := config.LoadServer(); err == nil {
		t.Fatal("incomplete TLS configuration accepted")
	}
	t.Setenv("HTTP_TLS_KEY_FILE", "")
	if _, err := config.LoadServer(); err != nil {
		t.Fatalf("explicit insecure listener rejected: %v", err)
	}
}

func TestSuspensionExpiryInterval(t *testing.T) {
	t.Setenv("BROKER_URL", "amqp://localhost")
	t.Setenv("EXECUTION_RECOVERY_INTERVAL", "25ms")
	t.Setenv("EXECUTION_SUSPENSION_EXPIRY_INTERVAL", "")
	configuration, err := config.LoadServer()
	if err != nil || configuration.Lifecycle.SuspensionExpiryInterval != time.Second {
		t.Fatalf("unexpected default suspension expiry interval: %+v, %v", configuration.Lifecycle, err)
	}

	t.Setenv("EXECUTION_SUSPENSION_EXPIRY_INTERVAL", "75ms")
	configuration, err = config.LoadServer()
	if err != nil || configuration.Lifecycle.SuspensionExpiryInterval != 75*time.Millisecond ||
		configuration.Lifecycle.RecoveryInterval != 25*time.Millisecond {
		t.Fatalf("unexpected polling intervals: %+v, %v", configuration.Lifecycle, err)
	}

	for _, value := range []string{"bad", "0s", "1500us", "24h1ms"} {
		t.Setenv("EXECUTION_SUSPENSION_EXPIRY_INTERVAL", value)
		if _, err := config.LoadServer(); err == nil {
			t.Errorf("accepted suspension expiry interval %q", value)
		}
	}
}
