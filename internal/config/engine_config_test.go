package config_test

import (
	"strings"
	"testing"
	"time"

	"github.com/vsinghania/el-capitan/internal/config"
)

func clearEnvironment(t *testing.T) {
	t.Helper()
	for _, name := range []string{
		"DATABASE_URL", "DATABASE_TIMEOUT", "MIGRATION_TIMEOUT",
		"MAX_TASK_TIMEOUT", "MAX_ATTEMPT_TIMEOUT", "MAX_RETRY_CAP", "DATABASE_MAX_OPEN_CONNS",
		"DATABASE_MAX_IDLE_CONNS", "MAX_ATTEMPTS", "DEFAULT_MAX_ATTEMPTS",
		"DEFAULT_ATTEMPT_TIMEOUT", "DEFAULT_RETRY_BASE", "DEFAULT_RETRY_CAP",
	} {
		t.Setenv(name, "")
	}
	t.Setenv("DATABASE_URL", "postgres://workflow@localhost/workflow?sslmode=disable")
}

func TestConfigurationDefaultsAndOverrides(t *testing.T) {
	clearEnvironment(t)
	configuration, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	if configuration.DatabaseTimeout != 5*time.Second || configuration.PolicyLimits.MaxAttempts != 10 {
		t.Fatal("unexpected defaults")
	}

	t.Setenv("DATABASE_TIMEOUT", "2s")
	t.Setenv("MAX_ATTEMPTS", "7")
	t.Setenv("DEFAULT_MAX_ATTEMPTS", "2")
	t.Setenv("DEFAULT_ATTEMPT_TIMEOUT", "8s")
	configuration, err = config.Load()
	if err != nil {
		t.Fatal(err)
	}
	if configuration.DatabaseTimeout != 2*time.Second || configuration.PolicyLimits.MaxAttempts != 7 ||
		configuration.DefinitionPolicyDefaults.MaxAttempts != 2 || configuration.DefinitionPolicyDefaults.AttemptTimeout != 8*time.Second {
		t.Fatal("overrides were not applied")
	}
}

func TestInvalidConfigurationDoesNotExposeSecrets(t *testing.T) {
	tests := []struct {
		name  string
		value string
	}{
		{"DATABASE_URL", "postgres://hidden-user:hidden-secret@%xx/workflow"},
		{"DATABASE_URL", "http://hidden-user:hidden-secret@localhost/workflow"},
		{"DATABASE_TIMEOUT", "-1s"},
		{"DATABASE_TIMEOUT", "0s"},
		{"MAX_ATTEMPTS", "0"},
		{"DATABASE_MAX_IDLE_CONNS", "17"},
	}

	for _, test := range tests {
		t.Run(test.name+test.value, func(t *testing.T) {
			clearEnvironment(t)
			t.Setenv(test.name, test.value)
			_, err := config.Load()
			if err == nil {
				t.Fatal("invalid configuration accepted")
			}
			if strings.Contains(err.Error(), "hidden-user") || strings.Contains(err.Error(), "hidden-secret") {
				t.Fatal("configuration error exposed credentials")
			}
		})
	}
}
