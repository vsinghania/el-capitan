package config_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/internal/config"
	"github.com/vsinghania/workflow-engine/internal/task"
)

func clearEnvironment(t *testing.T) {
	t.Helper()
	for _, name := range []string{
		"DATABASE_URL", "CATALOG_PATH", "DATABASE_TIMEOUT", "MIGRATION_TIMEOUT",
		"MAX_ATTEMPT_TIMEOUT", "MAX_RETRY_CAP", "DATABASE_MAX_OPEN_CONNS",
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

func TestCatalogDefaultsExplicitZeroAndOverflow(t *testing.T) {
	const prefix = `{"tasks":[{"type":"demo.sum.v1","input_schema":true,"output_schema":true`

	definitions, err := config.ReadCatalog(strings.NewReader(prefix + `}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if definitions[0].Policy != task.DefaultPolicy() {
		t.Fatal("omitted policy fields did not use defaults")
	}

	definitions, err = config.ReadCatalog(strings.NewReader(prefix + `,"policy":{"max_attempts":0}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	err = definitions[0].Policy.Validate(task.DefaultPolicyLimits())
	if !errors.Is(err, task.ErrInvalidPolicy) {
		t.Fatal("explicit zero was silently defaulted")
	}

	for _, document := range []string{
		prefix + `,"policy":{"retry_cap_ms":9223372036854775807}}]}`,
		prefix + `,"typo":1}]}`,
		prefix + `,"type":"another.v1"}]}`,
		`{"tasks":[]}`,
	} {
		if _, err := config.ReadCatalog(strings.NewReader(document)); err == nil {
			t.Fatal("invalid catalog document accepted")
		}
	}
}
