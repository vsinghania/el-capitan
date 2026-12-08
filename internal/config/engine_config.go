// Package config reads process and file configuration at the application boundary.
package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"time"

	"github.com/vsinghania/workflow-engine/internal/task"
)

type Config struct {
	DatabaseURL              string
	LegacyExecution          bool
	CatalogPath              string
	DatabaseTimeout          time.Duration
	MigrationTimeout         time.Duration
	MaxOpenConns             int
	MaxIdleConns             int
	PolicyLimits             task.PolicyLimits
	DefinitionPolicyDefaults task.Policy
}

// Load reports configuration field names without echoing connection strings.
func Load() (Config, error) {
	configuration := Config{
		DatabaseURL:              os.Getenv("DATABASE_URL"),
		CatalogPath:              "config/tasks.json",
		DatabaseTimeout:          5 * time.Second,
		MigrationTimeout:         30 * time.Second,
		MaxOpenConns:             16,
		MaxIdleConns:             4,
		PolicyLimits:             task.DefaultPolicyLimits(),
		DefinitionPolicyDefaults: task.DefaultPolicy(),
	}

	if enabled := os.Getenv("ENABLE_LEGACY_EXECUTION"); enabled != "" {
		switch enabled {
		case "true":
			configuration.LegacyExecution = true
		case "false":
		default:
			return Config{}, errors.New("ENABLE_LEGACY_EXECUTION must be true or false")
		}
	}

	if err := validateDatabaseURL(configuration.DatabaseURL); err != nil {
		return Config{}, err
	}

	if path := os.Getenv("CATALOG_PATH"); path != "" {
		configuration.CatalogPath = path
	}

	if err := configuration.loadDurationOverrides(); err != nil {
		return Config{}, err
	}
	if err := configuration.loadIntegerOverrides(); err != nil {
		return Config{}, err
	}

	if configuration.MaxIdleConns > configuration.MaxOpenConns {
		return Config{}, errors.New("DATABASE_MAX_IDLE_CONNS must not exceed DATABASE_MAX_OPEN_CONNS")
	}

	return configuration, nil
}

func validateDatabaseURL(value string) error {
	parsed, err := url.Parse(value)
	if err != nil || parsed.Hostname() == "" || parsed.Path == "" || parsed.Path == "/" {
		return errors.New("DATABASE_URL must be a PostgreSQL URL with a host and database name")
	}

	if parsed.Scheme != "postgres" && parsed.Scheme != "postgresql" {
		return errors.New("DATABASE_URL must use postgres or postgresql")
	}

	if parsed.Fragment != "" {
		return errors.New("DATABASE_URL must not contain a fragment")
	}

	return nil
}

func (configuration *Config) loadDurationOverrides() error {
	fields := []struct {
		name   string
		target *time.Duration
	}{
		{"DATABASE_TIMEOUT", &configuration.DatabaseTimeout},
		{"MIGRATION_TIMEOUT", &configuration.MigrationTimeout},
		{"MAX_ATTEMPT_TIMEOUT", &configuration.PolicyLimits.MaxAttemptTimeout},
		{"MAX_RETRY_CAP", &configuration.PolicyLimits.MaxRetryCap},
		{"DEFAULT_ATTEMPT_TIMEOUT", &configuration.DefinitionPolicyDefaults.AttemptTimeout},
		{"DEFAULT_RETRY_BASE", &configuration.DefinitionPolicyDefaults.RetryBase},
		{"DEFAULT_RETRY_CAP", &configuration.DefinitionPolicyDefaults.RetryCap},
	}

	for _, field := range fields {
		value := os.Getenv(field.name)
		if value == "" {
			continue
		}

		duration, err := time.ParseDuration(value)
		if err != nil || duration < time.Millisecond || duration > 24*time.Hour {
			return fmt.Errorf("%s must be a duration between 1ms and 24h", field.name)
		}
		*field.target = duration
	}

	return nil
}

func (configuration *Config) loadIntegerOverrides() error {
	fields := []struct {
		name   string
		target *int
	}{
		{"DATABASE_MAX_OPEN_CONNS", &configuration.MaxOpenConns},
		{"DATABASE_MAX_IDLE_CONNS", &configuration.MaxIdleConns},
		{"MAX_ATTEMPTS", &configuration.PolicyLimits.MaxAttempts},
		{"DEFAULT_MAX_ATTEMPTS", &configuration.DefinitionPolicyDefaults.MaxAttempts},
	}

	for _, field := range fields {
		value := os.Getenv(field.name)
		if value == "" {
			continue
		}

		number, err := strconv.Atoi(value)
		if err != nil || number < 1 || number > 100 {
			return fmt.Errorf("%s must be an integer between 1 and 100", field.name)
		}
		*field.target = number
	}

	return nil
}
