// Package config reads process and file configuration at the application boundary.
package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"time"

	"github.com/vsinghania/el-capitan/internal/task/taskpolicy"
)

type Config struct {
	DatabaseURL              string
	DatabaseTimeout          time.Duration
	MigrationTimeout         time.Duration
	MaxOpenConns             int
	MaxIdleConns             int
	PolicyLimits             taskpolicy.PolicyLimits
	DefinitionPolicyDefaults taskpolicy.Policy
}

// Load reports configuration field names without echoing connection strings.
func Load() (Config, error) {
	configuration := Config{
		DatabaseURL:              os.Getenv("DATABASE_URL"),
		DatabaseTimeout:          5 * time.Second,
		MigrationTimeout:         30 * time.Second,
		MaxOpenConns:             16,
		MaxIdleConns:             4,
		PolicyLimits:             taskpolicy.DefaultPolicyLimits(),
		DefinitionPolicyDefaults: taskpolicy.DefaultPolicy(),
	}

	if err := validateDatabaseURL(configuration.DatabaseURL); err != nil {
		return Config{}, err
	}

	if err := configuration.loadDurationOverrides(); err != nil {
		return Config{}, err
	}
	if err := configuration.loadIntegerOverrides(); err != nil {
		return Config{}, err
	}

	if err := configuration.DefinitionPolicyDefaults.Validate(configuration.PolicyLimits); err != nil {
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
		{"MAX_TASK_TIMEOUT", &configuration.PolicyLimits.MaxTaskTimeout},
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
		name    string
		minimum int
		target  *int
	}{
		{"DATABASE_MAX_OPEN_CONNS", 1, &configuration.MaxOpenConns},
		{"DATABASE_MAX_IDLE_CONNS", 1, &configuration.MaxIdleConns},
		{"MAX_ATTEMPTS", 1, &configuration.PolicyLimits.MaxAttempts},
		{"DEFAULT_MAX_ATTEMPTS", 1, &configuration.DefinitionPolicyDefaults.MaxAttempts},
		{"MAX_SUSPENSIONS", 0, &configuration.PolicyLimits.MaxSuspensions},
		{"DEFAULT_MAX_SUSPENSIONS", 0, &configuration.DefinitionPolicyDefaults.MaxSuspensions},
	}

	for _, field := range fields {
		value := os.Getenv(field.name)
		if value == "" {
			continue
		}

		number, err := strconv.Atoi(value)
		if err != nil || number < field.minimum || number > 100 {
			return fmt.Errorf("%s must be an integer between %d and 100", field.name, field.minimum)
		}
		*field.target = number
	}

	return nil
}
