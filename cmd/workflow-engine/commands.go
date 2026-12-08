package main

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/vsinghania/workflow-engine/internal/config"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres"
)

func run(ctx context.Context, arguments []string) error {
	if len(arguments) > 0 {
		switch arguments[0] {
		case "tenant", "api-key", "operator-key", "global-definition", "builtin":
			return runAdminCLI(ctx, arguments)
		}
	}
	command, err := parseCommand(arguments)
	if err != nil {
		return err
	}
	configuration, err := config.Load()
	if err != nil {
		return &commandError{message: err.Error(), cause: err}
	}
	switch command {
	case "migrate":
		return migrateDatabase(ctx, configuration)
	case "check":
		return checkStartup(ctx, configuration)
	case "serve":
		return serveEngine(ctx, configuration)
	}
	return errors.New(usage)
}

func parseCommand(arguments []string) (string, error) {
	if len(arguments) != 1 {
		return "", errors.New(usage)
	}
	switch arguments[0] {
	case "migrate", "check", "serve":
		return arguments[0], nil
	default:
		return "", errors.New(usage)
	}
}

func migrateDatabase(ctx context.Context, configuration config.Config) error {
	startedAt := time.Now()
	if err := postgres.Migrate(ctx, databaseOptions(configuration), configuration.MigrationTimeout); err != nil {
		return &commandError{message: "database migration failed", cause: err}
	}
	slog.InfoContext(ctx, "database migrations applied", "duration_ms", time.Since(startedAt).Milliseconds())
	return nil
}

func checkStartup(ctx context.Context, configuration config.Config) error {
	engine, err := initializeEngine(ctx, configuration)
	if err != nil {
		return err
	}
	defer engine.database.Close()
	return nil
}

func serveEngine(ctx context.Context, configuration config.Config) error {
	server, err := config.LoadServer(configuration.LegacyExecution)
	if err != nil {
		return &commandError{message: err.Error(), cause: err}
	}
	engine, err := initializeEngine(ctx, configuration)
	if err != nil {
		return err
	}
	defer engine.database.Close()
	return serve(ctx, engine.database, serverOptions{
		Runtime:                  server,
		Definitions:              engine.definitions,
		PolicyLimits:             configuration.PolicyLimits,
		DefinitionPolicyDefaults: configuration.DefinitionPolicyDefaults,
	})
}
