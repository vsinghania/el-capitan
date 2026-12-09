package main

import (
	"context"

	"github.com/vsinghania/workflow-engine/internal/config"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres"
)

// openEngineDatabase returns ownership of a connection with the current schema.
// Each command closes it after its work, including the complete HTTP drain.
func openEngineDatabase(ctx context.Context, configuration config.Config) (*postgres.Database, error) {
	operationCtx, cancel := context.WithTimeout(ctx, configuration.DatabaseTimeout)
	defer cancel()
	return openReadyDatabase(operationCtx, databaseOptions(configuration))
}

func openReadyDatabase(ctx context.Context, options postgres.Options) (*postgres.Database, error) {
	database, err := postgres.Open(ctx, options)
	if err != nil {
		return nil, &commandError{message: "PostgreSQL connection failed", cause: err}
	}
	if err := database.CheckSchema(ctx); err != nil {
		_ = database.Close()
		return nil, &commandError{message: "database schema is not ready; run migrate", cause: err}
	}
	return database, nil
}

func databaseOptions(configuration config.Config) postgres.Options {
	return postgres.Options{
		URL:            configuration.DatabaseURL,
		ConnectTimeout: configuration.DatabaseTimeout,
		MaxOpenConns:   configuration.MaxOpenConns,
		MaxIdleConns:   configuration.MaxIdleConns,
	}
}
