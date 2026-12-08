package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/vsinghania/workflow-engine/internal/config"
	"github.com/vsinghania/workflow-engine/internal/platform/postgres"
	"github.com/vsinghania/workflow-engine/internal/task"
	taskServiceFactory "github.com/vsinghania/workflow-engine/internal/task/factory"
)

type engineRuntime struct {
	database    *postgres.Database
	definitions []task.Definition
}

// initializeEngine returns ownership of the database only after startup succeeds.
// Each command closes it after its work, including the complete HTTP drain.
func initializeEngine(ctx context.Context, configuration config.Config) (*engineRuntime, error) {
	operationCtx, cancel := context.WithTimeout(ctx, configuration.DatabaseTimeout)
	defer cancel()
	database, err := openReadyDatabase(operationCtx, databaseOptions(configuration))
	if err != nil {
		return nil, err
	}
	if !configuration.LegacyExecution {
		return &engineRuntime{database: database}, nil
	}
	definitions, err := initializeLegacyCatalog(operationCtx, database, configuration)
	if err != nil {
		_ = database.Close()
		return nil, err
	}
	return &engineRuntime{database: database, definitions: definitions}, nil
}

func initializeLegacyCatalog(ctx context.Context, database *postgres.Database, configuration config.Config) ([]task.Definition, error) {
	startedAt := time.Now()
	definitions, err := readCatalog(configuration.CatalogPath)
	if err != nil {
		return nil, &commandError{message: "task catalog could not be read", cause: err}
	}
	if err := registerCatalog(ctx, database, definitions, configuration.PolicyLimits); err != nil {
		return nil, err
	}
	slog.InfoContext(ctx, "legacy task catalog registered",
		"task_type_count", len(definitions),
		"duration_ms", time.Since(startedAt).Milliseconds(),
	)
	return definitions, nil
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

func registerCatalog(ctx context.Context, database *postgres.Database, definitions []task.Definition, limits task.PolicyLimits) error {
	service, err := taskServiceFactory.NewPostgresService(database, limits)
	if err != nil {
		return &commandError{message: "catalog configuration is invalid", cause: err}
	}
	if err := service.RegisterCatalog(ctx, definitions); err != nil {
		return catalogRegistrationError(err)
	}
	return nil
}

func databaseOptions(configuration config.Config) postgres.Options {
	return postgres.Options{
		URL:            configuration.DatabaseURL,
		ConnectTimeout: configuration.DatabaseTimeout,
		MaxOpenConns:   configuration.MaxOpenConns,
		MaxIdleConns:   configuration.MaxIdleConns,
	}
}

func readCatalog(path string) ([]task.Definition, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open task catalog: %w", err)
	}
	defer file.Close()

	return config.ReadCatalog(file)
}
