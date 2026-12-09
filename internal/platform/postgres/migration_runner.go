package postgres

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"time"

	"github.com/golang-migrate/migrate/v4"
	pgxmigrate "github.com/golang-migrate/migrate/v4/database/pgx/v5"
	"github.com/golang-migrate/migrate/v4/source/iofs"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

var (
	ErrSchemaVersion            = errors.New("database schema is missing, dirty or incompatible")
	ErrImmutableContractUpgrade = errors.New("existing task definition versions use the previous contract hash")
)

const (
	schemaVersion                  = 10
	firstSupportedMigrationVersion = 7
)

// Migrate owns a dedicated connection pool. Cancellation stops between migration
// files; lock and statement timeouts bound an in-flight database operation.
// There is deliberately no implicit startup migration or reset operation.
func Migrate(ctx context.Context, options Options, timeout time.Duration) error {
	options, err := migrationConnectionOptions(options, timeout)
	if err != nil {
		return err
	}
	database, err := Open(ctx, options)
	if err != nil {
		return err
	}
	defer database.Close()
	runner, err := newMigrationRunner(database, timeout)
	if err != nil {
		return err
	}
	defer runner.Close()
	if err := checkMigrationState(ctx, database, runner); err != nil {
		return err
	}
	return applyMigrations(ctx, runner)
}

func migrationConnectionOptions(options Options, timeout time.Duration) (Options, error) {
	if timeout < time.Millisecond {
		return Options{}, errors.New("migration timeout must be positive")
	}

	// The migration library acquires advisory locks using a background context.
	// Bound that server-side wait as well as its context-aware migration statements.
	parsedURL, err := url.Parse(options.URL)
	if err != nil {
		return Options{}, errors.New("invalid PostgreSQL URL")
	}
	query := parsedURL.Query()
	query.Set("lock_timeout", strconv.FormatInt(timeout.Milliseconds(), 10))
	query.Set("statement_timeout", strconv.FormatInt(timeout.Milliseconds(), 10))
	parsedURL.RawQuery = query.Encode()
	options.URL = parsedURL.String()

	return options, nil
}

func newMigrationRunner(database *Database, timeout time.Duration) (*migrate.Migrate, error) {
	driver, err := pgxmigrate.WithInstance(database.pool, &pgxmigrate.Config{
		StatementTimeout: timeout,
	})
	if err != nil {
		return nil, fmt.Errorf("initialize migration driver: %w", err)
	}

	source, err := iofs.New(migrationFiles, "migrations")
	if err != nil {
		_ = driver.Close()
		return nil, fmt.Errorf("load embedded migrations: %w", err)
	}

	runner, err := migrate.NewWithInstance("iofs", source, "pgx5", driver)
	if err != nil {
		_ = source.Close()
		_ = driver.Close()
		return nil, fmt.Errorf("initialize migrations: %w", err)
	}

	runner.LockTimeout = timeout
	return runner, nil
}

func checkMigrationState(ctx context.Context, database *Database, runner *migrate.Migrate) error {
	version, dirty, err := runner.Version()
	if err != nil && !errors.Is(err, migrate.ErrNilVersion) {
		return fmt.Errorf("read migration state: %w", err)
	}
	if dirty || err == nil && (version < firstSupportedMigrationVersion || version > schemaVersion) {
		return ErrSchemaVersion
	}
	if err == nil && version < 9 {
		// Existing versions advertise immutable hashes to workers. Detect the
		// incompatible upgrade before the migration runner can mark it dirty.
		var contractsExist bool
		if err := database.orm.WithContext(ctx).Raw("SELECT EXISTS (SELECT 1 FROM task_definition_versions)").Scan(&contractsExist).Error; err != nil {
			return fmt.Errorf("inspect existing definition contracts: %w", err)
		}
		if contractsExist {
			return ErrImmutableContractUpgrade
		}
	}
	return nil
}

func applyMigrations(ctx context.Context, runner *migrate.Migrate) error {
	stopCancellation := context.AfterFunc(ctx, func() {
		runner.GracefulStop <- true
	})
	defer stopCancellation()

	if err := ctx.Err(); err != nil {
		return err
	}

	if err := runner.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return fmt.Errorf("apply migrations: %w", err)
	}

	return ctx.Err()
}
