// Package postgres owns shared PostgreSQL connections and explicit SQL migrations.
// Capability adapters own persistence models; core use cases never receive GORM.
package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"time"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type Options struct {
	URL            string
	ConnectTimeout time.Duration
	MaxOpenConns   int
	MaxIdleConns   int
}

type Database struct {
	orm  *gorm.DB
	pool *sql.DB
}

// ORM supplies the shared connection to infrastructure adapters during wiring.
// Core services receive their own repository interfaces, never this handle.
// The Database owner retains responsibility for closing the connection pool.
func (database *Database) ORM() *gorm.DB {
	return database.orm
}

// Open explicitly connects and verifies the supported PostgreSQL major version.
// The caller owns Close. GORM SQL logging is disabled because query parameters
// may contain payloads, credentials or schema contents.
func Open(ctx context.Context, options Options) (*Database, error) {
	connectionString, err := connectionStringWithTimeout(options)
	if err != nil {
		return nil, err
	}
	database, err := openConnectionPool(connectionString, options)
	if err != nil {
		return nil, err
	}
	if err := database.verifyConnection(ctx); err != nil {
		_ = database.Close()
		return nil, err
	}
	return database, nil
}

func connectionStringWithTimeout(options Options) (string, error) {
	if options.ConnectTimeout < time.Millisecond || options.MaxOpenConns < 1 {
		return "", errors.New("invalid database timeout or pool size")
	}

	if options.MaxIdleConns < 0 || options.MaxIdleConns > options.MaxOpenConns {
		return "", errors.New("invalid database idle connection count")
	}

	connectionURL, err := url.Parse(options.URL)
	if err != nil || connectionURL.Hostname() == "" {
		return "", errors.New("invalid PostgreSQL URL")
	}

	// Driver connection establishment must also be bounded outside PingContext.
	query := connectionURL.Query()
	connectSeconds := max(1, int(options.ConnectTimeout.Round(time.Second)/time.Second))
	query.Set("connect_timeout", strconv.Itoa(connectSeconds))
	connectionURL.RawQuery = query.Encode()

	return connectionURL.String(), nil
}

func openConnectionPool(connectionString string, options Options) (*Database, error) {
	orm, err := gorm.Open(postgres.New(postgres.Config{
		DSN: connectionString,
	}), &gorm.Config{
		DisableAutomaticPing: true,
		Logger:               logger.Discard,
	})
	if err != nil {
		return nil, fmt.Errorf("initialize PostgreSQL driver: %w", err)
	}

	pool, err := orm.DB()
	if err != nil {
		return nil, fmt.Errorf("obtain PostgreSQL pool: %w", err)
	}

	pool.SetMaxOpenConns(options.MaxOpenConns)
	pool.SetMaxIdleConns(options.MaxIdleConns)
	pool.SetConnMaxLifetime(30 * time.Minute)
	pool.SetConnMaxIdleTime(5 * time.Minute)

	database := &Database{
		orm:  orm,
		pool: pool,
	}

	return database, nil
}

func (database *Database) verifyConnection(ctx context.Context) error {
	if err := database.Ping(ctx); err != nil {
		return fmt.Errorf("connect PostgreSQL: %w", err)
	}

	var version int
	result := database.orm.WithContext(ctx).
		Raw("SELECT current_setting('server_version_num')::integer").
		Scan(&version)
	if result.Error != nil {
		return fmt.Errorf("read PostgreSQL version: %w", result.Error)
	}

	if version/10000 != 18 {
		return errors.New("PostgreSQL 18 is required")
	}

	return nil
}

func (database *Database) Ping(ctx context.Context) error {
	return database.pool.PingContext(ctx)
}

func (database *Database) Close() error {
	return database.pool.Close()
}

func (database *Database) CheckSchema(ctx context.Context) error {
	var current struct {
		Version uint
		Dirty   bool
	}

	result := database.orm.WithContext(ctx).Table("schema_migrations").Take(&current)
	if result.Error != nil {
		return fmt.Errorf("check database schema: %w: %w", ErrSchemaVersion, result.Error)
	}

	if current.Dirty || current.Version != schemaVersion {
		return ErrSchemaVersion
	}

	return nil
}
