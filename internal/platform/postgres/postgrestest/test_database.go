//go:build integration

// Package postgrestest provisions isolated schemas for PostgreSQL integration tests.
package postgrestest

import (
	"context"
	"crypto/rand"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/vsinghania/workflow-engine/internal/platform/postgres"
)

// New opens a test-owned schema and optionally applies engine migrations.
// Cleanup drops only that generated schema and closes the pools it owns.
func New(t *testing.T, migrateSchema bool) (*postgres.Database, postgres.Options) {
	t.Helper()
	databaseURL := os.Getenv("TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Fatal("TEST_DATABASE_URL is required for integration tests")
	}

	options := postgres.Options{
		URL:            databaseURL,
		ConnectTimeout: 5 * time.Second,
		MaxOpenConns:   16,
		MaxIdleConns:   4,
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	admin, err := postgres.Open(ctx, options)
	if err != nil {
		t.Fatalf("connect integration database: %v", err)
	}

	// Quoted generated identifiers cannot contain SQL input from configuration.
	schemaName := "test_" + strings.ToLower(rand.Text())
	quotedSchema := `"` + schemaName + `"`
	if err := admin.ORM().WithContext(ctx).Exec("CREATE SCHEMA " + quotedSchema).Error; err != nil {
		_ = admin.Close()
		t.Fatal(err)
	}

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		if err := admin.ORM().WithContext(cleanupCtx).Exec("DROP SCHEMA " + quotedSchema + " CASCADE").Error; err != nil {
			t.Errorf("clean up owned test schema: %v", err)
		}
		_ = admin.Close()
	})

	parsed, err := url.Parse(databaseURL)
	if err != nil {
		t.Fatal("invalid integration database URL")
	}
	query := parsed.Query()
	query.Set("search_path", schemaName)
	parsed.RawQuery = query.Encode()
	options.URL = parsed.String()

	if migrateSchema {
		if err := postgres.Migrate(ctx, options, 5*time.Second); err != nil {
			t.Fatal(err)
		}
	}

	database, err := postgres.Open(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })
	return database, options
}
