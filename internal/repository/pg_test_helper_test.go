package repository

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/PonParthiban/shopstream-go/migrations"
	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/pgx/v5"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

const defaultTestDatabaseURL = "postgres://shopstream:shopstream_dev_password@localhost:5433/shopstream?sslmode=disable"

func setupTestPostgresPool(t *testing.T) *pgxpool.Pool {
	t.Helper()

	if os.Getenv("INTEGRATION_TESTS") != "true" {
		t.Skip("skipping Postgres integration test; set INTEGRATION_TESTS=true to run")
	}

	dbURL := strings.TrimSpace(os.Getenv("TEST_DATABASE_URL"))
	if dbURL == "" {
		dbURL = strings.TrimSpace(os.Getenv("DATABASE_URL"))
	}
	if dbURL == "" {
		dbURL = defaultTestDatabaseURL
	}

	applyTestMigrations(t, dbURL)

	ctx := context.Background()
	pool, err := NewPGXPool(ctx, dbURL)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	_, err = pool.Exec(ctx, "TRUNCATE TABLE notifications, processed_events, outbox_events, order_items, orders, products, users CASCADE")
	require.NoError(t, err)

	return pool
}

func applyTestMigrations(t *testing.T, dbURL string) {
	t.Helper()

	sourceDriver, err := iofs.New(migrations.FS, ".")
	require.NoError(t, err)

	migrateURL := toPGX5MigrateURL(dbURL)
	m, err := migrate.NewWithSourceInstance("iofs", sourceDriver, migrateURL)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = m.Close()
	})

	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		require.NoError(t, err)
	}
}

func toPGX5MigrateURL(dbURL string) string {
	switch {
	case strings.HasPrefix(dbURL, "postgresql://"):
		return "pgx5://" + strings.TrimPrefix(dbURL, "postgresql://")
	case strings.HasPrefix(dbURL, "postgres://"):
		return "pgx5://" + strings.TrimPrefix(dbURL, "postgres://")
	default:
		return dbURL
	}
}
