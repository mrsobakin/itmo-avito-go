//go:build integration

package pgtest

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/mrsobakin/itmo-avito-go/internal/config"
	"github.com/mrsobakin/itmo-avito-go/internal/infra/postgres"
)

const Timeout = 3 * time.Second

func Pool(t *testing.T) *pgxpool.Pool {
	t.Helper()

	return open(t, databaseURL(t))
}

func Isolated(t *testing.T, tables ...string) *pgxpool.Pool {
	t.Helper()

	base := Pool(t)
	schema := "test_" + strings.ReplaceAll(uuid.NewString(), "-", "")

	_, err := base.Exec(t.Context(), "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize())
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), Timeout)
		defer cancel()

		_, err := base.Exec(ctx, "DROP SCHEMA "+pgx.Identifier{schema}.Sanitize()+" CASCADE")
		require.NoError(t, err)
	})

	for _, table := range tables {
		_, err := base.Exec(t.Context(), fmt.Sprintf("CREATE TABLE %s (LIKE %s INCLUDING ALL)",
			pgx.Identifier{schema, table}.Sanitize(), pgx.Identifier{"public", table}.Sanitize()))
		require.NoError(t, err)
	}

	dsn, err := url.Parse(databaseURL(t))
	require.NoError(t, err)

	query := dsn.Query()
	query.Set("search_path", schema)
	dsn.RawQuery = query.Encode()

	return open(t, dsn.String())
}

func databaseURL(t *testing.T) string {
	t.Helper()

	value := os.Getenv("DATABASE_URL")
	if value == "" {
		t.Fatal("DATABASE_URL is required for integration tests")
	}

	return value
}

func open(t *testing.T, dsn string) *pgxpool.Pool {
	t.Helper()

	pool, err := postgres.Open(t.Context(), config.Database{
		URL:             dsn,
		MaxConns:        4,
		MaxConnLifetime: time.Minute,
		ConnectTimeout:  Timeout,
	}, tracenoop.NewTracerProvider(), metricnoop.NewMeterProvider())
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	return pool
}

func DeleteTrips(t *testing.T, pool *pgxpool.Pool, ids ...uuid.UUID) {
	t.Helper()

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), Timeout)
		defer cancel()

		_, err := pool.Exec(ctx, "DELETE FROM trips WHERE id = ANY($1)", ids)
		require.NoError(t, err)
	})
}

func Count(t *testing.T, pool *pgxpool.Pool, query string, args ...any) int {
	t.Helper()

	var count int
	require.NoError(t, pool.QueryRow(t.Context(), query, args...).Scan(&count))

	return count
}
