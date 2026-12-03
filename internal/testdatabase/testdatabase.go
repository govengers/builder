// Package testdatabase gives tests a PostgreSQL database with builder's schema (TST-016): one
// server per test binary through govengers/postgrestest, every test its own copy of a template
// the migrations built once.
package testdatabase

import (
	"context"
	"testing"

	"github.com/govengers/postgrestest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
)

// connections is the size of a test's pool and of the template's migration pool.
const connections = 8

// NewServer is the test binary's PostgreSQL: keep it in a package variable and run TestMain
// through its Main. No Fingerprint: the migrations include Go functions, and a fingerprint
// matters only on a long-lived external server.
func NewServer() *postgrestest.Server {
	return postgrestest.New(&postgrestest.Options{Migrate: migrateTemplate})
}

// Pool is a pool on the test's own migrated database, opened as the server opens it, closed and
// dropped after the test.
func Pool(t *testing.T, server *postgrestest.Server) *pgxpool.Pool {
	t.Helper()
	pool, err := database.NewPool(t.Context(), server.Database(t), connections)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

// migrateTemplate runs the migrations on the template database; its pool is closed before it
// returns, as postgrestest requires.
func migrateTemplate(ctx context.Context, connection *pgx.Conn) error {
	pool, err := database.NewPool(ctx, connection.Config().ConnString(), connections)
	if err != nil {
		return err
	}
	defer pool.Close()
	return database.Migrate(ctx, pool)
}
