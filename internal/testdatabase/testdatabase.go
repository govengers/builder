// Package testdatabase gives tests a PostgreSQL database with builder's schema (TST-016): one
// server per test binary through govengers/postgrestest, every test its own copy of a template
// the migrations built once.
package testdatabase

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/govengers/postgrestest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
)

// connections is the size of a test's pool and of the template's migration pool.
const connections = 8

// NewServer is the test binary's PostgreSQL: keep it in a package variable and run TestMain
// through its Main. No Fingerprint: the migrations include Go functions, and a fingerprint
// matters only on a long-lived external server.
func NewServer() *postgrestest.Server {
	return postgrestest.New(&postgrestest.Options{Migrate: migrateTemplate})
}

// Maintained is server with a second template, which also holds the fact partitions of today and
// the days ahead. It is for a database handed to what maintains the facts at its start, a server or
// a test application: that finds the days there instead of attaching them one by one, which was a
// third of the processor time of the service's tests. Every other test keeps server's own, without
// days. The template is built once a test binary and dropped with it; a binary that runs past a
// midnight creates the missing day at each start, as a server does.
func Maintained(server *postgrestest.Server) *postgrestest.Server {
	maintained.Lock()
	defer maintained.Unlock()
	if known, built := maintained.of[server]; built {
		return known
	}
	second := server.WithTemplate(&postgrestest.Options{Migrate: migrateMaintained})
	maintained.of[server] = second
	return second
}

// maintained are the servers Maintained answered, so their templates are built once.
var maintained = struct {
	sync.Mutex
	of map[*postgrestest.Server]*postgrestest.Server
}{of: map[*postgrestest.Server]*postgrestest.Server{}}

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

// migrateMaintained is migrateTemplate with the facts maintained once.
func migrateMaintained(ctx context.Context, connection *pgx.Conn) error {
	if err := migrateTemplate(ctx, connection); err != nil {
		return err
	}
	pool, err := database.NewPool(ctx, connection.Config().ConnString(), connections)
	if err != nil {
		return err
	}
	defer pool.Close()
	facts, err := repository.NewFactRepository(&repository.FactRepositoryOptions{Pool: pool})
	if err != nil {
		return err
	}
	// The record has no fact yet, so the policy's first day only has to lie before today, its
	// bounds of a run only have to be positive, and nothing expires.
	policy := repository.MaintenancePolicy{DaysAhead: model.FactDaysAhead, FirstDay: time.Now().UTC().AddDate(0, 0, -1).Truncate(24 * time.Hour), BatchSize: 1}
	for _, table := range repository.FactTables {
		done, err := facts.Maintain(ctx, table, policy)
		if err != nil {
			return err
		}
		if !done {
			return errors.New("the template's facts are maintained by another")
		}
	}
	return nil
}
