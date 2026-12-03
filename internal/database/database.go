// Package database opens the pool and migrates the schema with goose (DAT-005): builder's
// tables in migrations/*.sql, livewire's SQL and the tables of govengers/jobs in Go migrations,
// since both libraries ship their DDL as Go constants.
package database

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"io/fs"

	jobspostgres "github.com/govengers/jobs/postgresadapter"
	livewirepostgres "github.com/govengers/livewire/postgresadapter"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
)

//go:embed migrations/*.sql
var migrations embed.FS

// The versions of the Go migrations, after the SQL file of the same number range.
const (
	livewireSchemaVersion = 2
	jobsSchemaVersion     = 3
)

// migrationTimeouts bound a Go migration's waits for a lock and its statements, inside its own
// transaction, as every SQL migration does (DAT-006).
const migrationTimeouts = "SET LOCAL lock_timeout = '5s'; SET LOCAL statement_timeout = '60s'"

// LiveTables are the tables whose changes reach the live reads (livewire's change feed).
var LiveTables = []string{"projects", "recipes", "runs", "api_keys"}

// NewPool opens the pool with an explicit size (DAT-020); every query counts on the wide event
// of its context (CountQueries).
func NewPool(ctx context.Context, url string, maximumConnections int32) (*pgxpool.Pool, error) {
	configuration, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parse the database URL: %w", err)
	}
	configuration.MaxConns = maximumConnections
	configuration.ConnConfig.Tracer = queryTracer{}
	pool, err := pgxpool.NewWithConfig(ctx, configuration)
	if err != nil {
		return nil, fmt.Errorf("open the database: %w", err)
	}
	return pool, nil
}

// Migrate applies every migration that has not run yet, under goose's session lock, so two
// replicas starting at once migrate one after the other.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	database := stdlib.OpenDBFromPool(pool)
	defer func() { _ = database.Close() }() // the pool stays open; closing the wrapper only releases it
	files, err := fs.Sub(migrations, "migrations")
	if err != nil {
		return fmt.Errorf("migrations: %w", err)
	}
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return fmt.Errorf("migrations: %w", err)
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, database, files, goose.WithSessionLocker(locker), goose.WithGoMigrations(
		goose.NewGoMigration(livewireSchemaVersion, &goose.GoFunc{RunTx: livewireSchema}, nil),
		goose.NewGoMigration(jobsSchemaVersion, &goose.GoFunc{RunTx: execute(migrationTimeouts, jobspostgres.MigrationV1)}, nil),
	))
	if err != nil {
		return fmt.Errorf("migrations: %w", err)
	}
	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	return nil
}

// livewireSchema is livewire's SQL: the trigger function, a notify trigger per live table and
// the tables of the stored filters, the idempotency records and the audit.
func livewireSchema(ctx context.Context, transaction *sql.Tx) error {
	statements := []string{migrationTimeouts, livewirepostgres.TriggerFunctionSQL}
	for _, table := range LiveTables {
		statements = append(statements, livewirepostgres.TriggerSQL(table))
	}
	statements = append(statements, livewirepostgres.FiltersSQL, livewirepostgres.IdempotencySQL, livewirepostgres.AuditSQL)
	return execute(statements...)(ctx, transaction)
}

// execute is a migration that runs the statements in order.
func execute(statements ...string) func(ctx context.Context, transaction *sql.Tx) error {
	return func(ctx context.Context, transaction *sql.Tx) error {
		for _, statement := range statements {
			if _, err := transaction.ExecContext(ctx, statement); err != nil {
				return err
			}
		}
		return nil
	}
}
