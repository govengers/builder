// Package database opens the pool and migrates the schema with goose (DAT-005): builder's
// tables in migrations/*.sql, livewire's SQL and the tables of govengers/jobs in Go migrations,
// since both libraries ship their DDL as Go constants.
package database

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"sync"

	jobspostgres "github.com/govengers/jobs/postgresadapter"
	livewirepostgres "github.com/govengers/livewire/postgresadapter"
	"github.com/jackc/pgx/v5"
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
	agentsLiveVersion     = 17
	rollupsLiveVersion    = 29
	unitsLiveVersion      = 71
)

// migrationTimeouts bound a Go migration's waits for a lock and its statements, inside its own
// transaction, as every SQL migration does (DAT-006).
const migrationTimeouts = "SET LOCAL lock_timeout = '5s'; SET LOCAL statement_timeout = '60s'"

// LiveTables are the tables whose changes reach the live reads (livewire's change feed) since
// migration 2; agents joined with migration 17, run_rollups with migration 29,
// run_units, partitioned by run, with migration 71.
var LiveTables = []string{"projects", "recipes", "runs", "api_keys"}

// NewPool opens the pool with an explicit size (DAT-020); every query counts on the wide event
// of its context (CountQueries).
func NewPool(ctx context.Context, url string, maximumConnections int32) (*pgxpool.Pool, error) {
	configuration, err := PoolConfig(url, maximumConnections, nil)
	if err != nil {
		return nil, err
	}
	return Open(ctx, configuration)
}

// Watcher hears of what the pool's statements leave unknown (B81): Lost of a statement whose
// connection broke under it while its context still ran (the database or the network went),
// Unsettled of a commit that was sent and failed without the database's answer (a timeout, a
// cancel, a lost connection), so it may still have committed. Both run before the failed
// statement returns to its caller.
type Watcher interface {
	Lost(connection *pgx.Conn)
	Unsettled(connection *pgx.Conn, err error)
}

// PoolConfig is the configuration of a pool of maximumConnections whose queries count on the wide
// event of their context (CountQueries). watcher, when not nil, hears of every statement the
// Watcher names.
func PoolConfig(url string, maximumConnections int32, watcher Watcher) (*pgxpool.Config, error) {
	configuration, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parse the database URL: %w", err)
	}
	configuration.MaxConns = maximumConnections
	WatchStatements(configuration.ConnConfig, watcher)
	return configuration, nil
}

// Open opens a pool of configuration; it connects nothing yet.
func Open(ctx context.Context, configuration *pgxpool.Config) (*pgxpool.Pool, error) {
	pool, err := pgxpool.NewWithConfig(ctx, configuration)
	if err != nil {
		return nil, fmt.Errorf("open the database: %w", err)
	}
	return pool, nil
}

// Migrate applies every migration that has not run yet, under goose's session lock, so two
// processes migrating at once migrate one after the other.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	database := stdlib.OpenDBFromPool(pool)
	defer func() { _ = database.Close() }() // the pool stays open; closing the wrapper only releases it
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return fmt.Errorf("migrations: %w", err)
	}
	return migrate(ctx, database, goose.WithSessionLocker(locker))
}

// MigrateSession applies every migration that has not run yet on database, a handle of the
// leader's one lock session (design B81): the leader's lock serialises the migrations, and goose's
// own lock would take a second session.
func MigrateSession(ctx context.Context, database *sql.DB) error {
	// a warned commit of a migration leaves a schema that a failover may lose (B81)
	return Confirmed(ctx, func(ctx context.Context) error { return migrate(ctx, database) })
}

func migrate(ctx context.Context, database *sql.DB, options ...goose.ProviderOption) error {
	provider, err := newProvider(database, options...)
	if err != nil {
		return err
	}
	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	return nil
}

// newProvider is goose's provider of every migration, the SQL files and the Go functions.
func newProvider(database *sql.DB, options ...goose.ProviderOption) (*goose.Provider, error) {
	files, err := fs.Sub(migrations, "migrations")
	if err != nil {
		return nil, fmt.Errorf("migrations: %w", err)
	}
	options = append(options, goose.WithGoMigrations(
		goose.NewGoMigration(livewireSchemaVersion, &goose.GoFunc{RunTx: livewireSchema}, nil),
		goose.NewGoMigration(jobsSchemaVersion, &goose.GoFunc{RunTx: execute(migrationTimeouts, jobspostgres.MigrationV1)}, nil),
		// The agents' changes reach the live resource agents (B82); the table is 00015's.
		goose.NewGoMigration(agentsLiveVersion, &goose.GoFunc{RunTx: execute(migrationTimeouts, livewirepostgres.TriggerSQL("agents"))}, nil),
		// The rollups' changes reach the live read insights (B118); the table is 00028's.
		goose.NewGoMigration(rollupsLiveVersion, &goose.GoFunc{RunTx: execute(migrationTimeouts, livewirepostgres.TriggerSQL("run_rollups"))}, nil),
		// A unit's changes reach the live reads of its own run's units; the table is 00056's.
		goose.NewGoMigration(unitsLiveVersion, &goose.GoFunc{RunTx: execute(migrationTimeouts, livewirepostgres.PartitionedTriggerSQL("run_units", "run_id"))}, nil),
	))
	provider, err := goose.NewProvider(goose.DialectPostgres, database, files, options...)
	if err != nil {
		return nil, fmt.Errorf("migrations: %w", err)
	}
	return provider, nil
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

// ErrSchemaNewer is a database a newer release migrated.
var ErrSchemaNewer = errors.New("the database's schema is newer than this release's")

// RefuseNewerSchema fails with ErrSchemaNewer when the database holds a migration this release
// has not (B160). It reads only, and passes a database nobody migrated yet.
func RefuseNewerSchema(ctx context.Context, connection *pgx.Conn) error {
	var migrated bool
	if err := connection.QueryRow(ctx, "SELECT to_regclass('goose_db_version') IS NOT NULL").Scan(&migrated); err != nil {
		return fmt.Errorf("read the schema's version: %w", err)
	}
	if !migrated {
		return nil
	}
	var version int64
	if err := connection.QueryRow(ctx, "SELECT coalesce(max(version_id), 0) FROM goose_db_version WHERE is_applied").Scan(&version); err != nil {
		return fmt.Errorf("read the schema's version: %w", err)
	}
	newest, err := NewestMigration()
	if err != nil {
		return err
	}
	if version > newest {
		return fmt.Errorf("version %d, this release knows %d: %w", version, newest, ErrSchemaNewer)
	}
	return nil
}

// NewestMigration is the version of this release's last migration.
var NewestMigration = sync.OnceValues(func() (int64, error) {
	unused, err := sql.Open("pgx", "") // never connected: the provider only lists
	if err != nil {
		return 0, fmt.Errorf("list the migrations: %w", err)
	}
	defer func() { _ = unused.Close() }()
	provider, err := newProvider(unused)
	if err != nil {
		return 0, err
	}
	sources := provider.ListSources()
	return sources[len(sources)-1].Version, nil
})
