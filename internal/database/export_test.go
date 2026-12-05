package database

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
)

// MigrationTimeouts is migrationTimeouts for the tests.
const MigrationTimeouts = migrationTimeouts

// MigrateTo applies the migrations up to and including version: an older schema to upgrade from.
func MigrateTo(ctx context.Context, pool *pgxpool.Pool, version int64) error {
	database := stdlib.OpenDBFromPool(pool)
	defer func() { _ = database.Close() }() // the pool stays open
	provider, err := newProvider(database)
	if err != nil {
		return err
	}
	if _, err := provider.UpTo(ctx, version); err != nil {
		return fmt.Errorf("migrate to %d: %w", version, err)
	}
	return nil
}
