// Command migrate applies builder's migrations to DATABASE_URL and exits; the server applies
// them at its start as well (DAT-005). `just db-check` runs it on a scratch database.
package main

import (
	"context"
	"fmt"
	"os"

	"github.com/govengers/config/v2"

	"github.com/govengers/builder/internal/database"
)

// migrationConnections is the pool of a migration: goose holds one connection and its lock one.
const migrationConnections = 2

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	var databaseURL string
	if err := config.LoadConfig([]config.Value{config.String("DATABASE_URL").NotEmpty().Sensitive().Into(&databaseURL)}); err != nil {
		return err
	}
	ctx := context.Background()
	pool, err := database.NewPool(ctx, databaseURL, migrationConnections)
	if err != nil {
		return err
	}
	defer pool.Close()
	return database.Migrate(ctx, pool)
}
