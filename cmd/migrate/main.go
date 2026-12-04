// Command migrate applies builder's migrations to DATABASE_URL and exits; the server applies
// them at its start as well (DAT-005). Both hold the leader's lock while they migrate (B81), so
// one migration never runs beside another: a server leads, and migrate refuses, or migrate runs
// and a starting server waits for it. `just db-check` runs it on a scratch database.
package main

import (
	"context"
	"fmt"
	"os"

	"github.com/govengers/config/v2"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/repository"
)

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
	return leadership.MigrateAlone(context.Background(), databaseURL, repository.NewLeadershipRepository(), database.MigrateSession)
}
