package main

import (
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testdatabase"
)

// The start's maintenance creates the days a database lacks and leaves those it has, which is what
// lets the tests' servers start on a template that holds them (testdatabase.Maintained).
func TestTheStartsMaintenanceCreatesTheDaysADatabaseLacksAndLeavesThoseItHas(t *testing.T) {
	t.Parallel()
	t.Run("without days", func(t *testing.T) {
		t.Parallel()
		pool := migrated(t, postgres.Database(t))
		require.Empty(t, factDays(t, pool))

		startsMaintenance(t, pool)

		created := factDays(t, pool)
		for _, table := range repository.FactTables {
			for _, day := range daysDue(t, pool) {
				require.Contains(t, created, string(table)+"_"+day)
			}
		}
	})
	t.Run("with days", func(t *testing.T) {
		t.Parallel()
		pool := migrated(t, testdatabase.Maintained(postgres).Database(t))
		held, today := factDays(t, pool), daysDue(t, pool)[0]
		for _, table := range repository.FactTables {
			require.Contains(t, held, string(table)+"_"+today, "the template holds the days")
		}

		startsMaintenance(t, pool)

		after := factDays(t, pool)
		if daysDue(t, pool)[0] == today { // past a midnight the start adds the day that came due
			require.Equal(t, held, after, "the same partitions, none made anew")
		}
	})
}

func migrated(t *testing.T, url string) *pgxpool.Pool {
	t.Helper()
	pool, err := database.NewPool(t.Context(), url, 2)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	require.NoError(t, database.Migrate(t.Context(), pool))
	return pool
}

// startsMaintenance runs the maintenance as a server's start does.
func startsMaintenance(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	records, err := repository.NewFactRepository(&repository.FactRepositoryOptions{Pool: pool})
	require.NoError(t, err)
	events := &testapplication.Events{}
	facts, err := service.NewFactService(&service.FactServiceOptions{FactRepository: records, Emitter: events, RetentionDays: 30})
	require.NoError(t, err)
	maintainFacts(t.Context(), events, facts)
	require.Len(t, events.Matching("facts.maintained", true), 1)
}

// factDays are the attached day partitions of the fact tables by name, each with its identity.
func factDays(t *testing.T, pool *pgxpool.Pool) map[string]uint32 {
	t.Helper()
	rows, err := pool.Query(t.Context(), `SELECT relname, pg_class.oid FROM pg_inherits
		JOIN pg_class ON pg_class.oid = inhrelid WHERE relname ~ '_facts_[0-9]{8}$' AND relkind = 'r'`)
	require.NoError(t, err)
	days := map[string]uint32{}
	var name string
	var identity uint32
	_, err = pgx.ForEachRow(rows, []any{&name, &identity}, func() error {
		days[name] = identity
		return nil
	})
	require.NoError(t, err)
	return days
}

// daysDue are today and the days ahead, as the record's clock has them.
func daysDue(t *testing.T, pool *pgxpool.Pool) []string {
	t.Helper()
	rows, err := pool.Query(t.Context(), `SELECT to_char((now() AT TIME ZONE 'UTC')::date + ahead, 'YYYYMMDD')
		FROM generate_series(0, 7) AS ahead ORDER BY ahead`)
	require.NoError(t, err)
	days, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return days
}
