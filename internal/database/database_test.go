package database_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/testdatabase"
)

var postgres = testdatabase.NewServer()

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(postgres.Main(m))
}

func TestMigrateTwiceChangesNothing(t *testing.T) {
	t.Parallel()
	pool := testdatabase.Pool(t, postgres)
	require.NoError(t, database.Migrate(t.Context(), pool), "the template is migrated; a second run finds nothing to do")
	var tables int
	require.NoError(t, pool.QueryRow(t.Context(), `SELECT count(*) FROM information_schema.tables
		WHERE table_name IN ('api_keys', 'projects', 'recipes', 'runs', 'livewire_audit')`).Scan(&tables))
	require.Equal(t, 5, tables)
	_, err := database.NewPool(t.Context(), "not a url", 1)
	require.Error(t, err)
}

func TestQueriesCountOnTheWideEvent(t *testing.T) {
	t.Parallel()
	pool := testdatabase.Pool(t, postgres)
	fields := map[string]any{}
	we := wideevent.Begin(wideevent.EmitterFunc(func(emitted *wideevent.Event) { fields = emitted.FieldsMap() }), "test")
	ctx, queries := database.CountQueries(context.Background())
	_, err := pool.Exec(ctx, "SELECT 1")
	require.NoError(t, err)
	_, err = pool.Exec(ctx, "SELECT * FROM missing")
	require.Error(t, err)
	queries.Record(we)
	we.Success().Emit()
	counted, isMap := fields["db"].(map[string]any)
	require.True(t, isMap)
	require.Equal(t, 2, counted["queries"])
	require.Equal(t, 1, counted["failed"])
}

func TestPoolMetrics(t *testing.T) {
	t.Parallel()
	pool := testdatabase.Pool(t, postgres)
	registry := prometheus.NewRegistry()
	require.NoError(t, database.RegisterPoolMetrics(registry, "builder", pool))
	problems, err := testutil.GatherAndLint(registry)
	require.NoError(t, err)
	require.Empty(t, problems)
	require.InDelta(t, 8, gaugeValue(t, registry, "builder_database_pool_maximum_connections"), 0)
	require.Error(t, database.RegisterPoolMetrics(registry, "builder", pool), "registered twice")
}

// gaugeValue is the value of the registry's one gauge of that name.
func gaugeValue(t *testing.T, registry *prometheus.Registry, name string) float64 {
	t.Helper()
	families, err := registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() == name {
			return family.GetMetric()[0].GetGauge().GetValue()
		}
	}
	t.Fatalf("no metric %s", name)
	return 0
}

func TestTheSchemaChecksRecipes(t *testing.T) {
	t.Parallel()
	pool := testdatabase.Pool(t, postgres)
	ctx := t.Context()
	var keyID, projectID string
	require.NoError(t, pool.QueryRow(ctx, "INSERT INTO api_keys (name, role, key_hash) VALUES ('admin', 'admin', decode(repeat('ab', 32), 'hex')) RETURNING id").Scan(&keyID))
	require.NoError(t, pool.QueryRow(ctx, "INSERT INTO projects (name, image, created_by, updated_by) VALUES ('builder', 'sandbox:1', $1, $1) RETURNING id", keyID).Scan(&projectID))
	insert := func(name string, position int, command any) error {
		_, err := pool.Exec(ctx, "INSERT INTO recipes (project_id, name, position, command, timeout_seconds, kind) VALUES ($1, $2, $3, $4::text[], 60, 'check')",
			projectID, name, position, command)
		return err
	}
	long := strings.Repeat("x", 4097)
	require.NoError(t, insert("check", 0, []*string{new("just"), new("check")}))
	testCases := []struct {
		name     string
		position int
		command  any
	}{
		{name: "a NULL executable", command: []*string{nil, new("check")}},
		{name: "a NULL argument", command: []*string{new("just"), nil}},
		{name: "an argument over 4096 bytes", command: []*string{new("just"), &long}},
		{name: "a 51st recipe", position: 50, command: []*string{new("just")}},
		{name: "an empty executable at a shifted index", command: `[2:2]={""}`},
	}
	for index, testCase := range testCases {
		err := insert(fmt.Sprintf("recipe-%d", index), testCase.position, testCase.command)
		var postgresError *pgconn.PgError
		require.ErrorAs(t, err, &postgresError, testCase.name)
		require.Equal(t, "23514", postgresError.Code, "%s: a check violation (DAT-007)", testCase.name)
	}
}

func TestGoMigrationsSetTheirLockTimeout(t *testing.T) {
	t.Parallel()
	pool := testdatabase.Pool(t, postgres)
	transaction, err := pool.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = transaction.Rollback(context.Background()) }() // read-only probe
	_, err = transaction.Exec(t.Context(), database.MigrationTimeouts)
	require.NoError(t, err)
	var timeout string
	require.NoError(t, transaction.QueryRow(t.Context(), "SHOW lock_timeout").Scan(&timeout))
	require.Equal(t, "5s", timeout)
}

// The checks of a run's tree totals are added NOT VALID and validated by a later migration
// (DAT-006): after the migrations every one is valid.
func TestTheTreeTotalsChecksAreValidated(t *testing.T) {
	t.Parallel()
	pool := testdatabase.Pool(t, postgres)
	rows, err := pool.Query(t.Context(), `SELECT conname, convalidated FROM pg_constraint
		WHERE conrelid = 'runs'::regclass AND conname LIKE 'runs_tree_%_nonnegative'`)
	require.NoError(t, err)
	validated := map[string]bool{}
	for rows.Next() {
		var name string
		var valid bool
		require.NoError(t, rows.Scan(&name, &valid))
		validated[name] = valid
	}
	require.NoError(t, rows.Err())
	require.Equal(t, map[string]bool{
		"runs_tree_files_nonnegative": true, "runs_tree_bytes_nonnegative": true, "runs_tree_submodules_nonnegative": true,
	}, validated)
}
