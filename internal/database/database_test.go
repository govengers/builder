package database_test

import (
	"context"
	"testing"

	wideevent "github.com/govengers/wide-event-logger"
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
