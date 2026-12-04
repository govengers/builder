package repository_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/govengers/livewire/query"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// The Live page's "ended today" list (endedAt from midnight, newest first, a page of 100, and its
// count capped as the engine caps it) is read again on every change of runs for every viewer
// (B43): both must come from the index runs_ended_at, never a scan of the table. The table holds
// a year of ended runs and a few of today, with real statistics and every plan allowed, so the
// planner's estimate decides as in production: a partial index, whose expression has no
// statistics, makes the count's estimate a third of the table and its plan a scan.
func TestTheRunsThatEndedTodayAreReadThroughTheirIndex(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	admin := application.Client(t, testapplication.AdminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "planned", Image: "sandbox:1", Recipes: []api.Recipe{{Name: "check", Command: []string{"true"}, TimeoutSeconds: 60, Kind: api.RecipeKindCheck}}}, nil)
	require.NoError(t, err)
	template, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "planned", Recipe: "check"}, nil)
	require.NoError(t, err)
	// copies of the waiting run, cancelled over the past year, about 16 a day
	_, err = application.Pool.Exec(t.Context(), `
		INSERT INTO runs
		SELECT (jsonb_populate_record(r, jsonb_build_object(
			'id', gen_random_uuid(), 'state', 'cancelled', 'push_token_hash', NULL,
			'cancelled_at', now() - make_interval(days => g % 366, secs => g % 3600)))).*
		FROM runs r, generate_series(1, 6000) g WHERE r.id = $1`, template.ID)
	require.NoError(t, err)
	_, err = application.Pool.Exec(t.Context(), "ANALYZE runs")
	require.NoError(t, err)

	midnight := time.Now().UTC().Truncate(24 * time.Hour)
	document, err := query.Parse(repository.RunFields(), []byte(fmt.Sprintf(`{"where":{"field":"endedAt","op":"gte","value":%q}}`, midnight.Format(time.RFC3339))))
	require.NoError(t, err)
	listQuery, err := query.Compile(repository.RunFields(), document, []query.SortTerm{{Field: "endedAt", Descending: true}}, query.Page{Limit: 100}, nil)
	require.NoError(t, err)
	listQuery.CountCap = controller.CountCap
	pageSQL, pageArguments := listQuery.PageSQL(repository.RunSQL)
	countSQL, countArguments := listQuery.CountSQL(repository.RunSQL)
	for name, statement := range map[string]struct {
		sql       string
		arguments []any
	}{"page": {pageSQL, pageArguments}, "count": {countSQL, countArguments}} {
		rows, err := application.Pool.Query(t.Context(), "EXPLAIN "+statement.sql, statement.arguments...)
		require.NoError(t, err)
		var plan strings.Builder
		for rows.Next() {
			var line string
			require.NoError(t, rows.Scan(&line))
			plan.WriteString(line + "\n")
		}
		require.NoError(t, rows.Err())
		require.Contains(t, plan.String(), "runs_ended_at", "%s:\n%s\n%s", name, statement.sql, plan.String())
		require.NotContains(t, plan.String(), "Seq Scan on runs", "%s:\n%s", name, plan.String())
	}
}
