package repository_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/govengers/livewire/query"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/testapplication"
)

// The Live page's "ended today" list (endedAt from midnight, newest first, a page of 100, and
// its total) is read again on every change of runs for every viewer (B43): its page query and
// its count must come from the index runs_ended_at, never a scan of the whole table. The table
// is small here, so sequential scans are priced out: what remains is the plan an index allows.
func TestTheRunsThatEndedTodayAreReadThroughTheirIndex(t *testing.T) {
	t.Parallel()
	_, pool := testapplication.NewRepositories(t, postgres)
	connection, err := pool.Acquire(t.Context())
	require.NoError(t, err)
	defer connection.Release()
	_, err = connection.Exec(t.Context(), "SET enable_seqscan = off")
	require.NoError(t, err)
	defer func() { _, _ = connection.Exec(t.Context(), "RESET enable_seqscan") }()

	document, err := query.Parse(repository.RunFields(), []byte(fmt.Sprintf(`{"where":{"field":"endedAt","op":"gte","value":%q}}`, time.Now().Truncate(24*time.Hour).Format(time.RFC3339))))
	require.NoError(t, err)
	listQuery, err := query.Compile(repository.RunFields(), document, []query.SortTerm{{Field: "endedAt", Descending: true}}, query.Page{Limit: 100}, nil)
	require.NoError(t, err)
	pageSQL, pageArguments := listQuery.PageSQL(repository.RunSQL)
	countSQL, countArguments := listQuery.CountSQL(repository.RunSQL)
	for name, statement := range map[string]struct {
		sql       string
		arguments []any
	}{"page": {pageSQL, pageArguments}, "count": {countSQL, countArguments}} {
		rows, err := connection.Query(t.Context(), "EXPLAIN "+statement.sql, statement.arguments...)
		require.NoError(t, err)
		var plan strings.Builder
		for rows.Next() {
			var line string
			require.NoError(t, rows.Scan(&line))
			plan.WriteString(line + "\n")
		}
		require.NoError(t, rows.Err())
		require.Contains(t, plan.String(), "runs_ended_at", "%s:\n%s\n%s", name, statement.sql, plan.String())
		require.NotContains(t, plan.String(), "Seq Scan on runs", name)
	}
}
