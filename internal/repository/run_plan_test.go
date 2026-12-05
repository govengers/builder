package repository_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire/query"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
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
// planner's estimate decides as in production: an index whose expression has no statistics (a
// partial one, or a new one before runs is analyzed again) makes the count's estimate a third of
// the table and its plan a scan.
func TestTheRunsThatEndedTodayAreReadThroughTheirIndex(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	admin := application.Client(t, testapplication.AdminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "planned", Image: "sandbox:1", Recipes: []api.Recipe{{Name: "check", Command: []string{"true"}, TimeoutSeconds: 60, Kind: api.RecipeKindCheck}}}, nil)
	require.NoError(t, err)
	template, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "planned", Recipe: "check"}, nil)
	require.NoError(t, err)
	// copies of the waiting run, cancelled over the past year, about 80 a day
	copyRuns(t, application.Pool, template.ID, 30000, map[string]string{
		"state":        "'cancelled'",
		"cancelled_at": "now() - make_interval(days => g % 366, secs => g % 3600)",
	})
	// as before the migration: the data analyzed, no index on when a run ended; then the migration
	// itself, and no ANALYZE of the test's: the plans below are the ones right after a deployment
	_, err = application.Pool.Exec(t.Context(), "DROP INDEX runs_ended_at")
	require.NoError(t, err)
	_, err = application.Pool.Exec(t.Context(), "ANALYZE runs")
	require.NoError(t, err)
	applyMigration(t, application.Pool, "*_runs_ended_at_index.sql")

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
		plan := explain(t, application.Pool, "EXPLAIN "+statement.sql, statement.arguments...)
		require.Contains(t, plan, "runs_ended_at", "%s:\n%s\n%s", name, statement.sql, plan)
		require.NotContains(t, plan, "Seq Scan on runs", "%s:\n%s", name, plan)
		// as livewire re-runs it, past the five custom plans (explainAfterRepeats)
		plan = explainAfterRepeats(t, application.Pool, statement.sql, statement.arguments, 10)
		require.Contains(t, plan, "runs_ended_at", "%s, repeated:\n%s", name, plan)
		require.NotContains(t, plan, "Seq Scan on runs", "%s, repeated:\n%s", name, plan)
	}
}

// applyMigration runs the migration file the pattern names (internal/database/migrations) as goose
// runs a NO TRANSACTION file: statement by statement on one connection.
func applyMigration(t *testing.T, pool *pgxpool.Pool, pattern string) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join("..", "database", "migrations", pattern))
	require.NoError(t, err)
	require.Len(t, files, 1, pattern)
	content, err := os.ReadFile(files[0])
	require.NoError(t, err)
	var statements strings.Builder
	for line := range strings.Lines(string(content)) {
		if !strings.HasPrefix(strings.TrimSpace(line), "--") {
			statements.WriteString(line)
		}
	}
	connection, err := pool.Acquire(t.Context())
	require.NoError(t, err)
	defer connection.Release()
	for statement := range strings.SplitSeq(statements.String(), ";") {
		if strings.TrimSpace(statement) == "" {
			continue
		}
		_, err := connection.Exec(t.Context(), statement)
		require.NoError(t, err, statement)
	}
}

// The Fleet page's running runs of the agents (state running and an agent, oldest first, a page of
// 100 and its capped count; the page groups them by agent) are read again on every change of runs
// for every viewer (B43). The plans come from runs_agent_running (00020), exactly those runs, with
// real statistics and every plan allowed; also as livewire re-runs the statement, prepared on one
// connection past the five custom plans: at this scale the generic plan, which cannot see the
// literal state and so not the partial index, costs more than the custom one, and PostgreSQL keeps
// the custom plan (at 6000 runs it did not, and the count scanned).
func TestTheAgentsRunningRunsAreReadThroughTheirIndex(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	admin := application.Client(t, testapplication.AdminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "fleet", Image: "sandbox:1", Recipes: []api.Recipe{{Name: "check", Command: []string{"true"}, TimeoutSeconds: 60, Kind: api.RecipeKindCheck}}}, nil)
	require.NoError(t, err)
	agent, err := admin.CreateKey(t.Context(), api.CreateKeyRequest{Name: "agent-1", Role: api.RoleAgent}, nil)
	require.NoError(t, err)
	template, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "fleet", Recipe: "check"}, nil)
	require.NoError(t, err)
	// a year of the one agent's ended runs, and three running now: near production's scale, where the
	// generic plan's scan costs far more than the custom plan's index read (at a few thousand runs
	// the two cost alike, and PostgreSQL took the generic plan with its scan)
	copyRuns(t, application.Pool, template.ID, 30000, map[string]string{
		"state":         "CASE WHEN g <= 3 THEN 'running' ELSE 'cancelled' END",
		"commit_hash":   "repeat('a', 40)",
		"agent_id":      fmt.Sprintf("'%s'::uuid", agent.ID),
		"agent_session": "gen_random_uuid()",
		"created_at":    "now() - make_interval(days => g % 366, secs => g % 3600)",
		"cancelled_at":  "CASE WHEN g <= 3 THEN NULL ELSE now() - make_interval(days => g % 366) END",
	})
	_, err = application.Pool.Exec(t.Context(), "ANALYZE runs")
	require.NoError(t, err)

	document, err := query.Parse(repository.RunFields(), []byte(fmt.Sprintf(
		`{"where":{"and":[{"field":"state","op":"eq","value":"running"},{"field":"agentId","op":"isNull","value":%t}]}}`, false)))
	require.NoError(t, err)
	listQuery, err := query.Compile(repository.RunFields(), document, []query.SortTerm{{Field: "createdAt"}}, query.Page{Limit: 100}, nil)
	require.NoError(t, err)
	listQuery.CountCap = controller.CountCap
	pageSQL, pageArguments := listQuery.PageSQL(repository.RunSQL)
	countSQL, countArguments := listQuery.CountSQL(repository.RunSQL)
	for name, statement := range map[string]struct {
		sql       string
		arguments []any
	}{"page": {pageSQL, pageArguments}, "count": {countSQL, countArguments}} {
		plan := explain(t, application.Pool, "EXPLAIN "+statement.sql, statement.arguments...)
		require.Contains(t, plan, "runs_agent_running", "%s:\n%s", name, plan)
		require.NotContains(t, plan, "Seq Scan on runs", "%s:\n%s", name, plan)
		// as livewire re-runs it: one prepared statement executed again and again on one
		// connection, past the five custom plans after which PostgreSQL may switch to its generic
		// plan; the plan it then uses still reads the index
		plan = explainAfterRepeats(t, application.Pool, statement.sql, statement.arguments, 10)
		require.Contains(t, plan, "runs_agent_running", "%s, repeated:\n%s", name, plan)
		require.NotContains(t, plan, "Seq Scan on runs", "%s, repeated:\n%s", name, plan)
	}
}

// explainAfterRepeats prepares statement on one connection, executes it times with the arguments
// and answers the plan its next execution uses (EXPLAIN EXECUTE): the plan cache's choice.
func explainAfterRepeats(t *testing.T, pool *pgxpool.Pool, statement string, arguments []any, times int) string {
	t.Helper()
	connection, err := pool.Acquire(t.Context())
	require.NoError(t, err)
	defer connection.Release()
	_, err = connection.Exec(t.Context(), "PREPARE repeated AS "+statement)
	require.NoError(t, err)
	defer func() { _, _ = connection.Exec(context.WithoutCancel(t.Context()), "DEALLOCATE repeated") }()
	literals := make([]string, 0, len(arguments))
	for _, argument := range arguments {
		literals = append(literals, sqlLiteral(t, argument))
	}
	execute := "EXECUTE repeated(" + strings.Join(literals, ", ") + ")"
	if len(literals) == 0 {
		execute = "EXECUTE repeated"
	}
	for range times {
		_, err = connection.Exec(t.Context(), execute)
		require.NoError(t, err)
	}
	return explainOn(t, connection.Conn(), "EXPLAIN "+execute)
}

// sqlLiteral writes an argument of a list query as an SQL literal for EXECUTE.
func sqlLiteral(t *testing.T, argument any) string {
	t.Helper()
	switch value := argument.(type) {
	case string:
		return "'" + strings.ReplaceAll(value, "'", "''") + "'"
	case int, int32, int64, bool:
		return fmt.Sprint(value)
	case time.Time:
		return "'" + value.Format(time.RFC3339Nano) + "'"
	case fmt.Stringer:
		return "'" + value.String() + "'"
	default:
		t.Fatalf("no SQL literal for %T", argument)
		return ""
	}
}

// explain answers the plan of statement, one line per row of EXPLAIN.
func explain(t *testing.T, pool *pgxpool.Pool, statement string, arguments ...any) string {
	t.Helper()
	connection, err := pool.Acquire(t.Context())
	require.NoError(t, err)
	defer connection.Release()
	return explainOn(t, connection.Conn(), statement, arguments...)
}

// explainOn answers the plan of statement on one connection.
func explainOn(t *testing.T, connection *pgx.Conn, statement string, arguments ...any) string {
	t.Helper()
	rows, err := connection.Query(t.Context(), statement, arguments...)
	require.NoError(t, err)
	var plan strings.Builder
	for rows.Next() {
		var line string
		require.NoError(t, rows.Scan(&line))
		plan.WriteString(line + "\n")
	}
	require.NoError(t, rows.Err())
	return plan.String()
}

// copyRuns inserts copies of the run template, generate_series(1, count) as g, each with a new
// id, no push token and the columns of overrides set to their SQL (which may use g): a plain
// INSERT ... SELECT over the table's own columns, without the triggers of runs (livewire's
// notifications; nobody listens here), on one connection.
func copyRuns(t *testing.T, pool *pgxpool.Pool, template uuid.UUID, count int, overrides map[string]string) {
	t.Helper()
	connection, err := pool.Acquire(t.Context())
	require.NoError(t, err)
	defer connection.Release()
	rows, err := connection.Query(t.Context(), "SELECT column_name FROM information_schema.columns WHERE table_name = 'runs' AND table_schema = current_schema() ORDER BY ordinal_position")
	require.NoError(t, err)
	columns, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	overrides["id"], overrides["push_token_hash"] = "gen_random_uuid()", "NULL"
	values := make([]string, 0, len(columns))
	for _, column := range columns {
		value, overridden := overrides[column]
		if !overridden {
			value = "r." + column
		}
		values = append(values, value)
	}
	_, err = connection.Exec(t.Context(), "SET session_replication_role = replica")
	require.NoError(t, err)
	defer func() { _, _ = connection.Exec(context.WithoutCancel(t.Context()), "RESET session_replication_role") }()
	_, err = connection.Exec(t.Context(), fmt.Sprintf("INSERT INTO runs (%s) SELECT %s FROM runs r, generate_series(1, %d) g WHERE r.id = $1",
		strings.Join(columns, ", "), strings.Join(values, ", "), count), template)
	require.NoError(t, err)
}
