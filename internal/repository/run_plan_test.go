package repository_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/govengers/livewire/query"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/database"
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
	// copies of the waiting run, cancelled over the past year, about 80 a day, each day's between
	// 11:00 and 12:00 UTC: placed from the test's midnight, not from now, so the runs of "today"
	// and the plans are the same at any hour the test runs
	midnight := time.Now().UTC().Truncate(24 * time.Hour)
	copyRuns(t, application.Pool, template.ID, 30000, map[string]string{
		"state":        "'cancelled'",
		"cancelled_at": fmt.Sprintf("'%s'::timestamptz + interval '12 hours' - make_interval(days => g %% 366, secs => g %% 3600)", midnight.Format(time.RFC3339)),
	})
	// as before the migration: the data analyzed, no index on when a run ended; then the migration
	// itself, and no ANALYZE of the test's: the plans below are the ones right after a deployment
	_, err = application.Pool.Exec(t.Context(), "DROP INDEX runs_ended_at")
	require.NoError(t, err)
	_, err = application.Pool.Exec(t.Context(), "ANALYZE runs")
	require.NoError(t, err)
	applyMigration(t, application.Pool, "*_runs_ended_at_index.sql")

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
		// as livewire re-runs it: one statement executed again and again in a read transaction
		// of the server's transactor, which plans each execution with its values
		// (database.PlanReadsWithValues); without that, the generic plan's unknown cutoff and cap
		// made the count scan
		inLivewireRead(t, application.Pool, func(read session) {
			plan = explainAfterRepeats(t, read, statement.sql, statement.arguments)
		})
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

// The Fleet page's running runs of the agents (the agentRuns resource, scoped by RunningOnAgents,
// oldest first, a page of 100 and its capped count; the page groups them by agent) are read again on
// every change of runs for every viewer (B43). The plans come from runs_agent_running (00020),
// exactly those runs, with real statistics and every plan allowed. The scope writes the state as a
// literal, so even a generic plan matches the partial index: the repeated statement is planned
// generic on purpose here (livewire's reads plan with values, database.PlanReadsWithValues, but
// this read does not depend on it). With a bound state, at 6000 runs, the generic count scanned.
// partialOpenIndex names the partial indexes that hold only open runs: the agents' running runs
// (runs_agent_running, 00020) or the open runs by state (runs_open_state); either reads only them.
var partialOpenIndex = regexp.MustCompile(`using (runs_agent_running|runs_open_state) on runs`)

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
	// a year of the one agent's ended runs, and three running now
	copyRuns(t, application.Pool, template.ID, 6000, map[string]string{
		"state":         "CASE WHEN g <= 3 THEN 'running' ELSE 'cancelled' END",
		"commit_hash":   "repeat('a', 40)",
		"agent_id":      fmt.Sprintf("'%s'::uuid", agent.ID),
		"agent_session": "gen_random_uuid()",
		"created_at":    "now() - make_interval(days => g % 366, secs => g % 3600)",
		"cancelled_at":  "CASE WHEN g <= 3 THEN NULL ELSE now() - make_interval(days => g % 366) END",
	})
	_, err = application.Pool.Exec(t.Context(), "ANALYZE runs")
	require.NoError(t, err)

	document, err := query.Parse(repository.RunFields(), []byte(`{}`))
	require.NoError(t, err)
	listQuery, err := query.Compile(repository.RunFields(), document, []query.SortTerm{{Field: "createdAt"}, {Field: "id"}}, query.Page{Limit: 100}, repository.RunningOnAgents)
	require.NoError(t, err)
	listQuery.CountCap = controller.CountCap
	pageSQL, pageArguments := listQuery.PageSQL(repository.RunSQL)
	countSQL, countArguments := listQuery.CountSQL(repository.RunSQL)
	for name, statement := range map[string]struct {
		sql       string
		arguments []any
	}{"page": {pageSQL, pageArguments}, "count": {countSQL, countArguments}} {
		plan := explain(t, application.Pool, "EXPLAIN "+statement.sql, statement.arguments...)
		require.Regexp(t, partialOpenIndex, plan, "%s:\n%s", name, plan)
		require.NotContains(t, plan, "Seq Scan on runs", "%s:\n%s", name, plan)
		// re-run, and planned generic: without its values the plan still reads the index
		onGenericPlans(t, application.Pool, func(connection session) {
			plan = explainAfterRepeats(t, connection, statement.sql, statement.arguments)
		})
		require.Regexp(t, partialOpenIndex, plan, "%s, repeated:\n%s", name, plan)
		require.NotContains(t, plan, "Seq Scan on runs", "%s, repeated:\n%s", name, plan)
	}
}

// repeats is how often explainAfterRepeats executes a statement: past the five custom plans after
// which PostgreSQL may switch to its generic plan.
const repeats = 10

// session runs statements on one database session: a connection or a transaction.
type session interface {
	Exec(ctx context.Context, statement string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, statement string, arguments ...any) (pgx.Rows, error)
}

// explainAfterRepeats prepares statement on the session, executes it repeats times with the
// arguments and answers the plan its next execution uses (EXPLAIN EXECUTE): the plan cache's
// choice under the session's plan_cache_mode.
func explainAfterRepeats(t *testing.T, statements session, statement string, arguments []any) string {
	t.Helper()
	_, err := statements.Exec(t.Context(), "PREPARE repeated AS "+statement)
	require.NoError(t, err)
	defer func() { _, _ = statements.Exec(context.WithoutCancel(t.Context()), "DEALLOCATE repeated") }()
	literals := make([]string, 0, len(arguments))
	for _, argument := range arguments {
		literals = append(literals, sqlLiteral(t, argument))
	}
	execute := "EXECUTE repeated(" + strings.Join(literals, ", ") + ")"
	if len(literals) == 0 {
		execute = "EXECUTE repeated"
	}
	for range repeats {
		_, err = statements.Exec(t.Context(), execute)
		require.NoError(t, err)
	}
	return explainOn(t, statements, "EXPLAIN "+execute)
}

// inLivewireRead runs work in a read transaction as livewire's engine begins one, through the
// server's transactor (database.NewTransactor), and rolls it back.
func inLivewireRead(t *testing.T, pool *pgxpool.Pool, work func(read session)) {
	t.Helper()
	livewireTransactor, err := postgresadapter.NewTransactor(&postgresadapter.TransactorOptions{Pool: pool})
	require.NoError(t, err)
	read, err := database.NewTransactor(livewireTransactor).Begin(t.Context(), livewire.TransactionDetails{ReadOnly: true})
	require.NoError(t, err)
	defer func() { _ = read.Rollback(context.WithoutCancel(t.Context())) }()
	work(read.Handle().(session))
}

// onGenericPlans runs work on a connection of pool that plans every prepared statement generic.
func onGenericPlans(t *testing.T, pool *pgxpool.Pool, work func(connection session)) {
	t.Helper()
	connection, err := pool.Acquire(t.Context())
	require.NoError(t, err)
	defer connection.Release()
	_, err = connection.Exec(t.Context(), "SET plan_cache_mode = force_generic_plan")
	require.NoError(t, err)
	defer func() { _, _ = connection.Exec(context.WithoutCancel(t.Context()), "RESET plan_cache_mode") }()
	work(connection.Conn())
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

// explainOn answers the plan of statement on one session.
func explainOn(t *testing.T, statements session, statement string, arguments ...any) string {
	t.Helper()
	rows, err := statements.Query(t.Context(), statement, arguments...)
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

// The Insights read (B118) is a live read, re-run for every viewer whenever the rollups change:
// both its queries, of every project and of one, read run_rollups through an index, in a read
// transaction of the server's transactor and after repeated executions. A year of rollups of 20
// projects, analyzed. The SQL is the queries file's, so it cannot drift from what sqlc runs.
func TestTheInsightsReadThroughTheirIndex(t *testing.T) {
	t.Parallel()
	_, pool := testapplication.NewRepositories(t, postgres)
	_, err := pool.Exec(t.Context(), `
		INSERT INTO run_rollups (day, project_id, project, runs, green, red, errored, replayed, saved_seconds, stages,
			fix_loops, fix_loop_seconds, abandoned_loops)
		SELECT current_date - d, CASE WHEN p = 0 THEN '00000000-0000-0000-0000-000000000000'::uuid ELSE gen_random_uuid() END,
			CASE WHEN p = 0 THEN '' ELSE 'project-' || p END, 10, 8, 1, 1, 0, 0, '{}', 0, 0, 0
		FROM generate_series(0, 364) d, generate_series(0, 20) p`)
	require.NoError(t, err)
	_, err = pool.Exec(t.Context(), "ANALYZE run_rollups")
	require.NoError(t, err)
	first, last := time.Now().AddDate(0, 0, -55), time.Now()
	for name, statement := range map[string]struct {
		sql       string
		arguments []any
	}{
		"every project": {namedQuery(t, "rollups.sql", "ListRollupsOfEveryProject"), []any{first, last}},
		"one project":   {namedQuery(t, "rollups.sql", "ListRollupsOfProject"), []any{"project-7", first, last}},
	} {
		var plan string
		inLivewireRead(t, pool, func(read session) {
			plan = explainAfterRepeats(t, read, statement.sql, statement.arguments)
		})
		require.Regexp(t, `(Index (Only )?Scan using|Bitmap Index Scan on) run_rollups_(pkey|project_day)`, plan, "%s:\n%s", name, plan)
		require.NotContains(t, plan, "Seq Scan on run_rollups", "%s:\n%s", name, plan)
	}
}

// namedQuery is the statement of the sqlc query name in queries/file, as sqlc sends it: each
// @parameter, in the order it first appears, becomes $1, $2, ...
func namedQuery(t *testing.T, file, name string) string {
	t.Helper()
	content, err := os.ReadFile(filepath.Join("queries", file)) //nolint:gosec // G304: a queries file of this package, named by the test
	require.NoError(t, err)
	blocks := strings.Split(string(content), "-- name: ")
	for _, block := range blocks {
		if !strings.HasPrefix(block, name+" ") {
			continue
		}
		var statement strings.Builder
		for line := range strings.Lines(block) {
			if !strings.HasPrefix(strings.TrimSpace(line), "--") && !strings.HasPrefix(line, name+" ") {
				statement.WriteString(line)
			}
		}
		numbers := map[string]string{}
		return queryParameter.ReplaceAllStringFunc(strings.TrimSuffix(strings.TrimSpace(statement.String()), ";"), func(parameter string) string {
			if numbers[parameter] == "" {
				numbers[parameter] = fmt.Sprintf("$%d", len(numbers)+1)
			}
			return numbers[parameter]
		})
	}
	t.Fatalf("no query %s in %s", name, file)
	return ""
}

// queryParameter is an sqlc named parameter, @name.
var queryParameter = regexp.MustCompile(`@[a-z_]+`)
