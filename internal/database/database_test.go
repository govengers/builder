package database_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/govengers/postgrestest"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5"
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

func TestTheOriginSettingsChecksAreValidated(t *testing.T) {
	t.Parallel()
	pool := testdatabase.Pool(t, postgres)
	rows, err := pool.Query(t.Context(), `SELECT conname, convalidated FROM pg_constraint
		WHERE conrelid = 'projects'::regclass AND conname = ANY($1)`, []string{
		"projects_default_branch_length", "projects_protected_branches_bound", "projects_warm_recipes_bound", "projects_origin_generations_nonnegative",
	})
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
		"projects_default_branch_length": true, "projects_protected_branches_bound": true,
		"projects_warm_recipes_bound": true, "projects_origin_generations_nonnegative": true,
	}, validated, "00030 adds them NOT VALID, 00031 validates them")
}

// empty is a server whose test databases have no schema: the upgrade tests migrate them.
var empty = postgres.WithTemplate(&postgrestest.Options{})

// An upgrade over a day staged by interrupted fact maintenance gives its detached table the agent's
// stage columns too: the day drains, seals and attaches, and run_facts_all reads the three new
// measurements before and after the attach (00025).
func TestAnUpgradeOverAStagedDayAddsTheStageColumnsToItsTable(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool, err := database.NewPool(ctx, empty.Database(t), 4)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	require.NoError(t, database.MigrateTo(ctx, pool, 24))
	const day = "2026-01-02"
	insert := `INSERT INTO run_facts (run_id, finished_on, finished_at, project_id, project, recipe, kind, requested_by, verdict,
		replayed, verdict_milliseconds) VALUES ($1, $2::date, $2::date, gen_random_uuid(), 'builder', 'check', 'check', gen_random_uuid(),
		'green', false, 1)`
	before := uuid.New()
	_, err = pool.Exec(ctx, insert, before, day)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, "SELECT builder_run_facts_stage_day($1::date)", day)
	require.NoError(t, err)

	require.NoError(t, database.Migrate(ctx, pool))
	after := uuid.New()
	_, err = pool.Exec(ctx, `INSERT INTO run_facts (run_id, finished_on, finished_at, project_id, project, recipe, kind, requested_by, verdict,
		replayed, verdict_milliseconds, assign_milliseconds, deliver_milliseconds, report_milliseconds)
		VALUES ($1, $2::date, $2::date, gen_random_uuid(), 'builder', 'check', 'check', gen_random_uuid(), 'green', false, 1, 5, 6, 7)`, after, day)
	require.NoError(t, err)
	readsTheStages := func(moment string) {
		var assign, deliver, report int64
		require.NoError(t, pool.QueryRow(ctx, `SELECT assign_milliseconds, deliver_milliseconds, report_milliseconds
			FROM run_facts_all WHERE run_id = $1`, after).Scan(&assign, &deliver, &report), moment)
		require.Equal(t, []int64{5, 6, 7}, []int64{assign, deliver, report}, moment)
		var rows int
		require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM run_facts_all WHERE finished_on = $1::date", day).Scan(&rows), moment)
		require.Equal(t, 2, rows, moment)
	}
	readsTheStages("staged")
	_, err = pool.Exec(ctx, "SELECT builder_facts_drain_day('run_facts', $1::date, 100)", day)
	require.NoError(t, err)
	var sealed bool
	require.NoError(t, pool.QueryRow(ctx, "SELECT builder_facts_seal_day('run_facts', $1::date, 100)", day).Scan(&sealed))
	require.True(t, sealed)
	_, err = pool.Exec(ctx, "SELECT builder_facts_validate_day('run_facts', $1::date)", day)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, "SELECT builder_facts_attach_day('run_facts', $1::date)", day)
	require.NoError(t, err)
	readsTheStages("attached")
}

// run_facts_all reads the agent's stage measurements on a fresh install too (00025).
func TestTheReportingViewReadsTheAgentsStages(t *testing.T) {
	t.Parallel()
	pool := testdatabase.Pool(t, postgres)
	run := uuid.New()
	_, err := pool.Exec(t.Context(), `INSERT INTO run_facts (run_id, finished_on, finished_at, project_id, project, recipe, kind, requested_by, verdict,
		replayed, verdict_milliseconds, assign_milliseconds, deliver_milliseconds, report_milliseconds)
		VALUES ($1, current_date, now(), gen_random_uuid(), 'builder', 'check', 'check', gen_random_uuid(), 'green', false, 1, 5, 6, 7)`, run)
	require.NoError(t, err)
	var assign, deliver, report int64
	require.NoError(t, pool.QueryRow(t.Context(), `SELECT assign_milliseconds, deliver_milliseconds, report_milliseconds
		FROM run_facts_all WHERE run_id = $1`, run).Scan(&assign, &deliver, &report))
	require.Equal(t, []int64{5, 6, 7}, []int64{assign, deliver, report})
}

// A livewire read plans its statements with their values (database.PlanReadsWithValues); a write
// and every other session of the pool keep the plan cache's default, and the read's setting ends
// with its transaction.
func TestOnlyLivewireReadsPlanWithTheirValues(t *testing.T) {
	t.Parallel()
	pool := testdatabase.Pool(t, postgres)
	livewireTransactor, err := postgresadapter.NewTransactor(&postgresadapter.TransactorOptions{Pool: pool})
	require.NoError(t, err)
	transactor := database.NewTransactor(livewireTransactor)
	mode := func(handle any) string {
		t.Helper()
		var current string
		require.NoError(t, handle.(interface {
			QueryRow(ctx context.Context, statement string, arguments ...any) pgx.Row
		}).QueryRow(t.Context(), "SHOW plan_cache_mode").Scan(&current))
		return current
	}
	require.Equal(t, "auto", mode(pool), "an ordinary session")

	// each transaction ends before its assertion, so a failing one leaves no connection taken
	read, err := transactor.Begin(t.Context(), livewire.TransactionDetails{ReadOnly: true})
	require.NoError(t, err)
	inRead := mode(read.Handle())
	require.NoError(t, read.Commit(t.Context()))
	require.Equal(t, "force_custom_plan", inRead, "a livewire read")

	write, err := transactor.Begin(t.Context(), livewire.TransactionDetails{Mutation: "createProject"})
	require.NoError(t, err)
	inWrite := mode(write.Handle())
	require.NoError(t, write.Rollback(t.Context()))
	require.Equal(t, "auto", inWrite, "a livewire write")

	// the pool's connections after the read: SET LOCAL ended with it
	for range 4 {
		require.Equal(t, "auto", mode(pool))
	}
}

// failingSet is a livewire transactor whose read transactions refuse the plan setting: their
// handle fails every SET LOCAL, as a statement the database refused would. It keeps each
// transaction it began, so a test can end one that Begin failed to end.
type failingSet struct {
	livewire.Transactor
	begun *[]livewire.Transaction
}

func (f failingSet) Begin(ctx context.Context, details livewire.TransactionDetails) (livewire.Transaction, error) {
	transaction, err := f.Transactor.Begin(ctx, details)
	if err != nil {
		return nil, err
	}
	*f.begun = append(*f.begun, transaction)
	return refusingTransaction{Transaction: transaction}, nil
}

type refusingTransaction struct{ livewire.Transaction }

func (r refusingTransaction) Handle() any {
	return refusingHandle{DBTX: r.Transaction.Handle().(postgresadapter.DBTX)}
}

type refusingHandle struct{ postgresadapter.DBTX }

func (refusingHandle) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, errors.New("the database refused the setting")
}

// A read transaction that ends in any way gives its one connection back with the plan cache's
// default: a commit (which a session-wide SET would outlive), a refused setting (Begin rolls
// back), a rollback, a context cancelled during a statement. One connection, so the next session is
// the same one; none stays taken, and a test that leaks one fails instead of hanging at the pool's
// close.
func TestAReadLeavesItsConnectionAsItFoundIt(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	pool, err := database.NewPool(t.Context(), url, 1)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	// registered after pool.Close, so it runs before it: a transaction left open ends first
	var begun []livewire.Transaction
	t.Cleanup(func() {
		for _, transaction := range begun {
			_ = transaction.Rollback(context.Background())
		}
	})
	livewireTransactor, err := postgresadapter.NewTransactor(&postgresadapter.TransactorOptions{Pool: pool})
	require.NoError(t, err)
	transactor := database.NewTransactor(livewireTransactor)
	asFound := func(after string) {
		t.Helper()
		// a connection a cancel broke goes back to the pool by its destruction, which pgxpool
		// finishes in the background: bounded, never left taken
		require.Eventually(t, func() bool { return pool.Stat().AcquiredConns() == 0 }, 5*time.Second, 10*time.Millisecond,
			"%s: no connection stays taken", after)
		var mode string
		require.NoError(t, pool.QueryRow(t.Context(), "SHOW plan_cache_mode").Scan(&mode))
		require.Equal(t, "auto", mode, "%s: the reused connection plans as by default", after)
	}

	read, err := transactor.Begin(t.Context(), livewire.TransactionDetails{ReadOnly: true})
	require.NoError(t, err)
	require.NoError(t, read.Commit(t.Context()))
	asFound("a commit")

	_, err = database.NewTransactor(failingSet{Transactor: livewireTransactor, begun: &begun}).Begin(t.Context(), livewire.TransactionDetails{ReadOnly: true})
	require.ErrorContains(t, err, "plan the read with its values")
	asFound("a refused setting")

	read, err = transactor.Begin(t.Context(), livewire.TransactionDetails{ReadOnly: true})
	require.NoError(t, err)
	require.NoError(t, read.Rollback(t.Context()))
	asFound("a rollback")

	// the cancel comes once the statement runs, as another session sees it (TST-005: no fixed wait)
	observer, err := pgx.Connect(t.Context(), url)
	require.NoError(t, err)
	defer func() { _ = observer.Close(context.Background()) }()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	read, err = transactor.Begin(ctx, livewire.TransactionDetails{ReadOnly: true})
	require.NoError(t, err)
	sleeping := make(chan error, 1)
	go func() {
		_, err := read.Handle().(postgresadapter.DBTX).Exec(ctx, "SELECT pg_sleep(30)")
		sleeping <- err
	}()
	require.Eventually(t, func() bool {
		var running int
		// No bound of its own: a query its context cuts closes the shared connection (pgx), and
		// every later look would fail; the Eventually's 10 s bounds the wait.
		err := observer.QueryRow(t.Context(), "SELECT count(*) FROM pg_stat_activity WHERE query = 'SELECT pg_sleep(30)' AND state = 'active'").Scan(&running)
		return err == nil && running == 1
	}, 10*time.Second, 10*time.Millisecond, "the statement runs")
	cancel()
	require.ErrorIs(t, <-sleeping, context.Canceled)
	_ = read.Rollback(t.Context()) // the cancelled statement may already have ended the connection
	asFound("a context cancelled during a statement")
}

// A units run under way as the server is updated owes its log from the update on (B128): nothing
// else would ever write it. A finished one owes none, and one without a build yet owes it with
// its build.
func TestAnUpgradeOwesTheLogsOfUnitsRunsUnderWay(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool, err := database.NewPool(ctx, empty.Database(t), 4)
	require.NoError(t, err)
	defer pool.Close()
	require.NoError(t, database.MigrateTo(ctx, pool, 68))
	var admin, agent, project uuid.UUID
	require.NoError(t, pool.QueryRow(ctx, "INSERT INTO api_keys (name, role, key_hash) VALUES ('admin', 'admin', decode(repeat('ab', 32), 'hex')) RETURNING id").Scan(&admin))
	require.NoError(t, pool.QueryRow(ctx, "INSERT INTO api_keys (name, role, key_hash) VALUES ('agent', 'agent', decode(repeat('ac', 32), 'hex')) RETURNING id").Scan(&agent))
	require.NoError(t, pool.QueryRow(ctx, "INSERT INTO projects (name, image, created_by, updated_by) VALUES ('builder', 'sandbox:1', $1, $1) RETURNING id", admin).Scan(&project))
	run := func(state string, built bool) uuid.UUID {
		var id uuid.UUID
		require.NoError(t, pool.QueryRow(ctx, `INSERT INTO runs (project_id, recipe, units, timeout_seconds, kind, image, state, commit_hash, requested_by, queued_at, started_at, agent_id, finished_at, verdict)
VALUES ($1, 'check', '{}', 60, 'check', 'sandbox:1', $2, repeat('a', 40), $3, now(), now(), $4,
    CASE WHEN $2 = 'finished' THEN now() END, CASE WHEN $2 = 'finished' THEN 'green' END) RETURNING id`, project, state, admin, agent).Scan(&id))
		if built {
			_, err := pool.Exec(ctx, "INSERT INTO assignments (id, run_id, kind, agent_id, agent_session, fence, state, assigned_at) VALUES (gen_random_uuid(), $1, 'build', $2, gen_random_uuid(), 1, 'assigned', now())", id, agent)
			require.NoError(t, err)
		}
		return id
	}
	running, _, _ := run("running", true), run("finished", true), run("queued", false)

	require.NoError(t, database.Migrate(ctx, pool))

	rows, err := pool.Query(ctx, "SELECT run_id FROM run_unit_logs WHERE NOT settled")
	require.NoError(t, err)
	owed, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{running}, owed)
}
