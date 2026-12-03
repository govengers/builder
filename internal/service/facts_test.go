package service_test

import (
	"context"
	"testing"
	"time"

	"github.com/govengers/auth"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// factFixture is a fact service with a run service on one database.
type factFixture struct {
	pool  *pgxpool.Pool
	runs  *service.RunService
	facts *service.FactService
	// identity is an admin key's, for the requests (a context is never kept in a struct).
	identity *auth.Identity
}

func (f *factFixture) admin(t *testing.T) context.Context {
	t.Helper()
	return auth.WithIdentity(t.Context(), f.identity)
}

func newFactFixture(t *testing.T) *factFixture {
	t.Helper()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	keys, err := service.NewKeyService(&service.KeyServiceOptions{KeyRepository: repositories.Keys})
	require.NoError(t, err)
	projects, err := service.NewProjectService(&service.ProjectServiceOptions{ProjectRepository: repositories.Projects})
	require.NoError(t, err)
	runs, err := service.NewRunService(&service.RunServiceOptions{RunRepository: repositories.Runs, ServerVersion: "1.2.3"})
	require.NoError(t, err)
	facts, err := service.NewFactService(&service.FactServiceOptions{FactRepository: repositories.Facts, Emitter: &testapplication.Events{}, RetentionDays: 30})
	require.NoError(t, err)
	_, err = service.NewFactService(&service.FactServiceOptions{FactRepository: repositories.Facts, Emitter: &testapplication.Events{}})
	require.Error(t, err, "a retention is required")
	admin := (&services{keys: keys}).acting(t, model.RoleAdmin)
	_, err = projects.Create(admin, model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{
		{Name: "check", Command: []string{"true"}, Timeout: time.Minute, Kind: model.RecipeKindCheck},
	}})
	require.NoError(t, err)
	return &factFixture{pool: pool, runs: runs, facts: facts, identity: auth.IdentityFrom(admin)}
}

// finished requests a run with its commit and finishes it green, with stages.
func (f *factFixture) finished(t *testing.T) *model.Run {
	t.Helper()
	requested, err := f.runs.Request(f.admin(t), model.NewRun{Project: "builder", Recipe: "check", Ref: new(commitHash)})
	require.NoError(t, err)
	granted := time.Now()
	_, err = f.runs.Start(t.Context(), requested.ID, imageDigest, model.Stages{SlotGranted: &granted, CheckoutFiles: new(int64(3))})
	require.NoError(t, err)
	finished, err := f.runs.Finish(t.Context(), requested.ID, model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)}, model.Stages{LogBytes: new(int64(120))})
	require.NoError(t, err)
	return finished
}

func (f *factFixture) factCount(t *testing.T) int {
	t.Helper()
	var count int
	require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT count(*) FROM run_facts").Scan(&count))
	return count
}

func TestAFinishedRunGetsOneFact(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	require.NoError(t, fixture.facts.Maintain(t.Context()))
	run := fixture.finished(t)
	waiting, err := fixture.runs.Request(fixture.admin(t), model.NewRun{Project: "builder", Recipe: "check"})
	require.NoError(t, err)

	fixture.facts.Observe(t.Context(), []model.Run{*run, waiting.Run})
	fixture.facts.Observe(t.Context(), []model.Run{*run})
	require.Equal(t, 1, fixture.factCount(t), "one fact per finished run, none for an open one, none twice")

	var verdict, version, partition string
	var logBytes, checkoutFiles, verdictMilliseconds int64
	require.NoError(t, fixture.pool.QueryRow(t.Context(),
		"SELECT verdict, server_version, log_bytes, checkout_files, verdict_milliseconds, tableoid::regclass::text FROM run_facts WHERE run_id = $1", run.ID).
		Scan(&verdict, &version, &logBytes, &checkoutFiles, &verdictMilliseconds, &partition))
	require.Equal(t, "green", verdict)
	require.Equal(t, "1.2.3", version)
	require.Equal(t, int64(120), logBytes)
	require.Equal(t, int64(3), checkoutFiles)
	require.GreaterOrEqual(t, verdictMilliseconds, int64(0))
	require.Equal(t, "run_facts_"+run.FinishedAt.UTC().Format("20060102"), partition, "the day's own partition, created ahead")
}

func TestAResyncWritesTheFactsAStoppedServerMissed(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	fixture.finished(t)
	fixture.finished(t)
	require.Zero(t, fixture.factCount(t))
	fixture.facts.Resync(t.Context())
	require.Equal(t, 2, fixture.factCount(t))
	fixture.facts.Resync(t.Context())
	require.Equal(t, 2, fixture.factCount(t), "a second catch-up finds nothing")
}

func TestTheFactPartitionsAreKept(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	fixture.facts.Resync(t.Context()) // nothing to do
	fixture.finished(t)
	fixture.facts.Resync(t.Context())
	var inDefault int
	require.NoError(t, fixture.pool.QueryRow(t.Context(), "SELECT count(*) FROM run_facts_default").Scan(&inDefault))
	require.Equal(t, 1, inDefault, "without a maintenance the default partition catches the fact")

	_, err := fixture.pool.Exec(t.Context(), "CREATE TABLE run_facts_20000101 PARTITION OF run_facts FOR VALUES FROM ('2000-01-01') TO ('2000-01-02')")
	require.NoError(t, err)
	require.NoError(t, fixture.facts.Maintain(t.Context()))
	require.NoError(t, fixture.facts.Maintain(t.Context()), "idempotent")
	require.NoError(t, fixture.pool.QueryRow(t.Context(), "SELECT count(*) FROM run_facts_default").Scan(&inDefault))
	require.Zero(t, inDefault, "the day's rows moved into the day's partition")
	require.Equal(t, 1, fixture.factCount(t))
	var partitions int
	require.NoError(t, fixture.pool.QueryRow(t.Context(),
		"SELECT count(*) FROM pg_inherits JOIN pg_class ON pg_class.oid = inhrelid WHERE inhparent = 'run_facts'::regclass AND relname ~ '^run_facts_[0-9]{8}$'").Scan(&partitions))
	require.Equal(t, 8, partitions, "today and seven days ahead; the day past the retention was dropped")
}
