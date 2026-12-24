package service_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/auth"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// factFixture is a fact service with a run service on one database.
type factFixture struct {
	repositories *testapplication.Repositories
	pool         *pgxpool.Pool
	runs         *service.RunService
	facts        *service.FactService
	events       *testapplication.Events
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
	runs, err := service.NewRunService(&service.RunServiceOptions{RunRepository: repositories.Runs, Pins: pinsNothing{}, Trees: unusedTrees{}, TreeBounds: testBounds, ServerVersion: "1.2.3"})
	require.NoError(t, err)
	events := &testapplication.Events{}
	facts, err := service.NewFactService(&service.FactServiceOptions{
		FactRepository: repositories.Facts, Emitter: events, RetentionDays: 30,
		MaintenanceBatch: 2, // several steps for a few rows
	})
	require.NoError(t, err)
	_, err = service.NewFactService(&service.FactServiceOptions{FactRepository: repositories.Facts, Emitter: &testapplication.Events{}})
	require.Error(t, err, "a retention is required")
	admin := (&services{keys: keys}).acting(t, model.RoleAdmin)
	_, err = projects.Create(admin, model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{
		{Name: "check", Command: []string{"true"}, Timeout: time.Minute, Kind: model.RecipeKindCheck},
	}})
	require.NoError(t, err)
	return &factFixture{repositories: repositories, pool: pool, runs: runs, facts: facts, events: events, identity: auth.IdentityFrom(admin)}
}

// finished requests a run with its commit and finishes it green, with stages.
func (f *factFixture) finished(t *testing.T) *model.Run {
	t.Helper()
	requested, err := f.runs.Request(f.admin(t), model.NewRun{Project: "builder", Recipe: "check", Ref: new(commitHash)})
	require.NoError(t, err)
	_, err = f.runs.Queue(t.Context(), requested.ID, model.Snapshot{Commit: commitHash, Tree: commitHash}, model.TreeTotals{Files: 3}, model.Stages{}) // its intake (B92)
	require.NoError(t, err)
	granted := time.Now()
	_, err = f.runs.Start(t.Context(), requested.ID, model.Start{
		ImageDigest: imageDigest, Tree: commitHash, WorkspaceCommit: commitHash, ExecutionPolicy: "sha256:" + strings.Repeat("a", 64),
	}, model.Stages{SlotGranted: &granted, CheckoutFiles: new(int64(3))})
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

// write runs the fact writer until the test ends.
func (f *factFixture) write(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	ended := make(chan error, 1)
	go func() { ended <- f.facts.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, testapplication.Receive(t, ended, testapplication.AwaitDeadline, "ended"))
	})
}

func (f *factFixture) maintain(t *testing.T) {
	t.Helper()
	maintained, err := f.facts.Maintain(t.Context())
	require.NoError(t, err)
	require.True(t, maintained)
}

func TestAFinishedRunGetsOneFact(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	fixture.maintain(t)
	run := fixture.finished(t)
	waiting, err := fixture.runs.Request(fixture.admin(t), model.NewRun{Project: "builder", Recipe: "check"})
	require.NoError(t, err)
	fixture.write(t)
	fixture.events.AwaitFields(t, map[string]string{"name": "facts.catch_up"}) // the writer's start catches up first

	fixture.facts.Observe(t.Context(), []model.Run{*run, waiting.Run})
	fixture.facts.Observe(t.Context(), []model.Run{*run})
	fixture.facts.Observe(t.Context(), []model.Run{waiting.Run}) // no finished run: nothing queued
	require.Len(t, fixture.events.AwaitCount(t, "name", "facts.record", 2), 2, "both batches written by the writer, off the observer's way")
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

func TestTheCatchUpWritesEveryMissingFactWithinTheRetention(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	fixture.finished(t)
	old := fixture.finished(t)
	_, err := fixture.pool.Exec(t.Context(), "UPDATE runs SET finished_at = finished_at - interval '20 days', created_at = created_at - interval '20 days' WHERE id = $1", old.ID)
	require.NoError(t, err)
	tooOld := fixture.finished(t)
	_, err = fixture.pool.Exec(t.Context(), "UPDATE runs SET finished_at = finished_at - interval '40 days', created_at = created_at - interval '40 days' WHERE id = $1", tooOld.ID)
	require.NoError(t, err)
	require.Zero(t, fixture.factCount(t))

	require.NoError(t, fixture.facts.CatchUp(t.Context()))
	require.Equal(t, 2, fixture.factCount(t), "every finished run of the 30 days' retention, 20 days back too; none older")
	require.NoError(t, fixture.facts.CatchUp(t.Context()))
	require.Equal(t, 2, fixture.factCount(t), "a second catch-up finds nothing")

	fixture.finished(t)
	require.NoError(t, fixture.facts.Housekeep(t.Context()))
	require.Equal(t, 3, fixture.factCount(t), "the daily housekeeping catches up as well")
}

// unitFactsOf answers the unit attempts of every run as one attempt of one unit, or fails.
type unitFactsOf struct{ failing *atomic.Bool }

func (u unitFactsOf) UnitFacts(_ context.Context, runs []uuid.UUID) (map[uuid.UUID][]model.UnitAttemptFact, error) {
	if u.failing.Load() {
		return nil, errors.New("the units are not readable")
	}
	units := map[uuid.UUID][]model.UnitAttemptFact{}
	for _, run := range runs {
		units[run] = []model.UnitAttemptFact{{Unit: "example.com/m/a", Directory: "a", Attempt: 1, Source: model.UnitReplayed, Outcome: model.VerdictGreen}}
	}
	return units, nil
}

// A run's fact is never written without its units' facts: while its units cannot be read, the run
// has no fact, and the catch-up writes both once they can (B129).
func TestARunsFactWaitsForItsUnitsFacts(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	failing := &atomic.Bool{}
	failing.Store(true)
	facts, err := service.NewFactService(&service.FactServiceOptions{
		FactRepository: fixture.repositories.Facts, Emitter: fixture.events, RetentionDays: 30, UnitFacts: unitFactsOf{failing: failing},
	})
	require.NoError(t, err)
	fixture.finished(t)

	require.Error(t, facts.CatchUp(t.Context()))
	require.Zero(t, fixture.factCount(t), "no run fact without its units' facts")
	require.Zero(t, fixture.count(t, "SELECT count(*) FROM unit_attempt_facts_all"))

	failing.Store(false)
	require.NoError(t, facts.CatchUp(t.Context()))
	require.Equal(t, 1, fixture.factCount(t))
	require.Equal(t, 1, fixture.count(t, "SELECT count(*) FROM unit_attempt_facts_all"), "written with it")
}

func TestAResyncAsksTheWriterForACatchUp(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	fixture.write(t)
	fixture.events.AwaitFields(t, map[string]string{"name": "facts.catch_up"})
	fixture.finished(t)
	fixture.facts.Resync(t.Context())
	fixture.events.AwaitCount(t, "name", "facts.catch_up", 2)
	require.Equal(t, 1, fixture.factCount(t))
}

func TestTheFactPartitionsAreKept(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	fixture.finished(t)
	require.NoError(t, fixture.facts.CatchUp(t.Context()))
	var inDefault int
	require.NoError(t, fixture.pool.QueryRow(t.Context(), "SELECT count(*) FROM run_facts_default").Scan(&inDefault))
	require.Equal(t, 1, inDefault, "without a maintenance the default partition catches the fact")

	for day := 1; day <= 10; day++ {
		_, err := fixture.pool.Exec(t.Context(), fmt.Sprintf("CREATE TABLE run_facts_200001%02d PARTITION OF run_facts FOR VALUES FROM ('2000-01-%02d') TO ('2000-01-%02d')", day, day, day+1))
		require.NoError(t, err)
	}
	day := func() (today string) {
		require.NoError(t, fixture.pool.QueryRow(t.Context(), "SELECT to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD')").Scan(&today))
		return today
	}
	before := day()
	fixture.maintain(t)
	require.Equal(t, 3, fixture.oldPartitions(t), "at most seven days dropped a run: a clock that jumped forward costs days, never the table")
	fixture.maintain(t)
	require.Zero(t, fixture.oldPartitions(t))
	require.NoError(t, fixture.pool.QueryRow(t.Context(), "SELECT count(*) FROM run_facts_default").Scan(&inDefault))
	require.Zero(t, inDefault, "the day's rows moved into the day's partition")
	require.Equal(t, 1, fixture.factCount(t))
	var partitions int
	require.NoError(t, fixture.pool.QueryRow(t.Context(),
		"SELECT count(*) FROM pg_inherits JOIN pg_class ON pg_class.oid = inhrelid WHERE inhparent = 'run_facts'::regclass AND relname ~ '^run_facts_[0-9]{8}$'").Scan(&partitions))
	kept := []int{8}
	if day() != before { // maintenances on both sides of a midnight keep a day more
		kept = append(kept, 9)
	}
	require.Contains(t, kept, partitions, "today and seven days ahead")
}

func (f *factFixture) oldPartitions(t *testing.T) int {
	t.Helper()
	var old int
	require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT count(*) FROM pg_class WHERE relname LIKE 'run_facts_2000%' AND relkind = 'r'").Scan(&old))
	return old
}

func TestOneMaintenanceAtATime(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	transaction, err := fixture.pool.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = transaction.Rollback(context.Background()) }() // the holder of the lock, ended below
	_, err = transaction.Exec(t.Context(), "SELECT pg_advisory_xact_lock(hashtext('builder_run_facts_maintain'))")
	require.NoError(t, err)
	maintained, err := fixture.facts.Maintain(t.Context())
	require.NoError(t, err, "another maintenance holding the lock is no failure")
	require.False(t, maintained, "and this one does nothing, at once")
	require.NoError(t, transaction.Rollback(t.Context()))
	fixture.maintain(t)
}

func TestAMaintenanceMovesADaysRowsWhileFactsArrive(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	insert := func(ctx context.Context) error {
		_, err := fixture.pool.Exec(ctx, `INSERT INTO run_facts (run_id, finished_on, finished_at, project_id, project, recipe, kind, requested_by, verdict, replayed, verdict_milliseconds)
			VALUES (uuidv7(), (now() AT TIME ZONE 'UTC')::date, now(), uuidv7(), 'builder', 'check', 'check', uuidv7(), 'green', false, 1)`)
		return err
	}
	for range 10 { // five batches of two to drain while more arrive
		require.NoError(t, insert(t.Context()), "today's partition does not exist yet: the row lands in the default one")
	}
	stop, inserted := make(chan struct{}), make(chan int, 1)
	go func() {
		count := 10
		for {
			select {
			case <-stop:
				inserted <- count
				return
			default:
			}
			if insert(context.WithoutCancel(t.Context())) == nil {
				count++
			}
		}
	}()
	fixture.maintain(t)
	close(stop)
	total := testapplication.Receive(t, inserted, testapplication.AwaitDeadline, "inserted")
	require.Equal(t, total, fixture.factCount(t), "every fact written while the day's partition was attached is kept")
	var inDefault int
	require.NoError(t, fixture.pool.QueryRow(t.Context(), "SELECT count(*) FROM run_facts_default").Scan(&inDefault))
	require.Zero(t, inDefault, "none was left behind in the default partition")
}

func TestObservingNeverWaitsForTheDatabase(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	run := fixture.finished(t)
	for range 1000 { // far more batches than the queue holds, with no writer running: none blocks
		fixture.facts.Observe(t.Context(), []model.Run{*run})
	}
	fixture.write(t)
	fixture.events.AwaitFields(t, map[string]string{"name": "facts.catch_up", "outcome": "success"})
	require.Equal(t, 1, fixture.factCount(t), "what the full queue could not take, the catch-up wrote")
}

func TestACatchUpSkipsAFactThatFailsAndWritesTheOthers(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	first, refused, last := fixture.finished(t), fixture.finished(t), fixture.finished(t)
	_, err := fixture.pool.Exec(t.Context(), `CREATE FUNCTION test_refuse_fact() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$`)
	require.NoError(t, err)
	_, err = fixture.pool.Exec(t.Context(), fmt.Sprintf(
		"CREATE TRIGGER refuse BEFORE INSERT ON run_facts FOR EACH ROW WHEN (NEW.run_id = '%s') EXECUTE FUNCTION test_refuse_fact()", refused.ID))
	require.NoError(t, err)

	err = fixture.facts.CatchUp(t.Context())
	require.ErrorContains(t, err, "refused", "the failure goes to the caller, the job runner")
	require.Equal(t, 2, fixture.factCount(t), "the facts before and after the refused one are written")
	require.Error(t, fixture.facts.Housekeep(t.Context()), "a housekeeping that left a fact out fails")
	fixture.events.AwaitFields(t, map[string]string{"name": "facts.catch_up", "facts.skipped": "1", "outcome": "failure"})
	for _, written := range []*model.Run{first, last} {
		var count int
		require.NoError(t, fixture.pool.QueryRow(t.Context(), "SELECT count(*) FROM run_facts WHERE run_id = $1", written.ID).Scan(&count))
		require.Equal(t, 1, count)
	}

	_, err = fixture.pool.Exec(t.Context(), "DROP TRIGGER refuse ON run_facts")
	require.NoError(t, err)
	require.NoError(t, fixture.facts.CatchUp(t.Context()), "the skipped run stayed missing and is written by the next catch-up")
	require.Equal(t, 3, fixture.factCount(t))
}

func TestAMaintenanceKeepsTheDaysItFinished(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	today := time.Now().UTC()
	earlier, later := today.AddDate(0, 0, -3).Format(time.DateOnly), today.AddDate(0, 0, -2).Format(time.DateOnly)
	for _, day := range []string{earlier, later} {
		_, err := fixture.pool.Exec(t.Context(), `INSERT INTO run_facts (run_id, finished_on, finished_at, project_id, project, recipe, kind, requested_by, verdict, replayed, verdict_milliseconds)
			VALUES (uuidv7(), $1::date, $1::date + time '12:00', uuidv7(), 'builder', 'check', 'check', uuidv7(), 'green', false, 1)`, day)
		require.NoError(t, err, "no partition of the day: the row lands in the default one")
	}
	_, err := fixture.pool.Exec(t.Context(), `CREATE FUNCTION test_refuse_move() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$`)
	require.NoError(t, err)
	_, err = fixture.pool.Exec(t.Context(), fmt.Sprintf(
		"CREATE TRIGGER refuse BEFORE DELETE ON run_facts_default FOR EACH ROW WHEN (OLD.finished_on = '%s') EXECUTE FUNCTION test_refuse_move()", later))
	require.NoError(t, err)

	_, err = fixture.facts.Maintain(t.Context())
	require.ErrorContains(t, err, "refused")
	require.True(t, fixture.isPartition(t, earlier), "the day moved before the failure stays moved: each day commits alone")
	require.False(t, fixture.isPartition(t, later))
	require.Equal(t, 1, fixture.inDefault(t))

	_, err = fixture.pool.Exec(t.Context(), "DROP TRIGGER refuse ON run_facts_default")
	require.NoError(t, err)
	fixture.maintain(t)
	require.True(t, fixture.isPartition(t, later), "the next maintenance resumes where the last one stopped")
	require.Zero(t, fixture.inDefault(t))
	require.Equal(t, 2, fixture.factCount(t))
}

func (f *factFixture) isPartition(t *testing.T, day string) bool {
	t.Helper()
	var attached bool
	require.NoError(t, f.pool.QueryRow(t.Context(),
		"SELECT EXISTS (SELECT FROM pg_inherits WHERE inhparent = 'run_facts'::regclass AND inhrelid = to_regclass('run_facts_' || replace($1, '-', '')))", day).Scan(&attached))
	return attached
}

func (f *factFixture) inDefault(t *testing.T) int {
	t.Helper()
	var count int
	require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT count(*) FROM run_facts_default").Scan(&count))
	return count
}

func TestADrainThatFailsBetweenBatchesResumes(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	day := time.Now().UTC().AddDate(0, 0, -2).Format(time.DateOnly)
	var last string
	for range 5 {
		require.NoError(t, fixture.pool.QueryRow(t.Context(), `INSERT INTO run_facts (run_id, finished_on, finished_at, project_id, project, recipe, kind, requested_by, verdict, replayed, verdict_milliseconds)
			VALUES (uuidv7(), $1::date, $1::date + time '12:00', uuidv7(), 'builder', 'check', 'check', uuidv7(), 'green', false, 1) RETURNING run_id::text`, day).Scan(&last))
	}
	_, err := fixture.pool.Exec(t.Context(), `CREATE FUNCTION test_refuse_move() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$`)
	require.NoError(t, err)
	_, err = fixture.pool.Exec(t.Context(), fmt.Sprintf(
		"CREATE TRIGGER refuse BEFORE DELETE ON run_facts_default FOR EACH ROW WHEN (OLD.run_id = '%s') EXECUTE FUNCTION test_refuse_move()", last))
	require.NoError(t, err)

	_, err = fixture.facts.Maintain(t.Context())
	require.ErrorContains(t, err, "refused", "the third batch of two fails")
	require.False(t, fixture.isPartition(t, day))
	var moved int
	require.NoError(t, fixture.pool.QueryRow(t.Context(), "SELECT count(*) FROM run_facts_"+strings.ReplaceAll(day, "-", "")).Scan(&moved))
	require.Equal(t, 4, moved, "the batches before the failure stay moved, each committed")
	require.Equal(t, 1, fixture.inDefault(t))
	require.True(t, fixture.isPartition(t, time.Now().UTC().Format(time.DateOnly)), "the other days went on")

	_, err = fixture.pool.Exec(t.Context(), "DROP TRIGGER refuse ON run_facts_default")
	require.NoError(t, err)
	fixture.maintain(t)
	require.True(t, fixture.isPartition(t, day), "the next maintenance resumes the drain and attaches the day")
	require.Zero(t, fixture.inDefault(t))
	require.Equal(t, 5, fixture.factCount(t))
}

func TestExpiredRowsGoWhateverAnAttachDoes(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	_, err := fixture.pool.Exec(t.Context(), `INSERT INTO run_facts (run_id, finished_on, finished_at, project_id, project, recipe, kind, requested_by, verdict, replayed, verdict_milliseconds)
		SELECT uuidv7(), day, day + time '12:00', uuidv7(), 'builder', 'check', 'check', uuidv7(), 'green', false, 1
		FROM (VALUES ((now() AT TIME ZONE 'UTC')::date - 40), ((now() AT TIME ZONE 'UTC')::date - 40), ((now() AT TIME ZONE 'UTC')::date - 40),
		             ((now() AT TIME ZONE 'UTC')::date - 2)) AS days (day)`)
	require.NoError(t, err)
	_, err = fixture.pool.Exec(t.Context(), `CREATE FUNCTION test_refuse_move() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$`)
	require.NoError(t, err)
	_, err = fixture.pool.Exec(t.Context(), "CREATE TRIGGER refuse BEFORE DELETE ON run_facts_default FOR EACH ROW WHEN (OLD.finished_on > (now() AT TIME ZONE 'UTC')::date - 30) EXECUTE FUNCTION test_refuse_move()")
	require.NoError(t, err)
	_, err = fixture.facts.Maintain(t.Context())
	require.ErrorContains(t, err, "refused")
	require.Equal(t, 1, fixture.inDefault(t), "the three expired rows went in batches of their own; the retained one waits for its day")
}

// stageDay stages a day as the maintenance does before its attach, and drains it.
func (f *factFixture) stageDay(t *testing.T, day string) {
	t.Helper()
	_, err := f.pool.Exec(t.Context(), "SELECT builder_facts_stage_day('run_facts', $1::date)", day)
	require.NoError(t, err)
	_, err = f.pool.Exec(t.Context(), "SELECT builder_facts_drain_day('run_facts', $1::date, 100)", day)
	require.NoError(t, err)
}

func (f *factFixture) count(t *testing.T, query string, arguments ...any) int {
	t.Helper()
	var count int
	require.NoError(t, f.pool.QueryRow(t.Context(), query, arguments...).Scan(&count))
	return count
}

func TestACatchUpDuringAStagedDayRefillsNothing(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	day := time.Now().UTC().AddDate(0, 0, -2)
	before := func(run *model.Run) {
		_, err := fixture.pool.Exec(t.Context(), "UPDATE runs SET finished_at = $2::timestamptz, created_at = $2::timestamptz - interval '1 minute' WHERE id = $1",
			run.ID, day.Truncate(24*time.Hour).Add(12*time.Hour))
		require.NoError(t, err)
	}
	written := fixture.finished(t)
	before(written)
	require.NoError(t, fixture.facts.CatchUp(t.Context()))
	fixture.stageDay(t, day.Format(time.DateOnly))
	unwritten := fixture.finished(t)
	before(unwritten)

	require.NoError(t, fixture.facts.CatchUp(t.Context()))
	require.Equal(t, 1, fixture.count(t, "SELECT count(*) FROM run_facts_all WHERE run_id = $1", written.ID), "a staged day holds its facts: none written again")
	require.Zero(t, fixture.count(t, "SELECT count(*) FROM run_facts_all WHERE run_id = $1", unwritten.ID), "and a missing one waits for the attach")
	require.Zero(t, fixture.inDefault(t), "nothing refilled the default partition")

	fixture.maintain(t)
	require.True(t, fixture.isPartition(t, day.Format(time.DateOnly)))
	require.NoError(t, fixture.facts.CatchUp(t.Context()))
	require.Equal(t, 1, fixture.count(t, "SELECT count(*) FROM run_facts WHERE run_id = $1", unwritten.ID), "written once the day is attached")
	require.Equal(t, 1, fixture.count(t, "SELECT count(*) FROM run_facts WHERE run_id = $1", written.ID))
}

func TestARowOfAStagedDayGoesIntoItsTable(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	day := time.Now().UTC().AddDate(0, 0, -2).Format(time.DateOnly)
	fixture.stageDay(t, day)
	_, err := fixture.pool.Exec(t.Context(), `INSERT INTO run_facts (run_id, finished_on, finished_at, project_id, project, recipe, kind, requested_by, verdict, replayed, verdict_milliseconds)
		VALUES (uuidv7(), $1::date, $1::date + time '12:00', uuidv7(), 'builder', 'check', 'check', uuidv7(), 'green', false, 1)`, day)
	require.NoError(t, err)
	require.Zero(t, fixture.inDefault(t), "not where the attach must check")
	require.Equal(t, 1, fixture.count(t, "SELECT count(*) FROM run_facts_"+strings.ReplaceAll(day, "-", "")), "in the staged day's table")
	require.Equal(t, 1, fixture.count(t, "SELECT count(*) FROM run_facts_all WHERE finished_on = $1::date", day), "where readers see it")
}

// The attach of a staged day scans neither the day's table nor the default partition: PostgreSQL
// says so at DEBUG1 when a CHECK proves a partition constraint (ALTER TABLE, ATTACH PARTITION).
func TestTheAttachOfAStagedDayScansNothing(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	day := time.Now().UTC().AddDate(0, 0, -2).Format(time.DateOnly)
	for range 3 {
		_, err := fixture.pool.Exec(t.Context(), `INSERT INTO run_facts (run_id, finished_on, finished_at, project_id, project, recipe, kind, requested_by, verdict, replayed, verdict_milliseconds)
			VALUES (uuidv7(), $1::date, $1::date + time '12:00', uuidv7(), 'builder', 'check', 'check', uuidv7(), 'green', false, 1)`, day)
		require.NoError(t, err)
	}
	var notices []string
	config := fixture.pool.Config().ConnConfig.Copy()
	config.OnNotice = func(_ *pgconn.PgConn, notice *pgconn.Notice) { notices = append(notices, notice.Message) }
	connection, err := pgx.ConnectConfig(t.Context(), config)
	require.NoError(t, err)
	defer func() { require.NoError(t, connection.Close(context.WithoutCancel(t.Context()))) }()
	for _, statement := range []string{
		"SELECT builder_facts_stage_day('run_facts', $1::date)", "SELECT builder_facts_drain_day('run_facts', $1::date, 100)",
		"SELECT builder_facts_seal_day('run_facts', $1::date, 1000)", "SELECT builder_facts_validate_day('run_facts', $1::date)",
	} {
		_, err := connection.Exec(t.Context(), statement, day)
		require.NoError(t, err, statement)
	}
	_, err = connection.Exec(t.Context(), "SET client_min_messages = debug1")
	require.NoError(t, err)
	_, err = connection.Exec(t.Context(), "SELECT builder_facts_attach_day('run_facts', $1::date)", day)
	require.NoError(t, err)
	partition := "run_facts_" + strings.ReplaceAll(day, "-", "")
	require.Contains(t, notices, `partition constraint for table "`+partition+`" is implied by existing constraints`, "%q", notices)
	require.Contains(t, notices, `updated partition constraint for default partition "run_facts_default" is implied by existing constraints`, "%q", notices)
	require.True(t, fixture.isPartition(t, day))
	require.Equal(t, 3, fixture.count(t, "SELECT count(*) FROM run_facts WHERE finished_on = $1::date", day))
	require.Zero(t, fixture.count(t, "SELECT count(*) FROM run_facts_staged"), "the mark went")
	require.Zero(t, fixture.count(t, "SELECT count(*) FROM pg_constraint WHERE conrelid = 'run_facts_default'::regclass AND conname ~ '^run_facts_default_not_'"), "and the default partition's CHECK")
}

// insertFact writes the run's fact of the day as the writer does: a fact already there is kept.
func (f *factFixture) insertFact(t *testing.T, day string, run string) {
	t.Helper()
	_, err := f.pool.Exec(t.Context(), `INSERT INTO run_facts (run_id, finished_on, finished_at, project_id, project, recipe, kind, requested_by, verdict, replayed, verdict_milliseconds)
		VALUES ($2::uuid, $1::date, $1::date + time '12:00', uuidv7(), 'builder', 'check', 'check', uuidv7(), 'green', false, 1) ON CONFLICT DO NOTHING`, day, run)
	require.NoError(t, err)
}

// A fact written again after its day was staged and before the drain took its row lands in the
// day's table while the original waits in the default partition: readers see it once (B41).
func TestAFactWrittenAgainWhileItsDayIsStagedIsReadOnce(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	day := time.Now().UTC().AddDate(0, 0, -2).Format(time.DateOnly)
	run := "01a23dee-0000-7000-8000-000000000001"
	fixture.insertFact(t, day, run)
	_, err := fixture.pool.Exec(t.Context(), "SELECT builder_facts_stage_day('run_facts', $1::date)", day)
	require.NoError(t, err)
	fixture.insertFact(t, day, run) // the retry, before any drain
	require.Equal(t, 1, fixture.inDefault(t), "the original waits for the drain")
	require.Equal(t, 1, fixture.count(t, "SELECT count(*) FROM run_facts_"+strings.ReplaceAll(day, "-", "")), "the copy is in the day's table")

	require.Equal(t, 1, fixture.count(t, "SELECT count(*) FROM run_facts_all WHERE run_id = $1", run), "read once")
	fixture.maintain(t)
	require.True(t, fixture.isPartition(t, day))
	require.Equal(t, 1, fixture.count(t, "SELECT count(*) FROM run_facts_all WHERE run_id = $1", run), "and once after the attach")
}

// role creates a role without login for the test, granted what grants say (each a GRANT's
// privileges and object, "SELECT ON run_facts_all"), and drops it after the test.
func (f *factFixture) role(t *testing.T, name string, grants ...string) string {
	t.Helper()
	var database string
	require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT current_database()").Scan(&database))
	role := pgx.Identifier{name + "_" + strings.ReplaceAll(database, "-", "_")}.Sanitize() // roles belong to the cluster
	_, err := f.pool.Exec(t.Context(), "CREATE ROLE "+role+" NOLOGIN")
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx := context.WithoutCancel(t.Context())
		_, _ = f.pool.Exec(ctx, "DROP OWNED BY "+role)
		_, _ = f.pool.Exec(ctx, "DROP ROLE "+role)
	})
	for _, grant := range grants {
		_, err := f.pool.Exec(t.Context(), "GRANT "+grant+" TO "+role)
		require.NoError(t, err, grant)
	}
	return role
}

// as runs read in a transaction acting as role, rolled back after it.
func (f *factFixture) as(t *testing.T, role string, options pgx.TxOptions, read func(pgx.Tx) error) error {
	t.Helper()
	transaction, err := f.pool.BeginTx(t.Context(), options)
	require.NoError(t, err)
	defer func() { _ = transaction.Rollback(context.WithoutCancel(t.Context())) }()
	_, err = transaction.Exec(t.Context(), "SET LOCAL ROLE "+role)
	require.NoError(t, err)
	return read(transaction)
}

// The read-only role docs/deployment.md recommends reads run_facts_all, a staged day included,
// with SELECT on the view and EXECUTE on its function alone: the staged days are read as the
// view's owner. A role without those grants reads neither, not by a call of the function either
// (B41).
func TestTheReaderRoleReadsTheStagedDaysAndNoOtherRoleDoes(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	day := time.Now().UTC().AddDate(0, 0, -2).Format(time.DateOnly)
	fixture.insertFact(t, day, "01a23dee-0000-7000-8000-000000000002")
	fixture.stageDay(t, day)
	fixture.insertFact(t, time.Now().UTC().Format(time.DateOnly), "01a23dee-0000-7000-8000-000000000003")
	reader := fixture.role(t, "facts_reader", "SELECT ON run_facts_all", "EXECUTE ON FUNCTION builder_run_facts_staged_rows()")
	stranger := fixture.role(t, "facts_stranger")

	require.NoError(t, fixture.as(t, reader, pgx.TxOptions{}, func(transaction pgx.Tx) error {
		var read int
		require.NoError(t, transaction.QueryRow(t.Context(), "SELECT count(*) FROM run_facts_all").Scan(&read))
		require.Equal(t, 2, read, "the staged day and today's partition")
		_, err := transaction.Exec(t.Context(), "SELECT count(*) FROM run_facts_staged")
		require.Error(t, err, "the role has no grant beyond the view")
		return nil
	}))
	for _, read := range []string{"SELECT count(*) FROM builder_run_facts_staged_rows()", "SELECT count(*) FROM run_facts_all"} {
		err := fixture.as(t, stranger, pgx.TxOptions{}, func(transaction pgx.Tx) error {
			_, err := transaction.Exec(t.Context(), read)
			return err
		})
		var refused *pgconn.PgError
		require.ErrorAs(t, err, &refused, read)
		require.Equal(t, "42501", refused.Code, read)
	}
}

// A reader whose snapshot still holds the mark of a day whose table retention dropped since, and
// who created a temporary view named like that table, reads nothing of it: the staged rows look in
// the migration's schema only, never in the caller's temporary one, so no expression of the
// caller's runs with the owner's privileges.
func TestATemporaryViewNamedLikeADroppedStagedDayIsNeverRead(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	day := time.Now().UTC().AddDate(0, 0, -2).Format(time.DateOnly)
	partition := "run_facts_" + strings.ReplaceAll(day, "-", "")
	fixture.insertFact(t, day, "01a23dee-0000-7000-8000-000000000004")
	fixture.stageDay(t, day)
	reader := fixture.role(t, "facts_shadow", "SELECT ON run_facts_all", "EXECUTE ON FUNCTION builder_run_facts_staged_rows()")
	var owner string
	require.NoError(t, fixture.pool.QueryRow(t.Context(), "SELECT current_user").Scan(&owner))

	require.NoError(t, fixture.as(t, reader, pgx.TxOptions{IsoLevel: pgx.RepeatableRead}, func(transaction pgx.Tx) error {
		_, err := transaction.Exec(t.Context(), "SELECT 1") // the snapshot that keeps the mark
		require.NoError(t, err)
		_, err = fixture.pool.Exec(t.Context(), "SELECT builder_facts_drop('run_facts', $1)", partition) // retention
		require.NoError(t, err)
		_, err = transaction.Exec(t.Context(), fmt.Sprintf(`CREATE TEMPORARY VIEW %s AS SELECT (jsonb_populate_record(NULL::run_facts, jsonb_build_object(
			'run_id', '01a23dee-0000-7000-8000-0000000000ff', 'finished_on', %s, 'project', current_user))).*`,
			pgx.Identifier{partition}.Sanitize(), "'"+day+"'"))
		require.NoError(t, err)
		rows, err := transaction.Query(t.Context(), "SELECT project FROM run_facts_all WHERE finished_on = $1::date", day)
		require.NoError(t, err)
		projects, err := pgx.CollectRows(rows, pgx.RowTo[string])
		require.NoError(t, err)
		require.NotContains(t, projects, owner, "the caller's view ran as the owner")
		require.Empty(t, projects, "the day is gone, its shadow never read")
		return nil
	}))
}

// A transaction whose snapshot predates an attach still sees the day's mark, while the planner
// reads the day as a partition of run_facts: the staged rows leave it out, so the day counts once.
func TestAReadWhoseSnapshotPredatesTheAttachCountsTheDayOnce(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	day := time.Now().UTC().AddDate(0, 0, -2).Format(time.DateOnly)
	for index := range 3 {
		fixture.insertFact(t, day, fmt.Sprintf("01a23dee-0000-7000-8000-00000000001%d", index))
	}
	for _, statement := range []string{
		"SELECT builder_facts_stage_day('run_facts', $1::date)", "SELECT builder_facts_drain_day('run_facts', $1::date, 100)",
		"SELECT builder_facts_seal_day('run_facts', $1::date, 1000)", "SELECT builder_facts_validate_day('run_facts', $1::date)",
	} {
		_, err := fixture.pool.Exec(t.Context(), statement, day)
		require.NoError(t, err, statement)
	}
	reader, err := fixture.pool.BeginTx(t.Context(), pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	require.NoError(t, err)
	defer func() { _ = reader.Rollback(context.WithoutCancel(t.Context())) }()
	_, err = reader.Exec(t.Context(), "SELECT 1") // the snapshot, no lock on the tables
	require.NoError(t, err)

	_, err = fixture.pool.Exec(t.Context(), "SELECT builder_facts_attach_day('run_facts', $1::date)", day)
	require.NoError(t, err)
	var read int
	require.NoError(t, reader.QueryRow(t.Context(), "SELECT count(*) FROM run_facts_all WHERE finished_on = $1::date", day).Scan(&read))
	require.Equal(t, 3, read, "once, not from the partition and the mark both")
}

// The staged rows name the schema the function lives in as an identifier: a schema whose name
// needs quoting (mixed case, a space) is read like any other.
func TestTheStagedRowsReadASchemaWhoseNameNeedsQuoting(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	day := time.Now().UTC().AddDate(0, 0, -2).Format(time.DateOnly)
	partition := "run_facts_" + strings.ReplaceAll(day, "-", "")
	for _, statement := range []string{
		`CREATE SCHEMA "Facts Home"`,
		`CREATE TABLE "Facts Home".run_facts_staged (LIKE run_facts_staged)`,
		`CREATE TABLE "Facts Home".run_facts_default (LIKE run_facts)`,
		`CREATE TABLE "Facts Home".` + partition + ` (LIKE run_facts)`,
		`INSERT INTO "Facts Home".run_facts_staged (day) VALUES ('` + day + `')`,
		`INSERT INTO "Facts Home".` + partition + ` (run_id, finished_on, finished_at, project_id, project, recipe, kind, requested_by, verdict, replayed, verdict_milliseconds)
			VALUES (uuidv7(), '` + day + `', '` + day + ` 12:00', uuidv7(), 'builder', 'check', 'check', uuidv7(), 'green', false, 1)`,
		// the function as a migration in that schema would leave it: its search_path is the schema
		`ALTER FUNCTION builder_run_facts_staged_rows() SET search_path = "Facts Home", pg_temp`,
	} {
		_, err := fixture.pool.Exec(t.Context(), statement)
		require.NoError(t, err, statement)
	}
	require.Equal(t, 1, fixture.count(t, "SELECT count(*) FROM builder_run_facts_staged_rows()"))
}

// The retention keeps every UTC partition that overlaps its oldest day of the time zone, and drops
// the one before it (B118): east of UTC the oldest local day begins in the UTC day before its date,
// west of it the UTC day of its date holds the end of the local day before.
func TestTheFactRetentionKeepsTheOldestLocalDayWhole(t *testing.T) {
	t.Parallel()
	for _, zone := range []string{"Asia/Tokyo", "America/New_York"} {
		t.Run(zone, func(t *testing.T) {
			t.Parallel()
			location, err := time.LoadLocation(zone)
			require.NoError(t, err)
			fixture := newFactFixture(t)
			facts, err := service.NewFactService(&service.FactServiceOptions{
				FactRepository: fixture.repositories.Facts, Emitter: fixture.events, RetentionDays: 7, TimeZone: location,
			})
			require.NoError(t, err)
			retained := model.RetainedAt(time.Now(), location, 7)
			kept := retained.FirstStart.Add(30 * time.Minute)    // the first half hour of the oldest local day
			dropped := retained.FirstPartition.Add(-time.Minute) // in the partition before
			require.True(t, dropped.Before(retained.FirstStart), "a minute of a day past the retention")
			_, err = fixture.pool.Exec(t.Context(), `INSERT INTO run_facts (run_id, finished_on, finished_at, project_id, project, recipe, kind, requested_by, verdict, replayed, verdict_milliseconds)
				SELECT uuidv7(), (at AT TIME ZONE 'UTC')::date, at, uuidv7(), 'builder', 'check', 'check', uuidv7(), 'green', false, 1
				FROM unnest($1::timestamptz[]) AS at`, []time.Time{kept, dropped})
			require.NoError(t, err)

			_, err = facts.Maintain(t.Context())
			require.NoError(t, err)
			require.Equal(t, 1, fixture.count(t, "SELECT count(*) FROM run_facts WHERE finished_at = $1", kept), "kept, in its day's partition")
			require.True(t, fixture.isPartition(t, retained.FirstPartition.Format(time.DateOnly)))
			require.Zero(t, fixture.count(t, "SELECT count(*) FROM run_facts WHERE finished_at = $1", dropped))
		})
	}
}

// East of UTC the oldest retained day begins in the UTC day before its date: the catch-up writes
// the facts of its first hours too, from the day's start, not from its date (B118).
func TestTheCatchUpWritesTheFirstHoursOfTheOldestDayEastOfUTC(t *testing.T) {
	t.Parallel()
	tokyo, err := time.LoadLocation("Asia/Tokyo")
	require.NoError(t, err)
	fixture := newFactFixture(t)
	facts, err := service.NewFactService(&service.FactServiceOptions{
		FactRepository: fixture.repositories.Facts, Emitter: fixture.events, RetentionDays: 7, TimeZone: tokyo,
	})
	require.NoError(t, err)
	retained := model.RetainedAt(time.Now(), tokyo, 7)
	early := fixture.finished(t)
	finished := retained.FirstStart.Add(30 * time.Minute) // 00:30 in Tokyo, 15:30 UTC on the day before the date
	require.True(t, finished.Before(retained.FirstDay), "before the date's UTC midnight")
	_, err = fixture.pool.Exec(t.Context(), "UPDATE runs SET finished_at = $2, created_at = $2::timestamptz - interval '1 minute' WHERE id = $1", early.ID, finished)
	require.NoError(t, err)

	require.NoError(t, facts.CatchUp(t.Context()))
	require.Equal(t, 1, fixture.count(t, "SELECT count(*) FROM run_facts_all WHERE run_id = $1", early.ID))
}
