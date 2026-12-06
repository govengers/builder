package repository_test

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
)

// factsOn is a fact repository on a database of its own, and its pool.
func factsOn(t *testing.T) (*repository.FactRepository, *pgxpool.Pool) {
	t.Helper()
	pool, err := database.NewPool(t.Context(), postgres.Database(t), 4)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	facts, err := repository.NewFactRepository(&repository.FactRepositoryOptions{Pool: pool})
	require.NoError(t, err)
	return facts, pool
}

// finishedRun is a finished run of a units recipe, ended at finished.
func finishedRun(finished time.Time) model.Run {
	created := finished.Add(-time.Minute)
	return model.Run{
		ID: uuid.New(), State: model.RunStateFinished, Verdict: model.VerdictRed, CreatedAt: created, FinishedAt: &finished,
		ProjectID: uuid.New(), Project: "builder", Recipe: model.Recipe{Name: "check", Kind: model.RecipeKindCheck}, RequestedBy: uuid.New(),
	}
}

// A run's fact comes with its decided unit attempts' facts and their executed tests' facts, in one
// transaction, each unit by its import path: an executed attempt with its assignment, agent and
// stages, a replayed one without tests, a compile red decided from the build's report without a key or a duration; written again, nothing
// doubles (B129).
func TestARunsFactComesWithItsUnitsAndTestsFacts(t *testing.T) {
	t.Parallel()
	facts, pool := factsOn(t)
	run := finishedRun(time.Now().UTC().Truncate(time.Second))
	assignment, agent, session := uuid.New(), uuid.New(), uuid.New()
	queue := 1500 * time.Millisecond
	var key model.UnitKey
	key[0] = 7
	units := map[uuid.UUID][]model.UnitAttemptFact{run.ID: {
		{
			Unit: "example.com/m/a", Directory: "a", Attempt: 1, Source: model.UnitExecuted, Outcome: model.VerdictRed,
			Duration: new(4 * time.Second), FullKey: key, Assignment: &assignment, Agent: &agent, AgentSession: &session, Queue: &queue,
			Stages:       model.AgentStages{model.StageClaim: 2 * time.Second, model.StageCommand: 3 * time.Second, model.StageDeliver: 5 * time.Millisecond},
			TestsOmitted: 2,
			Tests: []model.UnitTest{
				{Name: "TestA", Outcome: "pass", Duration: 10 * time.Millisecond},
				{Name: "TestB", Outcome: "fail", Duration: 20 * time.Millisecond},
				{Name: "TestC/sub", Outcome: "skip"},
			},
		},
		{
			Unit: "example.com/m/b", Directory: "b", Attempt: 1, Source: model.UnitReplayed, Outcome: model.VerdictGreen, Duration: new(time.Second),
			FullKey: key, Notice: model.UnitStoredRed, Tests: []model.UnitTest{{Name: "TestReplayed", Outcome: "pass"}},
		},
		{Unit: "example.com/m/c", Directory: "c", Attempt: 1, Source: model.UnitBuild, Outcome: model.VerdictRed, Notice: model.UnitCompileFailed},
	}}

	for range 2 {
		recorded, err := facts.Record(t.Context(), []model.Run{run}, units)
		require.NoError(t, err)
		require.Equal(t, 1, recorded)
	}

	count := func(query string) int {
		var counted int
		require.NoError(t, pool.QueryRow(t.Context(), query, run.ID).Scan(&counted), query)
		return counted
	}
	require.Equal(t, 1, count("SELECT count(*) FROM run_facts_all WHERE run_id = $1"))
	require.Equal(t, 3, count("SELECT count(*) FROM unit_attempt_facts_all WHERE run_id = $1"), "written twice, kept once")
	require.Equal(t, 3, count("SELECT count(*) FROM test_facts_all WHERE run_id = $1"), "the executed attempt's tests only")

	var (
		directory, source, outcome    string
		finishedOn                    time.Time
		fullKey                       []byte
		gotAssignment, gotAgent       *uuid.UUID
		queueMilliseconds, claim, cmd *int64
		deliver, fetch                *int64
		omitted, duration             int64
	)
	require.NoError(t, pool.QueryRow(t.Context(), `SELECT directory, source, outcome, finished_on, full_key, assignment_id, agent_id,
		queue_milliseconds, claim_milliseconds, command_milliseconds, deliver_milliseconds, fetch_milliseconds, tests_omitted, duration_milliseconds
		FROM unit_attempt_facts WHERE run_id = $1 AND unit = 'example.com/m/a'`, run.ID).Scan(&directory, &source, &outcome, &finishedOn, &fullKey,
		&gotAssignment, &gotAgent, &queueMilliseconds, &claim, &cmd, &deliver, &fetch, &omitted, &duration))
	require.Equal(t, "a", directory)
	require.Equal(t, "executed", source)
	require.Equal(t, "red", outcome)
	require.Equal(t, run.FinishedAt.Format(time.DateOnly), finishedOn.Format(time.DateOnly), "the run's day, not the attempt's")
	require.Equal(t, key[:], fullKey)
	require.Equal(t, assignment, *gotAssignment)
	require.Equal(t, agent, *gotAgent)
	require.Equal(t, int64(1500), *queueMilliseconds)
	require.Equal(t, int64(2000), *claim)
	require.Equal(t, int64(3000), *cmd)
	require.Equal(t, int64(5), *deliver)
	require.Nil(t, fetch, "a stage the agent did not report")
	require.Equal(t, int64(2), omitted)
	require.Equal(t, int64(4000), duration)

	var notice *string
	var none []byte
	var noAssignment *uuid.UUID
	require.NoError(t, pool.QueryRow(t.Context(), `SELECT notice, full_key, assignment_id FROM unit_attempt_facts
		WHERE run_id = $1 AND unit = 'example.com/m/c'`, run.ID).Scan(&notice, &none, &noAssignment))
	require.Equal(t, "compile-failed", *notice)
	require.Nil(t, none, "no key computed")
	require.Nil(t, noAssignment)
	var noDuration *int64
	require.NoError(t, pool.QueryRow(t.Context(), `SELECT duration_milliseconds FROM unit_attempt_facts
		WHERE run_id = $1 AND unit = 'example.com/m/c'`, run.ID).Scan(&noDuration))
	require.Nil(t, noDuration, "decided from the build's report: no command ran")

	var test, testOutcome string
	var testDuration int64
	require.NoError(t, pool.QueryRow(t.Context(), `SELECT test, outcome, duration_milliseconds FROM test_facts
		WHERE run_id = $1 AND unit = 'example.com/m/a' AND outcome = 'fail'`, run.ID).Scan(&test, &testOutcome, &testDuration))
	require.Equal(t, "TestB", test)
	require.Equal(t, int64(20), testDuration)
}

// A run without units writes its fact alone, as before B129.
func TestARunWithoutUnitsWritesItsFactAlone(t *testing.T) {
	t.Parallel()
	facts, pool := factsOn(t)
	run := finishedRun(time.Now().UTC())
	recorded, err := facts.Record(t.Context(), []model.Run{run}, nil)
	require.NoError(t, err)
	require.Equal(t, 1, recorded)
	var units int
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT count(*) FROM unit_attempt_facts").Scan(&units))
	require.Zero(t, units)
}

// The maintenance keeps the unit and test facts' partitions as it keeps run_facts': a day whose
// rows the default partition caught gets its table, attached, with its rows in it (00040, B129).
func TestTheUnitAndTestFactsAreMaintainedLikeTheRunFacts(t *testing.T) {
	t.Parallel()
	facts, pool := factsOn(t)
	finished := time.Now().UTC().AddDate(0, 0, -3)
	run := finishedRun(finished)
	assignment := uuid.New()
	_, err := facts.Record(t.Context(), []model.Run{run}, map[uuid.UUID][]model.UnitAttemptFact{run.ID: {{
		Unit: "example.com/m/a", Directory: "a", Attempt: 1, Source: model.UnitExecuted, Outcome: model.VerdictGreen, Assignment: &assignment,
		Tests: []model.UnitTest{{Name: "TestA", Outcome: "pass"}},
	}}})
	require.NoError(t, err)
	for _, table := range repository.FactTables {
		maintained, err := facts.Maintain(t.Context(), table, repository.MaintenancePolicy{
			DaysAhead: 1, FirstDay: time.Now().UTC().AddDate(0, 0, -30), MaximumDrops: 1, BatchSize: 100,
		})
		require.NoError(t, err, table)
		require.True(t, maintained, table)
	}
	var partition string
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT tableoid::regclass::text FROM unit_attempt_facts WHERE run_id = $1", run.ID).Scan(&partition))
	require.Equal(t, "unit_attempt_facts_"+finished.Format("20060102"), partition)
	var attached int
	require.NoError(t, pool.QueryRow(t.Context(), `SELECT count(*) FROM pg_inherits WHERE inhparent = 'test_facts'::regclass
		AND inhrelid = to_regclass('test_facts_' || $1)`, finished.Format("20060102")).Scan(&attached))
	require.Equal(t, 1, attached, "test_facts got the day's partition too")
}

// A run's facts read whole through unit_attempt_facts_all and test_facts_all while their day is
// drained in batches: a row already moved is not hidden by the run's rows still waiting in the
// default partition (the staged rows match on the primary key, B129).
func TestARunsUnitFactsReadWholeBetweenTwoDrainBatches(t *testing.T) {
	t.Parallel()
	facts, pool := factsOn(t)
	finished := time.Now().UTC().AddDate(0, 0, -3)
	run := finishedRun(finished)
	assignment := uuid.New()
	attempts := make([]model.UnitAttemptFact, 0, 5)
	for index := range 5 {
		attempts = append(attempts, model.UnitAttemptFact{
			Unit: "example.com/m/" + string(rune('a'+index)), Directory: string(rune('a' + index)), Attempt: 1,
			Source: model.UnitExecuted, Outcome: model.VerdictGreen, Assignment: &assignment,
			Tests: []model.UnitTest{{Name: "TestOne", Outcome: "pass"}},
		})
	}
	_, err := facts.Record(t.Context(), []model.Run{run}, map[uuid.UUID][]model.UnitAttemptFact{run.ID: attempts})
	require.NoError(t, err)
	day := finished.Format(time.DateOnly)
	for _, table := range []string{"unit_attempt_facts", "test_facts"} {
		read := func() int {
			var counted int
			require.NoError(t, pool.QueryRow(t.Context(), "SELECT count(*) FROM "+table+"_all WHERE run_id = $1", run.ID).Scan(&counted))
			return counted
		}
		require.Equal(t, 5, read(), table)
		_, err := pool.Exec(t.Context(), "SELECT builder_facts_stage_day($1, $2::date)", table, day)
		require.NoError(t, err)
		var moved int
		require.NoError(t, pool.QueryRow(t.Context(), "SELECT builder_facts_drain_day($1, $2::date, 2)", table, day).Scan(&moved))
		require.Equal(t, 2, moved, table)
		require.Equal(t, 5, read(), "%s between two batches: none hidden, none twice", table)
		for range 3 {
			_, err = pool.Exec(t.Context(), "SELECT builder_facts_drain_day($1, $2::date, 2)", table, day)
			require.NoError(t, err)
		}
		require.Equal(t, 5, read(), "%s drained", table)
	}
}

// A test test_facts cannot take (an empty name, a name over 4096 bytes, an unknown outcome, a name
// with a NUL or bytes that are not UTF-8) is left out and counted as omitted: an agent's optional detail never keeps its run from its fact (B123).
func TestATestFactsCannotTakeIsOmittedNotFatal(t *testing.T) {
	t.Parallel()
	facts, pool := factsOn(t)
	run := finishedRun(time.Now().UTC())
	assignment := uuid.New()
	_, err := facts.Record(t.Context(), []model.Run{run}, map[uuid.UUID][]model.UnitAttemptFact{run.ID: {{
		Unit: "example.com/m/a", Directory: "a", Attempt: 1, Source: model.UnitExecuted, Outcome: model.VerdictRed, Assignment: &assignment,
		TestsOmitted: 1,
		Tests: []model.UnitTest{
			{Name: "TestKept", Outcome: "fail"},
			{Name: "", Outcome: "pass"},
			{Name: strings.Repeat("x", 4097), Outcome: "pass"},
			{Name: "TestOdd", Outcome: "maybe"},
			{Name: "TestNul\x00", Outcome: "pass"},
			{Name: "TestNotUTF8\xff", Outcome: "pass"},
		},
	}}})
	require.NoError(t, err)
	var omitted, tests int64
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT tests_omitted FROM unit_attempt_facts WHERE run_id = $1", run.ID).Scan(&omitted))
	require.Equal(t, int64(1+5), omitted, "the agent's own count and the five left out")
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT count(*) FROM test_facts WHERE run_id = $1", run.ID).Scan(&tests))
	require.Equal(t, int64(1), tests)
}

// A run's fact and its units' facts are one transaction: when the tests' insert fails, neither the
// run's fact nor any unit's fact stays (B129).
func TestARunsFactsAreAllOrNothing(t *testing.T) {
	t.Parallel()
	facts, pool := factsOn(t)
	for _, statement := range []string{
		`CREATE FUNCTION fail_test_facts() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'the disk is full'; END; $$`,
		`CREATE TRIGGER fail_test_facts BEFORE INSERT ON test_facts FOR EACH ROW EXECUTE FUNCTION fail_test_facts()`,
	} {
		_, err := pool.Exec(t.Context(), statement)
		require.NoError(t, err, statement)
	}
	run := finishedRun(time.Now().UTC())
	assignment := uuid.New()
	_, err := facts.Record(t.Context(), []model.Run{run}, map[uuid.UUID][]model.UnitAttemptFact{run.ID: {{
		Unit: "example.com/m/a", Directory: "a", Attempt: 1, Source: model.UnitExecuted, Outcome: model.VerdictGreen, Assignment: &assignment,
		Tests: []model.UnitTest{{Name: "TestA", Outcome: "pass"}},
	}}})
	require.ErrorContains(t, err, "the disk is full")
	for _, table := range []string{"run_facts_all", "unit_attempt_facts_all", "test_facts_all"} {
		var rows int
		require.NoError(t, pool.QueryRow(t.Context(), "SELECT count(*) FROM "+table+" WHERE run_id = $1", run.ID).Scan(&rows))
		require.Zero(t, rows, table)
	}
}
