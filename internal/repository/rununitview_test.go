package repository_test

import (
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/units"
)

func TestARunsUnitsReadWhatFailedFirstAndAreCounted(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	stored, run := unitRepository(t, pool), queuedRun(t, repositories)
	decided := func(name string, outcome model.Verdict, source model.UnitSource, notice model.UnitNotice) model.RunUnit {
		unit, err := model.NewRunUnit(*run, "example.com/"+name, name).Decided(model.UnitDecision{Outcome: outcome, Source: source, Notice: notice})
		require.NoError(t, err)
		return unit
	}
	require.NoError(t, stored.Insert(t.Context(), []model.RunUnit{
		decided("a", model.VerdictGreen, model.UnitBuild, model.UnitNotCached),
		model.NewRunUnit(*run, "example.com/b", "b"),
		decided("c", model.VerdictErrored, model.UnitBuild, ""),
		decided("d", model.VerdictRed, model.UnitBuild, model.UnitCompileFailed),
	}))

	page, err := stored.Page(t.Context(), run.ID, 0, 3)
	require.NoError(t, err)
	rest, err := stored.Page(t.Context(), run.ID, 3, 3)
	require.NoError(t, err)
	var names []string
	for _, unit := range append(page, rest...) {
		names = append(names, unit.Directory)
	}
	require.Equal(t, []string{"d", "c", "b", "a"}, names)

	counts, err := stored.Counts(t.Context(), run.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunUnitCounts{Queued: 1, Green: 1, Red: 1, Errored: 1, NotCached: 1, CompileFailed: 1}, counts)

	for _, name := range []string{"example.com/d", "d"} {
		found, err := stored.Find(t.Context(), run.ID, name, 0)
		require.NoError(t, err)
		require.Equal(t, "example.com/d", found.Unit, name)
	}
	_, err = stored.Find(t.Context(), run.ID, "d", 2)
	require.ErrorIs(t, err, model.ErrNotFound, "an attempt the unit has not had")
	_, err = stored.Find(t.Context(), run.ID, "example.com/none", 0)
	require.ErrorIs(t, err, model.ErrNotFound)
}

func TestAHeldUnitNamesItsAgent(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	key := agentKey(t, repositories)
	stored, run := unitRepository(t, pool), assigned(t, repositories, key, uuid.New())
	require.NoError(t, stored.Insert(t.Context(), []model.RunUnit{model.NewRunUnit(*run, "example.com/a", "a")}))
	_, err := stored.Move(t.Context(), run.ID, "example.com/a", 1, func(current model.RunUnit) (model.RunUnit, error) {
		return current.Assigned(run.ID) // an M3 run's assignment has the run's id
	})
	require.NoError(t, err)

	page, err := stored.Page(t.Context(), run.ID, 0, 1)

	require.NoError(t, err)
	require.Equal(t, key, *page[0].AgentID)
	require.NotEmpty(t, page[0].AgentName)
	require.NotNil(t, page[0].AssignedAt)
}

func TestARunReadsItsFirstFailure(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	run := queuedRun(t, repositories)
	require.Nil(t, run.FirstFailure)
	failure := model.FirstFailure{Unit: "example.com/a", Attempt: 1, Tests: []string{"TestA"}, WillRetry: true}
	require.NoError(t, repositories.Runs.SetFirstFailure(t.Context(), run.ID, failure))

	read, err := repositories.Runs.ByID(t.Context(), run.ID)

	require.NoError(t, err)
	require.Equal(t, &failure, read.FirstFailure)
}

// A page of units carries of an attempt's tests only what is shown: their counts and the names of
// at most ten failed ones, never the tests themselves (B128).
func TestAPageOfUnitsCarriesABoundedSummaryOfTheTests(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	stored, run := unitRepository(t, pool), queuedRun(t, repositories)
	results := []units.TestResult{{Name: "TestGreen", Result: "PASS"}}
	for index := range 12 {
		results = append(results, units.TestResult{Name: fmt.Sprintf("Test%02d", index), Result: "FAIL"})
	}
	red, err := model.NewRunUnit(*run, "example.com/a", "a").Decided(model.UnitDecision{
		Outcome: model.VerdictRed, Source: model.UnitBuild,
		Tests: &model.RunUnitTests{Tests: results, Passed: 1, Failed: 14, Summarised: true},
	})
	require.NoError(t, err)
	require.NoError(t, stored.Insert(t.Context(), []model.RunUnit{red}))

	page, err := stored.Page(t.Context(), run.ID, 0, 1)

	require.NoError(t, err)
	require.Nil(t, page[0].Decision.Tests)
	require.Equal(t, &model.RunUnitTestSummary{
		Passed: 1, Failed: 14, Omitted: 2,
		FailedNames: []string{"Test00", "Test01", "Test02", "Test03", "Test04", "Test05", "Test06", "Test07", "Test08", "Test09"},
	}, page[0].Tests)
}

// Noting that a unit's line is in the run's log leaves the unit's row as it is, so it wakes no
// live read of the units.
func TestMarkingALineLoggedLeavesTheUnitsRowAlone(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	stored, run := unitRepository(t, pool), queuedRun(t, repositories)
	red, err := model.NewRunUnit(*run, "example.com/a", "a").Decided(model.UnitDecision{Outcome: model.VerdictRed, Source: model.UnitBuild})
	require.NoError(t, err)
	require.NoError(t, stored.Insert(t.Context(), []model.RunUnit{red}))
	version := func() (version string) {
		require.NoError(t, pool.QueryRow(t.Context(), "SELECT xmin::text FROM run_units WHERE run_id = $1", run.ID).Scan(&version))
		return version
	}
	before := version()

	require.NoError(t, stored.CommitLog(t.Context(), model.UnitLogCommit{
		Run: run.ID, Length: 1, BuildDone: true, Lines: []model.RunUnitView{{RunUnit: model.RunUnit{Unit: "example.com/a", Attempt: 1}}},
	}))

	require.Equal(t, before, version())
	unlogged, err := stored.Unlogged(t.Context(), run.ID)
	require.NoError(t, err)
	require.Empty(t, unlogged)
}

// Every units run whose log is still owed is found, however many there are.
func TestEveryOwedRunLogIsListed(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	stored, run := unitRepository(t, pool), queuedRun(t, repositories)
	const more = 120
	_, err := pool.Exec(t.Context(), `INSERT INTO runs SELECT copy.* FROM runs, generate_series(1, $2) AS place,
		LATERAL jsonb_populate_record(runs, jsonb_build_object('id', gen_random_uuid(), 'place', place)) AS copy WHERE runs.id = $1`, run.ID, more)
	require.NoError(t, err)
	_, err = pool.Exec(t.Context(), "INSERT INTO run_unit_logs (run_id) SELECT id FROM runs")
	require.NoError(t, err)

	owed, err := stored.LogsOwed(t.Context())

	require.NoError(t, err)
	require.Len(t, owed, more+1)
}
