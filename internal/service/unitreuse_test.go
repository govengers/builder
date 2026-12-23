package service_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/units"
)

// fileTree is a tree of files by path and content, its ids and root those of the content.
type fileTree map[string]string

func gitID(content string) string {
	sum := sha256.Sum256([]byte(content))
	return hex.EncodeToString(sum[:20])
}

func (f fileTree) Root() string {
	var all strings.Builder
	for _, name := range slices.Sorted(maps.Keys(f)) {
		all.WriteString(name + "\x00" + gitID(f[name]) + "\x00")
	}
	return gitID(all.String())
}

func (f fileTree) Entries(_ context.Context, visit func(units.Entry) error) error {
	seen := map[string]bool{}
	for _, name := range slices.Sorted(maps.Keys(f)) {
		parts := strings.Split(name, "/")
		for depth := 1; depth < len(parts); depth++ {
			directory := strings.Join(parts[:depth], "/")
			if seen[directory] {
				continue
			}
			seen[directory] = true
			var below strings.Builder
			for _, other := range slices.Sorted(maps.Keys(f)) {
				if strings.HasPrefix(other, directory+"/") {
					below.WriteString(other + gitID(f[other]))
				}
			}
			if err := visit(units.Entry{Path: directory, Mode: units.ModeDirectory, ID: gitID(below.String())}); err != nil {
				return err
			}
		}
		if err := visit(units.Entry{Path: name, Mode: units.ModeFile, ID: gitID(f[name])}); err != nil {
			return err
		}
	}
	return nil
}

func (f fileTree) Blobs(_ context.Context, ids []string, _ int, visit func(string, []byte, bool) error) error {
	for _, id := range ids {
		for _, content := range f {
			if gitID(content) == id {
				if err := visit(id, []byte(content), true); err != nil {
					return err
				}
				break
			}
		}
	}
	return nil
}

// shop is a module of a root package and a package a, neither importing the other, and a data
// file in a directory that is no package.
func shop() fileTree {
	return fileTree{
		"go.mod": "module example.com/shop\n", "main.go": "package main\n", "a/a.go": "package a\n",
		"data/rates.txt": "1\n",
	}
}

// reuseRuns drives runs of one project whose trees, declarations and trust a test chooses.
type reuseRuns struct {
	t           *testing.T
	application *testapplication.Application
	runs        *repository.RunRepository
	units       *repository.RunUnitRepository
	results     *repository.UnitResultRepository
	planner     *service.UnitPlanner
	tree        fileTree
	trust       model.Trust
	commit      string
	project     uuid.UUID
	agent       uuid.UUID
	session     uuid.UUID
	metrics     *prometheus.Registry
}

func newReuseRuns(t *testing.T) *reuseRuns {
	t.Helper()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	fixture := &reuseRuns{t: t, application: application, trust: model.TrustSnapshot, session: uuid.New(), metrics: prometheus.NewRegistry()}
	var err error
	fixture.runs, err = repository.NewRunRepository(&repository.RunRepositoryOptions{Pool: application.Pool, Auditor: application.Audit})
	require.NoError(t, err)
	fixture.units, err = repository.NewRunUnitRepository(&repository.RunUnitRepositoryOptions{Pool: application.Pool})
	require.NoError(t, err)
	fixture.results, err = repository.NewUnitResultRepository(&repository.UnitResultRepositoryOptions{Pool: application.Pool})
	require.NoError(t, err)
	reuse, err := service.NewUnitReuse(&service.UnitReuseOptions{
		Results: fixture.results, Units: fixture.units, MaximumAge: time.Hour, Registerer: fixture.metrics,
		Trust: func(context.Context, uuid.UUID, string) (model.Trust, error) { return fixture.trust, nil },
	})
	require.NoError(t, err)
	fixture.planner, err = service.NewUnitPlanner(&service.UnitPlannerOptions{
		RunRepository: fixture.runs, RunUnitRepository: fixture.units, Layouts: units.NewLayouts(1), Reuse: reuse,
		Trees: func(uuid.UUID, string) units.Tree { return fixture.tree },
	})
	require.NoError(t, err)
	fixture.agent, _ = application.IssueAgentKey(t, "agent-1")
	fixture.project, fixture.commit = project(t, application)
	return fixture
}

// declaring is a units declaration with the given fields beside the fixed ones.
func declaring(fields string) string {
	return `{"kind":"go","packages":["./..."],"tags":[],"flags":[],"timeoutSeconds":60,"inputs":{},"uncached":[],` + fields + `}`
}

var reuseAll = declaring(`"reuse":["./..."]`)

// execution is how a unit of a test's run ends: its verdict and what its binary logged.
type execution struct {
	red        bool
	incomplete bool
	log        []string
}

// run queues a run of tree with declaration, builds it and ends every unit that was not replayed
// as ends says (green with an empty log by default); it answers the units by directory and the
// directories that executed.
func (fixture *reuseRuns) run(tree fileTree, declaration string, ends map[string]execution, change ...string) (map[string]model.RunUnit, []string) {
	t := fixture.t
	t.Helper()
	fixture.tree = tree
	id := requestRef(t, fixture.application, fixture.commit)
	_, err := fixture.application.Pool.Exec(t.Context(), "UPDATE runs SET command = NULL, units = $2 WHERE id = $1", id, declaration)
	require.NoError(t, err)
	for _, statement := range change {
		_, err = fixture.application.Pool.Exec(t.Context(), statement, id)
		require.NoError(t, err)
	}
	current := func() model.Run {
		run, err := fixture.runs.ByID(t.Context(), id)
		require.NoError(t, err)
		return *run
	}
	require.NoError(t, fixture.runs.InOneTransaction(t.Context(), "queueRun", func(ctx context.Context) error {
		return fixture.planner.RunQueued(ctx, current())
	}))
	build, err := fixture.planner.BuildOf(t.Context(), current())
	require.NoError(t, err)
	payload, err := json.Marshal(build)
	require.NoError(t, err)
	running, err := fixture.runs.Move(t.Context(), id, "assignRun", func(run model.Run) (model.Run, error) {
		return run.BuildAssigned(model.Take{
			Agent: fixture.agent, Session: fixture.session, Taken: time.Now(), WorkspaceCommit: fixture.commit,
			ImageDigest: "sha256:" + strings.Repeat("c", 64), ExecutionPolicy: "sha256:" + strings.Repeat("d", 64),
		}, payload)
	})
	require.NoError(t, err)
	fixture.finish(running.Assignment.ID, model.VerdictGreen, twoBinaries(t))

	var executed []string
	require.NoError(t, fixture.planner.Next(t.Context(), fixture.agent, map[uuid.UUID]bool{id: true}, map[uuid.UUID]int{fixture.project: 8},
		func(ctx context.Context, next service.NewAssignment) (model.Assignment, error) {
			encoded, err := json.Marshal(next.Payload)
			if err != nil {
				return model.Assignment{}, err
			}
			written, err := fixture.runs.CreateAssignment(ctx, model.Assignment{
				ID: uuid.New(), Run: next.Run, Kind: model.AssignmentKindUnit, Unit: next.Unit, Attempt: next.Attempt,
				Agent: fixture.agent, Session: fixture.session, Fence: 1, State: model.AssignmentStateAssigned, Payload: encoded,
			})
			if err != nil {
				return model.Assignment{}, err
			}
			return *written, nil
		}))
	for directory, unit := range fixture.unitsOf(id) {
		if unit.State != model.UnitAssigned {
			continue
		}
		executed = append(executed, directory)
		end := ends[directory]
		verdict, exit, outcome := model.VerdictGreen, 0, units.OutcomeGreen
		if end.red {
			verdict, exit, outcome = model.VerdictRed, 1, units.OutcomeRed
		}
		results, err := units.EncodeUnitRunResults(units.UnitRunResults{
			ExitStatus: exit, InputLog: []byte("# test log\n" + strings.Join(append(end.log, ""), "\n")),
			Evidence: units.Evidence{
				Outcome: outcome, Complete: !end.incomplete, Passed: 1,
				Tests: []units.TestResult{{Name: "TestRates", Result: "PASS", Elapsed: time.Second}},
			},
		})
		require.NoError(t, err)
		fixture.finish(*unit.Assignment, verdict, results)
	}
	slices.Sort(executed)
	return fixture.unitsOf(id), executed
}

func (fixture *reuseRuns) unitsOf(run uuid.UUID) map[string]model.RunUnit {
	fixture.t.Helper()
	rows, err := fixture.units.OfRun(fixture.t.Context(), run)
	require.NoError(fixture.t, err)
	found := map[string]model.RunUnit{}
	for _, unit := range rows {
		found[unit.Directory] = unit
	}
	return found
}

func (fixture *reuseRuns) finish(assignment uuid.UUID, verdict model.Verdict, results []byte) {
	fixture.t.Helper()
	exit := 0
	if verdict == model.VerdictRed {
		exit = 1
	}
	_, err := fixture.runs.MoveAssignment(fixture.t.Context(), assignment, "finishAssignment", func(current model.Assignment) (model.Assignment, error) {
		return current.FinishedOn(model.AgentVerdict{Agent: current.Agent, Fence: current.Fence, Outcome: model.Outcome{Verdict: verdict, ExitCode: &exit}})
	}, func(ctx context.Context, ended model.Assignment) error {
		return fixture.planner.Decided(ctx, ended, results)
	})
	require.NoError(fixture.t, err)
}

func TestAnUnchangedPackageTakesItsEarlierResultAndAChangedOneRuns(t *testing.T) {
	fixture := newReuseRuns(t)
	first, executed := fixture.run(shop(), reuseAll, nil)
	require.Equal(t, []string{".", "a"}, executed)

	again, executed := fixture.run(shop(), reuseAll, nil)
	assert.Empty(t, executed)
	ended, err := fixture.runs.ByID(t.Context(), again["a"].Run)
	require.NoError(t, err)
	assert.Equal(t, model.VerdictGreen, ended.Verdict)
	assert.Equal(t, "2 units green (2 reused)", ended.Summary)
	replayed := again["a"].Decision
	require.NotNil(t, replayed)
	assert.Equal(t, model.UnitReplayed, replayed.Source)
	assert.Equal(t, model.VerdictGreen, replayed.Outcome)
	require.NotNil(t, replayed.Replayed)
	assert.Equal(t, first["a"].Run, replayed.Replayed.Run)
	require.NotNil(t, replayed.Tests)
	assert.Equal(t, 1, replayed.Tests.Passed)

	changed := shop()
	changed["a/a.go"] = "package a\n\n// changed\n"
	_, executed = fixture.run(changed, reuseAll, nil)
	assert.Equal(t, []string{"a"}, executed)
}

func TestAChangeOfAFileATestReadOutsideItsPackageRunsItAgain(t *testing.T) {
	fixture := newReuseRuns(t)
	reads := map[string]execution{"a": {log: []string{"open ../data/rates.txt"}}}
	fixture.run(shop(), reuseAll, reads)

	_, executed := fixture.run(shop(), reuseAll, reads)
	require.Empty(t, executed)

	changed := shop()
	changed["data/rates.txt"] = "2\n"
	_, executed = fixture.run(changed, reuseAll, reads)
	assert.Contains(t, executed, "a")
}

// A declared input of one package keys that package alone; "*/..." is every file of the tree.
func TestAChangeOfADeclaredInputRunsThePackageAgain(t *testing.T) {
	for _, input := range []string{"data/rates.txt", "*/..."} {
		t.Run(input, func(t *testing.T) {
			fixture := newReuseRuns(t)
			declaration := `{"kind":"go","packages":["./..."],"tags":[],"flags":[],"timeoutSeconds":60,"inputs":{"./a":["` + input + `"]},"reuse":["./..."],"uncached":[]}`
			fixture.run(shop(), declaration, nil)
			_, executed := fixture.run(shop(), declaration, nil)
			require.Empty(t, executed)

			changed := shop()
			changed["data/rates.txt"] = "2\n"
			_, executed = fixture.run(changed, declaration, nil)
			assert.Contains(t, executed, "a")
		})
	}
}

func TestOnlyDeclaredPackagesAreReused(t *testing.T) {
	for name, test := range map[string]struct {
		declaration string
		executed    []string
		change      []string
	}{
		"nothing declared": {declaration: declaring(`"packages":["./..."]`), executed: []string{".", "a"}},
		"one declared":     {declaration: declaring(`"reuse":["./a"]`), executed: []string{"."}},
		"uncached wins":    {declaration: declaring(`"reuse":["./..."],"uncached":["./a"]`), executed: []string{"a"}},
		"a fresh run":      {declaration: reuseAll, executed: []string{".", "a"}, change: []string{"UPDATE runs SET fresh = true WHERE id = $1"}},
	} {
		t.Run(name, func(t *testing.T) {
			fixture := newReuseRuns(t)
			fixture.run(shop(), reuseAll, nil)
			_, executed := fixture.run(shop(), test.declaration, nil, test.change...)
			assert.Equal(t, test.executed, executed)
		})
	}
}

// A red under a key that holds a green drops it and says which run it contradicts, also a red
// that did not end whole; the next run executes the unit.
func TestARedDropsTheGreenItContradicts(t *testing.T) {
	for name, red := range map[string]execution{
		"a red that ended":   {red: true},
		"a red that did not": {red: true, incomplete: true},
	} {
		t.Run(name, func(t *testing.T) {
			fixture := newReuseRuns(t)
			first, _ := fixture.run(shop(), reuseAll, nil)
			rerun, executed := fixture.run(shop(), reuseAll, map[string]execution{"a": red}, "UPDATE runs SET fresh = true WHERE id = $1")
			require.Equal(t, []string{".", "a"}, executed)

			views, err := fixture.units.Page(t.Context(), rerun["a"].Run, 0, 10)
			require.NoError(t, err)
			require.NotNil(t, views[0].Contradicts, "the red is first")
			assert.Equal(t, first["a"].Run, *views[0].Contradicts)
			count, err := testutil.GatherAndCount(fixture.metrics, "unit_reuse_contradictions_total")
			require.NoError(t, err)
			assert.Equal(t, 1, count)

			_, executed = fixture.run(shop(), reuseAll, nil)
			assert.Equal(t, []string{"a"}, executed)
		})
	}
}

// A red of a key that held nothing contradicts nothing.
func TestARedWithoutAGreenBeforeItContradictsNothing(t *testing.T) {
	fixture := newReuseRuns(t)
	rows, _ := fixture.run(shop(), reuseAll, map[string]execution{"a": {red: true}})
	views, err := fixture.units.Page(t.Context(), rows["a"].Run, 0, 10)
	require.NoError(t, err)
	assert.Nil(t, views[0].Contradicts)
}

func TestAnIncompleteExecutionIsNotStored(t *testing.T) {
	fixture := newReuseRuns(t)
	fixture.run(shop(), reuseAll, map[string]execution{"a": {incomplete: true}})
	_, executed := fixture.run(shop(), reuseAll, nil)
	assert.Equal(t, []string{"a"}, executed)
}

// A snapshot run reuses only while a run of its recipe executed every unit within a day; else it
// executes all and is that run. A run that reused is none.
func TestWithoutAFullRunOfTheDayARunExecutesEveryUnit(t *testing.T) {
	fixture := newReuseRuns(t)
	summaryOf := func(rows map[string]model.RunUnit) string {
		ended, err := fixture.runs.ByID(t.Context(), rows["a"].Run)
		require.NoError(t, err)
		return ended.Summary
	}
	age := func(rows map[string]model.RunUnit) {
		_, err := fixture.application.Pool.Exec(t.Context(), "UPDATE runs SET created_at = created_at - interval '25 hours' WHERE id = $1", rows["a"].Run)
		require.NoError(t, err)
	}
	first, _ := fixture.run(shop(), reuseAll, nil)
	assert.Equal(t, "2 units green (full run of the day)", summaryOf(first))
	second, executed := fixture.run(shop(), reuseAll, nil)
	require.Empty(t, executed)

	age(first)
	require.Contains(t, summaryOf(second), "reused")
	third, executed := fixture.run(shop(), reuseAll, nil)
	assert.Equal(t, []string{".", "a"}, executed)
	assert.Equal(t, "2 units green (full run of the day)", summaryOf(third))
	_, executed = fixture.run(shop(), reuseAll, nil)
	assert.Empty(t, executed)

	// a run with a unit that did not end its execution is none either
	age(third)
	_, err := fixture.application.Pool.Exec(t.Context(), "UPDATE runs SET created_at = created_at - interval '25 hours' WHERE full_of_day")
	require.NoError(t, err)
	broken, _ := fixture.run(shop(), reuseAll, nil)
	_, err = fixture.application.Pool.Exec(t.Context(), "UPDATE run_units SET outcome = 'errored' WHERE run_id = $1 AND directory = 'a'", broken["a"].Run)
	require.NoError(t, err)
	_, executed = fixture.run(shop(), reuseAll, nil)
	assert.Equal(t, []string{".", "a"}, executed)
}

// A run of clean trust executes every unit, whatever is stored; a snapshot run takes a clean
// run's result.
func TestACleanRunAndOneOfUnknownTrustExecuteEveryUnit(t *testing.T) {
	fixture := newReuseRuns(t)
	fixture.run(shop(), reuseAll, nil)

	for _, trust := range []model.Trust{model.TrustClean, model.TrustClean, ""} {
		fixture.trust = trust
		_, executed := fixture.run(shop(), reuseAll, nil)
		require.Equal(t, []string{".", "a"}, executed)
	}

	fixture.trust = model.TrustSnapshot
	_, executed := fixture.run(shop(), reuseAll, nil)
	assert.Empty(t, executed)
}
