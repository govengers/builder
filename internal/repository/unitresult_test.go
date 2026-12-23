package repository_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
	"github.com/govengers/builder/internal/testapplication"
)

// replayAge is the tests' ANSWER_MAXIMUM_AGE_HOURS (B74's default, a week).
const replayAge = 168 * time.Hour

// resultStore is a result store on a test's own database with projects to store under.
type resultStore struct {
	t       *testing.T
	results *repository.UnitResultRepository
	pool    *pgxpool.Pool
	project func(name string) uuid.UUID
}

func newResultStore(t *testing.T) *resultStore {
	t.Helper()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	results, err := repository.NewUnitResultRepository(&repository.UnitResultRepositoryOptions{Pool: pool})
	require.NoError(t, err)
	ctx := asAdmin(t, repositories.Keys)
	return &resultStore{t: t, results: results, pool: pool, project: func(name string) uuid.UUID {
		created, err := repositories.Projects.Create(ctx, model.NewProject{Name: name, Image: "sandbox:1", Recipes: []model.Recipe{checkRecipe()}})
		require.NoError(t, err)
		return created.ID
	}}
}

// key is a unit key named by text.
func key(text string) model.UnitKey { return sha256.Sum256([]byte(text)) }

// execution is a complete execution of the unit "example.com/shop/cart" in a run of project with
// that trust and outcome, its result under full and its set under static.
func execution(project uuid.UUID, static, full model.UnitKey, trust model.Trust, outcome model.Verdict) model.UnitExecution {
	run := uuid.New()
	unit := "example.com/shop/cart"
	return model.UnitExecution{
		Complete: true,
		Result: model.UnitResult{
			Project: project, FullKey: full, Trust: trust, Outcome: outcome, Run: run, Unit: unit, Attempt: 1, Assignment: uuid.New(),
			Duration: 1500 * time.Millisecond, Tests: []model.UnitTest{{Name: "TestCart", Outcome: "pass", Duration: time.Second}},
		},
		Set: model.InputSet{Project: project, StaticKey: static, Paths: []string{"testdata/cart.json"}, Environment: []string{"TZ"}, Run: run, Unit: unit, Attempt: 1},
	}
}

func (s *resultStore) store(execution model.UnitExecution) {
	s.t.Helper()
	stored, err := s.results.Store(s.t.Context(), execution)
	require.NoError(s.t, err)
	require.True(s.t, stored)
}

func (s *resultStore) replay(project uuid.UUID, full model.UnitKey, trust model.Trust) *model.UnitResult {
	s.t.Helper()
	result, err := s.results.Replay(s.t.Context(), project, full, trust, replayAge)
	if err != nil {
		require.ErrorIs(s.t, err, model.ErrNotFound)
		return nil
	}
	return result
}

// A complete execution stores its result and its set together: the set gives the static key's
// next full key, the result replays with its tests, and the set it names is the execution's.
func TestACompleteExecutionStoresItsResultAndItsSet(t *testing.T) {
	t.Parallel()
	store := newResultStore(t)
	project := store.project("shop")
	executed := execution(project, key("static"), key("full"), model.TrustClean, model.VerdictGreen)

	store.store(executed)

	set, err := store.results.NewestInputSet(t.Context(), project, key("static"))
	require.NoError(t, err)
	require.Equal(t, []string{"testdata/cart.json"}, set.Paths)
	require.Equal(t, []string{"TZ"}, set.Environment)
	replayed := store.replay(project, key("full"), model.TrustClean)
	require.NotNil(t, replayed)
	require.Equal(t, model.VerdictGreen, replayed.Outcome)
	require.Equal(t, executed.Result.Run, replayed.Run)
	require.Equal(t, executed.Result.Assignment, replayed.Assignment)
	require.Equal(t, 1500*time.Millisecond, replayed.Duration)
	require.Equal(t, executed.Result.Tests, replayed.Tests)
	require.Equal(t, set.ID, replayed.InputSet)
	require.WithinDuration(t, time.Now(), replayed.JudgedAt, time.Minute, "the database's clock at the write")
}

// An incomplete execution (a panic, a timeout, an exit without the framework's end) stores
// nothing: no result, and the stored set stays the newest, never replaced by a partial one.
func TestAnIncompleteExecutionStoresNothing(t *testing.T) {
	t.Parallel()
	store := newResultStore(t)
	project := store.project("shop")
	complete := execution(project, key("static"), key("full"), model.TrustClean, model.VerdictGreen)
	store.store(complete)
	partial := execution(project, key("static"), key("other"), model.TrustClean, model.VerdictRed)
	partial.Complete = false
	partial.Set.Paths = nil

	stored, err := store.results.Store(t.Context(), partial)

	require.NoError(t, err)
	require.False(t, stored)
	set, err := store.results.NewestInputSet(t.Context(), project, key("static"))
	require.NoError(t, err)
	require.Equal(t, complete.Set.Run, set.Run, "the complete set stands")
	require.Nil(t, store.replay(project, key("other"), model.TrustClean))
	_, err = store.results.InputSetOf(t.Context(), project, partial.Set.Run, partial.Set.Unit, 1)
	require.ErrorIs(t, err, model.ErrNotFound, "the partial execution has no set an attached unit could take")
}

// The newest write of a full key stands: a red after a green replays red (B122).
func TestTheNewestWriteOfAKeyStands(t *testing.T) {
	t.Parallel()
	store := newResultStore(t)
	project := store.project("shop")
	store.store(execution(project, key("static"), key("full"), model.TrustSnapshot, model.VerdictGreen))
	green := store.replay(project, key("full"), model.TrustSnapshot)
	red := execution(project, key("static"), key("full"), model.TrustSnapshot, model.VerdictRed)
	red.Result.Tests = []model.UnitTest{{Name: "TestCart", Outcome: "fail", Duration: 2 * time.Second}}

	store.store(red)

	replayed := store.replay(project, key("full"), model.TrustSnapshot)
	require.Equal(t, model.VerdictRed, replayed.Outcome)
	require.Equal(t, red.Result.Run, replayed.Run)
	require.Equal(t, red.Result.Tests, replayed.Tests)
	require.True(t, replayed.JudgedAt.After(green.JudgedAt), "the age runs from the newest judgement")
	redSet, err := store.results.InputSetOf(t.Context(), project, red.Set.Run, red.Set.Unit, 1)
	require.NoError(t, err)
	require.Equal(t, redSet.ID, replayed.InputSet, "the row names the set its new key came from")
}

// A write of an older execution again (a retry after a commit without an answer, B81) after a newer
// execution's write of the same key never takes the row back: the newer red stands (B122).
func TestARetriedOlderWriteLeavesTheNewerRow(t *testing.T) {
	t.Parallel()
	store := newResultStore(t)
	project := store.project("shop")
	older := execution(project, key("static"), key("full"), model.TrustClean, model.VerdictGreen)
	store.store(older)
	newer := execution(project, key("static"), key("full"), model.TrustClean, model.VerdictRed)
	store.store(newer)

	store.store(older)

	replayed := store.replay(project, key("full"), model.TrustClean)
	require.Equal(t, model.VerdictRed, replayed.Outcome)
	require.Equal(t, newer.Result.Run, replayed.Run)
}

// The same execution stored twice at once: the second waits for the first, finds its set and
// answers stored, never a failure for a result that is stored.
func TestTheSameExecutionStoredTwiceAtOnceIsStored(t *testing.T) {
	t.Parallel()
	store := newResultStore(t)
	project := store.project("shop")
	executed := execution(project, key("static"), key("full"), model.TrustClean, model.VerdictGreen)
	first, err := store.pool.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = first.Rollback(context.WithoutCancel(t.Context())) }()
	var setID uuid.UUID
	require.NoError(t, first.QueryRow(t.Context(), `
		INSERT INTO unit_input_sets (project_id, static_key, paths, environment, run_id, unit, attempt)
		VALUES ($1, $2, '{}', '{}', $3, $4, 1) RETURNING id`, project, executed.Set.StaticKey[:], executed.Set.Run, executed.Set.Unit).Scan(&setID))
	_, err = first.Exec(t.Context(), `
		INSERT INTO unit_results (project_id, full_key, trust, outcome, run_id, unit, attempt, assignment_id, duration_milliseconds, tests, tests_omitted, input_set_id, judged_at)
		VALUES ($1, $2, 'clean', 'green', $3, $4, 1, $5, 1500, '[]', 0, $6, clock_timestamp())`,
		project, executed.Result.FullKey[:], executed.Result.Run, executed.Result.Unit, executed.Result.Assignment, setID)
	require.NoError(t, err)
	second := make(chan error, 1)
	go func() {
		stored, err := store.results.Store(t.Context(), executed)
		if err == nil && !stored {
			err = fmt.Errorf("not stored")
		}
		second <- err
	}()
	require.Eventually(t, func() bool { // the second waits on the first's set
		var waiting int
		require.NoError(t, store.pool.QueryRow(t.Context(), "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'").Scan(&waiting))
		return waiting > 0
	}, 10*time.Second, 10*time.Millisecond)

	require.NoError(t, first.Commit(t.Context()))

	require.NoError(t, <-second)
	replayed := store.replay(project, key("full"), model.TrustClean)
	require.Equal(t, setID, replayed.InputSet)
}

// A clean run replays only what clean runs wrote; a snapshot run replays both (B122, B115).
func TestACleanRunReplaysOnlyCleanResults(t *testing.T) {
	t.Parallel()
	store := newResultStore(t)
	project := store.project("shop")

	store.store(execution(project, key("static"), key("full"), model.TrustSnapshot, model.VerdictGreen))

	require.Nil(t, store.replay(project, key("full"), model.TrustClean), "a snapshot run's green decides no clean run")
	require.NotNil(t, store.replay(project, key("full"), model.TrustSnapshot))

	store.store(execution(project, key("static"), key("clean only"), model.TrustClean, model.VerdictGreen))
	require.NotNil(t, store.replay(project, key("clean only"), model.TrustSnapshot), "a snapshot run replays a clean row too")
}

// A snapshot run's write after a clean green leaves the clean run's replay as it was: the clean row
// is its own (Working defaults of M4).
func TestASnapshotWriteLeavesTheCleanReplay(t *testing.T) {
	t.Parallel()
	for _, outcome := range []model.Verdict{model.VerdictGreen, model.VerdictRed} {
		t.Run(string(outcome), func(t *testing.T) {
			t.Parallel()
			store := newResultStore(t)
			project := store.project("shop")
			clean := execution(project, key("static"), key("full"), model.TrustClean, model.VerdictGreen)
			store.store(clean)

			store.store(execution(project, key("static"), key("full"), model.TrustSnapshot, outcome))

			replayed := store.replay(project, key("full"), model.TrustClean)
			require.Equal(t, model.VerdictGreen, replayed.Outcome)
			require.Equal(t, clean.Result.Run, replayed.Run)
		})
	}
}

// A snapshot run's red after a clean green is what snapshot runs replay, and clean runs do not see
// it: they replay their own green.
func TestASnapshotRedAfterACleanGreenIsSeenBySnapshotRunsOnly(t *testing.T) {
	t.Parallel()
	store := newResultStore(t)
	project := store.project("shop")
	store.store(execution(project, key("static"), key("full"), model.TrustClean, model.VerdictGreen))
	red := execution(project, key("static"), key("full"), model.TrustSnapshot, model.VerdictRed)

	store.store(red)

	snapshot := store.replay(project, key("full"), model.TrustSnapshot)
	require.Equal(t, model.VerdictRed, snapshot.Outcome, "the newer of both: a red after a green is never hidden")
	require.Equal(t, red.Result.Run, snapshot.Run)
	require.Equal(t, model.VerdictGreen, store.replay(project, key("full"), model.TrustClean).Outcome)
}

// Two rows of one key judged at the same instant: a snapshot run replays the red, never a green a
// tie would pick.
func TestATieNeverHidesARed(t *testing.T) {
	t.Parallel()
	store := newResultStore(t)
	project := store.project("shop")
	store.store(execution(project, key("static"), key("full"), model.TrustClean, model.VerdictGreen))
	store.store(execution(project, key("static"), key("full"), model.TrustSnapshot, model.VerdictRed))
	_, err := store.pool.Exec(t.Context(), "UPDATE unit_results SET judged_at = date_trunc('second', clock_timestamp()) WHERE project_id = $1", project)
	require.NoError(t, err)

	require.Equal(t, model.VerdictRed, store.replay(project, key("full"), model.TrustSnapshot).Outcome)
}

// Two rows of one key and outcome judged at the same instant: a snapshot run replays the clean one.
func TestATieOfEqualOutcomesReplaysTheCleanRow(t *testing.T) {
	t.Parallel()
	store := newResultStore(t)
	project := store.project("shop")
	clean := execution(project, key("static"), key("full"), model.TrustClean, model.VerdictGreen)
	store.store(clean)
	store.store(execution(project, key("static"), key("full"), model.TrustSnapshot, model.VerdictGreen))
	_, err := store.pool.Exec(t.Context(), "UPDATE unit_results SET judged_at = date_trunc('second', clock_timestamp()) WHERE project_id = $1", project)
	require.NoError(t, err)

	require.Equal(t, clean.Result.Run, store.replay(project, key("full"), model.TrustSnapshot).Run)
}

// Two projects whose units have the same static and full keys share nothing: no set, no result
// (Working defaults of M4).
func TestTwoProjectsShareNoSetAndNoResult(t *testing.T) {
	t.Parallel()
	store := newResultStore(t)
	shop, fork := store.project("shop"), store.project("fork")
	store.store(execution(shop, key("static"), key("full"), model.TrustClean, model.VerdictGreen))

	_, err := store.results.NewestInputSet(t.Context(), fork, key("static"))
	require.ErrorIs(t, err, model.ErrNotFound)
	require.Nil(t, store.replay(fork, key("full"), model.TrustSnapshot))

	forked := execution(fork, key("static"), key("full"), model.TrustClean, model.VerdictRed)
	forked.Set.Paths = []string{"fork-only.txt"}
	store.store(forked)
	set, err := store.results.NewestInputSet(t.Context(), shop, key("static"))
	require.NoError(t, err)
	require.Equal(t, []string{"testdata/cart.json"}, set.Paths, "the other project's set changed nothing")
	require.Equal(t, model.VerdictGreen, store.replay(shop, key("full"), model.TrustClean).Outcome)
}

// The newest stored set of a static key gives its full key; an older one stays for the results
// that name it.
func TestTheNewestSetOfAStaticKeyIsRead(t *testing.T) {
	t.Parallel()
	store := newResultStore(t)
	project := store.project("shop")
	older := execution(project, key("static"), key("first"), model.TrustClean, model.VerdictGreen)
	store.store(older)
	newer := execution(project, key("static"), key("second"), model.TrustClean, model.VerdictGreen)
	newer.Set.Paths = []string{"testdata/cart.json", "testdata/prices.json"}

	store.store(newer)

	set, err := store.results.NewestInputSet(t.Context(), project, key("static"))
	require.NoError(t, err)
	require.Equal(t, newer.Set.Run, set.Run)
	first := store.replay(project, key("first"), model.TrustClean)
	olderSet, err := store.results.InputSetOf(t.Context(), project, older.Set.Run, older.Set.Unit, 1)
	require.NoError(t, err)
	require.Equal(t, olderSet.ID, first.InputSet, "the older result names the set its key was computed from")
	_, err = store.results.NewestInputSet(t.Context(), project, key("unknown"))
	require.ErrorIs(t, err, model.ErrNotFound, "a static key without a set has no full key")
}

// An attached unit is answered from its source (B126): the source's stored set, from which its key
// is computed again, and the row under that key.
func TestAnAttachedUnitFindsItsSourcesSetAndRow(t *testing.T) {
	t.Parallel()
	store := newResultStore(t)
	project := store.project("shop")
	source := execution(project, key("static"), key("full"), model.TrustSnapshot, model.VerdictGreen)
	store.store(source)

	retry := source
	retry.Result.Attempt, retry.Set.Attempt, retry.Result.FullKey = 2, 2, key("retry")
	retry.Set.Paths = []string{"testdata/retry.json"}
	store.store(retry)

	set, err := store.results.InputSetOf(t.Context(), project, source.Result.Run, source.Result.Unit, source.Result.Attempt)
	require.NoError(t, err)
	require.Equal(t, source.Set.Paths, set.Paths)
	retried, err := store.results.InputSetOf(t.Context(), project, source.Result.Run, source.Result.Unit, 2)
	require.NoError(t, err)
	require.Equal(t, []string{"testdata/retry.json"}, retried.Paths, "each attempt its own set")
	replayed := store.replay(project, key("full"), model.TrustSnapshot)
	require.Equal(t, source.Result.Run, replayed.Run)
	require.Equal(t, set.ID, replayed.InputSet)
}

// A result is replayed only within ANSWER_MAXIMUM_AGE_HOURS of its judgement by the database's
// clock (B122, B74).
func TestAnOldResultIsNotReplayed(t *testing.T) {
	t.Parallel()
	store := newResultStore(t)
	project := store.project("shop")
	store.store(execution(project, key("static"), key("full"), model.TrustClean, model.VerdictGreen))
	_, err := store.pool.Exec(t.Context(), "UPDATE unit_results SET judged_at = clock_timestamp() - interval '169 hours' WHERE project_id = $1", project)
	require.NoError(t, err)

	require.Nil(t, store.replay(project, key("full"), model.TrustClean))
	result, err := store.results.Replay(t.Context(), project, key("full"), model.TrustClean, 170*time.Hour)
	require.NoError(t, err)
	require.Equal(t, model.VerdictGreen, result.Outcome, "within a longer age it is")
}

// The store holds green and red only, under a trust of the two, and a set of the result's own
// execution; the same execution stored again (a retried write) keeps one set.
func TestTheStoreRefusesWhatItNeverHolds(t *testing.T) {
	t.Parallel()
	store := newResultStore(t)
	project := store.project("shop")
	other := store.project("other")
	for name, change := range map[string]func(*model.UnitExecution){
		"errored":         func(execution *model.UnitExecution) { execution.Result.Outcome = model.VerdictErrored },
		"no trust":        func(execution *model.UnitExecution) { execution.Result.Trust = "" },
		"another run":     func(execution *model.UnitExecution) { execution.Set.Run = uuid.New() },
		"another project": func(execution *model.UnitExecution) { execution.Set.Project = other },
		"another unit":    func(execution *model.UnitExecution) { execution.Set.Unit = "example.com/shop/other" },
		"another attempt": func(execution *model.UnitExecution) { execution.Set.Attempt = 2 },
		"a zero full key": func(execution *model.UnitExecution) { execution.Result.FullKey = model.UnitKey{} },
		"a zero static":   func(execution *model.UnitExecution) { execution.Set.StaticKey = model.UnitKey{} },
	} {
		refused := execution(project, key("static"), key(name), model.TrustClean, model.VerdictGreen)
		change(&refused)
		stored, err := store.results.Store(t.Context(), refused)
		require.ErrorIs(t, err, model.ErrInvalid, name)
		require.False(t, stored, name)
	}

	var sets int
	require.NoError(t, store.pool.QueryRow(t.Context(), "SELECT count(*) FROM unit_input_sets").Scan(&sets))
	require.Zero(t, sets, "no refused execution left a set")
	for _, trust := range []model.Trust{"", "Clean", "trusted"} {
		_, err := store.results.Replay(t.Context(), project, key("full"), trust, replayAge)
		require.ErrorIs(t, err, model.ErrInvalid, "the trust %q", trust)
	}
	_, err := store.results.Replay(t.Context(), project, model.UnitKey{}, model.TrustSnapshot, replayAge)
	require.ErrorIs(t, err, model.ErrInvalid, "a zero key")

	retried := execution(project, key("static"), key("full"), model.TrustClean, model.VerdictGreen)
	store.store(retried)
	store.store(retried)
	require.NoError(t, store.pool.QueryRow(t.Context(), "SELECT count(*) FROM unit_input_sets WHERE project_id = $1", project).Scan(&sets))
	require.Equal(t, 1, sets)
}

// The set is written in the result's transaction: a result the database refuses leaves no set.
func TestASetIsStoredOnlyWithItsResult(t *testing.T) {
	t.Parallel()
	store := newResultStore(t)
	project := store.project("shop")
	refused := execution(project, key("static"), key("full"), model.TrustClean, model.VerdictGreen)
	refused.Result.Duration = -time.Second // the row's check refuses it, after the set's insert

	_, err := store.results.Store(t.Context(), refused)

	require.ErrorIs(t, err, model.ErrInvalid)
	_, err = store.results.NewestInputSet(t.Context(), project, key("static"))
	require.ErrorIs(t, err, model.ErrNotFound)
}

// Tests past the bound are optional detail (B123): the result is stored with the failed tests
// first and as many others as fit, and says how many it left out.
func TestTestsPastTheBoundAreSummarised(t *testing.T) {
	t.Parallel()
	store := newResultStore(t)
	project := store.project("shop")
	executed := execution(project, key("static"), key("full"), model.TrustClean, model.VerdictRed)
	executed.Result.Tests = nil
	for index := range 20000 {
		executed.Result.Tests = append(executed.Result.Tests, model.UnitTest{Name: fmt.Sprintf("TestTable/case-with-a-long-enough-name-%05d", index), Outcome: "pass", Duration: time.Millisecond})
	}
	executed.Result.Tests[19999].Outcome = "fail"

	store.store(executed)

	replayed := store.replay(project, key("full"), model.TrustClean)
	require.Positive(t, replayed.TestsOmitted)
	require.Equal(t, 20000, len(replayed.Tests)+replayed.TestsOmitted)
	require.Equal(t, "fail", replayed.Tests[0].Outcome, "the failed test is kept first")
	kept, err := json.Marshal(replayed.Tests)
	require.NoError(t, err)
	require.LessOrEqual(t, len(kept), 1<<20, "the kept tests fit 1 MiB as the store encodes them")
	// the failed test first, then the others in order: the next one would not have fit
	withNext, err := json.Marshal(append(slices.Clone(replayed.Tests), executed.Result.Tests[len(replayed.Tests)-1]))
	require.NoError(t, err)
	require.Greater(t, len(withNext), 1<<20, "the largest prefix that fits is kept")
}

// An input set as large as B123's 1 MiB input log can name is stored.
func TestAnInputSetAsLargeAsTheLogAllowsIsStored(t *testing.T) {
	t.Parallel()
	store := newResultStore(t)
	project := store.project("shop")
	executed := execution(project, key("static"), key("full"), model.TrustClean, model.VerdictGreen)
	executed.Set.Paths = make([]string, 150000) // "open a\n" is 7 bytes: a megabyte holds about 150 000 of them
	for index := range executed.Set.Paths {
		executed.Set.Paths[index] = fmt.Sprint(index)
	}

	store.store(executed)

	set, err := store.results.NewestInputSet(t.Context(), project, key("static"))
	require.NoError(t, err)
	require.Len(t, set.Paths, 150000)
}

// The store's lookups read their indexes, never a scan, at a size where a scan would be chosen if
// they could not: many projects, static keys and results, analyzed.
func TestTheResultStoresLookupsAreReadThroughTheirIndexes(t *testing.T) {
	t.Parallel()
	store := newResultStore(t)
	project := store.project("shop")
	executed := execution(project, key("static"), key("full"), model.TrustClean, model.VerdictGreen)
	store.store(executed)
	_, err := store.pool.Exec(t.Context(), `
		INSERT INTO unit_input_sets (project_id, static_key, paths, environment, run_id, unit, attempt, stored_at)
		SELECT $1, sha256(convert_to((g % 3000)::text, 'UTF8')), '{}', '{}', gen_random_uuid(), 'example.com/u' || g, 1 + g % 3,
		       clock_timestamp() - make_interval(secs => g)
		FROM generate_series(1, 30000) AS g`, project)
	require.NoError(t, err)
	set, err := store.results.NewestInputSet(t.Context(), project, key("static"))
	require.NoError(t, err)
	_, err = store.pool.Exec(t.Context(), `
		INSERT INTO unit_results (project_id, full_key, trust, outcome, run_id, unit, attempt, assignment_id, duration_milliseconds, tests, tests_omitted, input_set_id, judged_at)
		SELECT $1, sha256(convert_to('row' || g, 'UTF8')), CASE WHEN g % 2 = 0 THEN 'clean' ELSE 'snapshot' END, 'green', gen_random_uuid(),
		       'example.com/u', 1, gen_random_uuid(), 10, '[]', 0, $2, clock_timestamp() - make_interval(secs => g)
		FROM generate_series(1, 30000) AS g`, project, set.ID)
	require.NoError(t, err)
	_, err = store.pool.Exec(t.Context(), "ANALYZE unit_input_sets, unit_results")
	require.NoError(t, err)

	plans := &explaining{pool: store.pool, t: t}
	queries := sqlc.New(plans)
	for name, lookup := range map[string]struct {
		run   func() error
		index string
	}{
		"the replay row": {func() error {
			_, err := queries.ReplayUnitResult(t.Context(), sqlc.ReplayUnitResultParams{
				ProjectID: project, FullKey: executed.Result.FullKey[:], Trusts: []string{"clean", "snapshot"}, MaximumAgeSeconds: replayAge.Seconds(),
			})
			return err
		}, "unit_results_pkey"},
		"the newest set": {func() error {
			_, err := queries.NewestUnitInputSet(t.Context(), sqlc.NewestUnitInputSetParams{ProjectID: project, StaticKey: executed.Set.StaticKey[:]})
			return err
		}, "unit_input_sets_newest"},
		"an execution's set": {func() error {
			_, err := queries.UnitInputSetOf(t.Context(), sqlc.UnitInputSetOfParams{ProjectID: project, RunID: executed.Set.Run, Unit: executed.Set.Unit, Attempt: 1})
			return err
		}, "unit_input_sets_project_id_run_id_unit_attempt_key"},
	} {
		require.ErrorIs(t, lookup.run(), pgx.ErrNoRows, name)
		require.Contains(t, plans.plan, lookup.index, "%s:\n%s", name, plans.plan)
		require.NotContains(t, plans.plan, "Seq Scan", "%s:\n%s", name, plans.plan)
	}
}

// explaining is a database whose single-row reads answer nothing and keep their plan instead:
// the generated query's own statement and arguments, explained.
type explaining struct {
	pool *pgxpool.Pool
	t    *testing.T
	plan string
}

func (e *explaining) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, fmt.Errorf("explaining: no writes")
}

func (e *explaining) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, fmt.Errorf("explaining: single-row reads only")
}

func (e *explaining) QueryRow(_ context.Context, statement string, arguments ...any) pgx.Row {
	e.plan = explain(e.t, e.pool, "EXPLAIN "+statement, arguments...)
	return noRow{}
}

func (e *explaining) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, fmt.Errorf("explaining: no writes")
}

func (e *explaining) SendBatch(context.Context, *pgx.Batch) pgx.BatchResults { return nil }

// noRow is the row of a read that was only explained.
type noRow struct{}

func (noRow) Scan(...any) error { return pgx.ErrNoRows }

// Pruning removes the rows no run replays any more and then the sets no row names; a row within
// the age keeps its set.
func TestPruningKeepsWhatCanStillBeReplayed(t *testing.T) {
	t.Parallel()
	store := newResultStore(t)
	project := store.project("shop")
	old := execution(project, key("static old"), key("old"), model.TrustClean, model.VerdictGreen)
	young := execution(project, key("static young"), key("young"), model.TrustClean, model.VerdictGreen)
	store.store(old)
	store.store(young)
	for _, statement := range []string{
		"UPDATE unit_results SET judged_at = clock_timestamp() - interval '169 hours' WHERE run_id = $1",
		"UPDATE unit_input_sets SET stored_at = clock_timestamp() - interval '169 hours' WHERE run_id = $1",
	} {
		_, err := store.pool.Exec(t.Context(), statement, old.Result.Run)
		require.NoError(t, err)
	}

	removed, err := store.results.Prune(t.Context(), replayAge)
	require.NoError(t, err)
	require.Equal(t, int64(2), removed, "the old row and its set")
	_, err = store.results.NewestInputSet(t.Context(), project, key("static old"))
	require.ErrorIs(t, err, model.ErrNotFound)
	require.NotNil(t, store.replay(project, key("young"), model.TrustClean))
}
