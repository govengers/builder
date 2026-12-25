package repository_test

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/livewire"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/units"
)

func unitRepository(t *testing.T, pool *pgxpool.Pool) *repository.RunUnitRepository {
	t.Helper()
	stored, err := repository.NewRunUnitRepository(&repository.RunUnitRepositoryOptions{Pool: pool})
	require.NoError(t, err)
	return stored
}

// Unit attempts are written waiting or decided with all of a decision, at the database's time,
// and read back as they were; a second writing of one writes none of its batch.
func TestUnitAttemptsAreWrittenWaitingOrDecided(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	stored, run := unitRepository(t, pool), queuedRun(t, repositories)
	waiting := model.NewRunUnit(*run, "example.com/a", "a")
	waiting.Binary = &model.UnitBinary{Index: 3, SHA256: [32]byte{1}}
	duration := 1500 * time.Millisecond
	replayed, err := model.NewRunUnit(*run, "example.com/b", "b").Decided(model.UnitDecision{
		Outcome: model.VerdictGreen, Source: model.UnitReplayed, Notice: model.UnitFlaky,
		Replayed: &model.ReplayedUnit{Run: uuid.New(), Unit: "example.com/b", Attempt: 2},
		FullKey:  model.UnitKey{7}, Duration: &duration, Log: "log", Summary: "passed",
		Tests: &model.RunUnitTests{Tests: []units.TestResult{{Name: "Test\x00", Result: "PASS", Elapsed: time.Second}}, Passed: 1},
	})
	require.NoError(t, err)
	// what the build cannot name is stored under its quoted form
	unnamed := model.NewRunUnit(*run, "example.com/c", "c\x00")
	broken := model.NewRunUnit(*run, "example.com/\xff", "d")

	require.NoError(t, stored.Insert(t.Context(), []model.RunUnit{waiting, replayed, unnamed, broken}))

	attempts, err := stored.OfRun(t.Context(), run.ID)
	require.NoError(t, err)
	require.Len(t, attempts, 4)
	byUnit := map[string]model.RunUnit{}
	for _, attempt := range attempts {
		byUnit[attempt.Unit] = attempt
	}
	read := byUnit[waiting.Unit]
	require.NotNil(t, read.QueuedAt)
	require.WithinDuration(t, time.Now(), *read.QueuedAt, time.Minute)
	waiting.QueuedAt = read.QueuedAt
	require.Equal(t, waiting, read)
	read = byUnit[replayed.Unit]
	require.Nil(t, read.QueuedAt)
	require.NotNil(t, read.DecidedAt)
	replayed.DecidedAt = read.DecidedAt
	require.Equal(t, replayed, read)
	require.Equal(t, model.UnitDecided, byUnit[unnamed.Unit].State)
	require.Contains(t, byUnit, broken.Unit)

	err = stored.Insert(t.Context(), []model.RunUnit{model.NewRunUnit(*run, "example.com/e", "e"), waiting})
	require.ErrorIs(t, err, model.ErrConflict)
	attempts, err = stored.OfRun(t.Context(), run.ID)
	require.NoError(t, err)
	require.Len(t, attempts, 4)

	long := model.NewRunUnit(*run, "example.com/f", "f")
	long.Unit = strings.Repeat("a", 2049)
	require.ErrorIs(t, stored.Insert(t.Context(), []model.RunUnit{long}), model.ErrInvalid)

	// a name at its bound that compresses badly still fits its index entries
	random := make([]byte, 1024)
	_, _ = rand.Read(random)
	require.NoError(t, stored.Insert(t.Context(), []model.RunUnit{model.NewRunUnit(*run, hex.EncodeToString(random), "g")}))
}

// A unit is held under an assignment, found by it, waits again when its agent is lost and is
// finished once: a move that lost the race to it writes nothing.
func TestAUnitAttemptMovesOnlyFromWhatItWasSeenAs(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	stored := unitRepository(t, pool)
	run := assigned(t, repositories, agentKey(t, repositories), uuid.New())
	// an M3 run's assignment has the run's id: a real row for the unit to point at
	assignment, unit := run.ID, "example.com/a"
	require.NoError(t, stored.Insert(t.Context(), []model.RunUnit{model.NewRunUnit(*run, unit, "a")}))
	move := func(change func(model.RunUnit) (model.RunUnit, error)) (*model.RunUnit, error) {
		return stored.Move(t.Context(), run.ID, unit, 1, change)
	}
	take := func(current model.RunUnit) (model.RunUnit, error) { return current.Assigned(assignment) }

	_, err := move(take)
	require.NoError(t, err)
	held, err := stored.ByAssignment(t.Context(), assignment)
	require.NoError(t, err)
	require.Equal(t, model.UnitAssigned, held.State)
	_, err = move(func(current model.RunUnit) (model.RunUnit, error) { return current.AgentLost(assignment) })
	require.NoError(t, err)
	_, err = move(take)
	require.NoError(t, err)

	// the other decision lands between this move's read and its write
	raced := false
	_, err = move(func(current model.RunUnit) (model.RunUnit, error) {
		if !raced {
			raced = true
			_, err := move(func(other model.RunUnit) (model.RunUnit, error) {
				return other.Executed(assignment, model.UnitDecision{Outcome: model.VerdictRed, Summary: "first"})
			})
			require.NoError(t, err)
		}
		return current.Executed(assignment, model.UnitDecision{Outcome: model.VerdictGreen})
	})

	require.ErrorIs(t, err, model.ErrConflict)
	decided, err := stored.ByAssignment(t.Context(), assignment)
	require.NoError(t, err)
	require.Equal(t, model.VerdictRed, decided.Decision.Outcome)
	require.Equal(t, model.UnitExecuted, decided.Decision.Source)
	require.Equal(t, 1, decided.Requeues)
	require.NotNil(t, decided.DecidedAt)

	_, err = stored.Move(t.Context(), run.ID, "example.com/none", 1, take)
	require.ErrorIs(t, err, model.ErrNotFound)
	_, err = stored.ByAssignment(t.Context(), uuid.New())
	require.ErrorIs(t, err, model.ErrNotFound)
}

// The queue is read in pages by run and rank; a cancel takes a run's waiting units only.
func TestTheQueueOfUnitsIsReadByRunAndRankAndCancelled(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	stored := unitRepository(t, pool)
	first, second := queuedOf(t, repositories), queuedOf(t, repositories)
	ranked := func(run *model.Run, unit string, rank int) model.RunUnit {
		attempt := model.NewRunUnit(*run, unit, ".")
		attempt.Rank = rank
		return attempt
	}
	decided, err := ranked(first, "example.com/c", 2).Decided(model.UnitDecision{Outcome: model.VerdictRed, Source: model.UnitBuild})
	require.NoError(t, err)
	require.NoError(t, stored.Insert(t.Context(), []model.RunUnit{
		ranked(first, "example.com/b", 0), ranked(first, "example.com/a", 0), decided, ranked(second, "example.com/a", 0),
	}))

	var queued []string
	var after *model.RunUnit
	for {
		page, err := stored.Queued(t.Context(), first.ID, after, 1)
		require.NoError(t, err)
		if len(page) == 0 {
			break
		}
		queued = append(queued, page[0].Unit)
		after = &page[0]
	}
	require.Equal(t, []string{"example.com/a", "example.com/b"}, queued, "in the order of their ranks, the decided one not")

	cancelled, err := stored.CancelQueued(t.Context(), first.ID)
	require.NoError(t, err)
	require.Equal(t, 2, cancelled, "the decided unit stays")
	page, err := stored.Queued(t.Context(), second.ID, nil, 10)
	require.NoError(t, err)
	require.Len(t, page, 1, "another run's unit stays")
}

// A move that saw a holding does not write over a later one: the agent lost and the unit held
// again under the same assignment, between its read and its write.
func TestAMoveOfAnEarlierHoldingWritesNothing(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	stored := unitRepository(t, pool)
	run := assigned(t, repositories, agentKey(t, repositories), uuid.New())
	assignment, unit := run.ID, "example.com/a"
	require.NoError(t, stored.Insert(t.Context(), []model.RunUnit{model.NewRunUnit(*run, unit, "a")}))
	move := func(change func(model.RunUnit) (model.RunUnit, error)) (*model.RunUnit, error) {
		return stored.Move(t.Context(), run.ID, unit, 1, change)
	}
	take := func(current model.RunUnit) (model.RunUnit, error) { return current.Assigned(assignment) }
	lose := func(current model.RunUnit) (model.RunUnit, error) { return current.AgentLost(assignment) }
	_, err := move(take)
	require.NoError(t, err)

	raced := false
	_, err = move(func(current model.RunUnit) (model.RunUnit, error) {
		if !raced {
			raced = true
			_, err := move(lose)
			require.NoError(t, err)
			_, err = move(take)
			require.NoError(t, err)
		}
		return current.AgentLost(assignment)
	})

	require.ErrorIs(t, err, model.ErrConflict)
	held, err := stored.ByAssignment(t.Context(), assignment)
	require.NoError(t, err)
	require.Equal(t, model.UnitAssigned, held.State)
	require.Equal(t, 1, held.Requeues)
}

// A unit's writes join the caller's transaction, so they commit and roll back with it.
func TestUnitAttemptsAreWrittenInTheCallersTransaction(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	stored, run := unitRepository(t, pool), queuedRun(t, repositories)
	require.NoError(t, stored.Insert(t.Context(), []model.RunUnit{model.NewRunUnit(*run, "example.com/a", "a")}))
	undone := errors.New("the caller rolls back")

	err := database.InTransaction(t.Context(), pool, func(transaction pgx.Tx) error {
		ctx := livewire.WithTransaction(t.Context(), transaction)
		require.NoError(t, stored.Insert(ctx, []model.RunUnit{model.NewRunUnit(*run, "example.com/b", "b")}))
		cancelled, err := stored.CancelQueued(ctx, run.ID)
		require.NoError(t, err)
		require.Equal(t, 2, cancelled)
		attempts, err := stored.OfRun(ctx, run.ID)
		require.NoError(t, err)
		require.Len(t, attempts, 2)
		return undone
	})

	require.ErrorIs(t, err, undone)
	attempts, err := stored.OfRun(t.Context(), run.ID)
	require.NoError(t, err)
	require.Len(t, attempts, 1)
	require.Equal(t, model.UnitQueued, attempts[0].State)
}

// A unit's history is the median of its last ten executed attempts in its project's recipe, and
// whether it is red in the newest earlier run of the run's line that executed a unit; without a
// line, or a run of it, in the newest run of the recipe (B124).
func TestAUnitsHistoryIsItsExecutedAttempts(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	stored := unitRepository(t, pool)
	line, other := strings.Repeat("1", 64), strings.Repeat("2", 64)
	runOf := func(recipe, line string) *model.Run {
		run := queuedOf(t, repositories)
		_, err := pool.Exec(t.Context(), "UPDATE runs SET recipe = $2, line = nullif($3, '') WHERE id = $1", run.ID, recipe, line)
		require.NoError(t, err)
		run.Recipe.Name, run.Line = recipe, line
		return run
	}
	decided := func(run *model.Run, unit string, attempt int, source model.UnitSource, outcome model.Verdict, duration time.Duration) {
		written := model.NewRunUnit(*run, unit, ".")
		written.Attempt, written.State = attempt, model.UnitDecided // as an attempt that was held ends
		written.Decision = &model.UnitDecision{Outcome: outcome, Source: source, Duration: &duration}
		if source == model.UnitReplayed {
			written.Decision.Replayed = &model.ReplayedUnit{Run: uuid.New(), Unit: unit, Attempt: 1}
		}
		require.NoError(t, stored.Insert(t.Context(), []model.RunUnit{written}))
	}
	failed := func(run *model.Run, unit string) bool {
		histories, err := stored.Histories(t.Context(), *run, []string{unit})
		require.NoError(t, err)
		return histories[unit].Failed
	}

	mine := runOf("check", line)
	for attempt := range 11 { // the first of the eleven is no longer among the last ten
		decided(mine, "example.com/a", attempt+1, model.UnitExecuted, model.VerdictGreen, time.Duration(attempt+1)*time.Second)
	}
	decided(mine, "example.com/b", 1, model.UnitExecuted, model.VerdictRed, 2*time.Second)
	decided(mine, "example.com/g", 1, model.UnitExecuted, model.VerdictGreen, time.Millisecond)
	decided(mine, "example.com/g", 2, model.UnitExecuted, model.VerdictGreen, 2*time.Millisecond)
	decided(mine, "example.com/c", 1, model.UnitReplayed, model.VerdictRed, 2*time.Second)
	elsewhere := runOf("check", other)
	decided(elsewhere, "example.com/e", 1, model.UnitExecuted, model.VerdictRed, 2*time.Second)
	race := runOf("race", line) // the same line, another recipe: tells nothing of check
	decided(race, "example.com/f", 1, model.UnitExecuted, model.VerdictRed, 2*time.Second)
	next := runOf("check", line)
	later := runOf("check", line) // queued after next: it tells next nothing, however far it is
	decided(later, "example.com/h", 1, model.UnitExecuted, model.VerdictRed, 2*time.Second)

	histories, err := stored.Histories(t.Context(), *next,
		[]string{"example.com/a", "example.com/b", "example.com/c", "example.com/d", "example.com/e", "example.com/f", "example.com/g", "example.com/h"})

	require.NoError(t, err)
	median, two := 6500*time.Millisecond, 2*time.Second
	require.Equal(t, model.UnitHistory{Median: &median}, histories["example.com/a"])
	require.Equal(t, model.UnitHistory{Median: &two, Failed: true}, histories["example.com/b"], "red in the line's newest run")
	require.Equal(t, model.UnitHistory{Failed: true}, histories["example.com/c"], "a replayed red is a failure, and no duration")
	require.Equal(t, model.UnitHistory{}, histories["example.com/d"])
	require.False(t, histories["example.com/e"].Failed, "a newer run of another line")
	require.False(t, histories["example.com/f"].Failed, "a newer run of the line with another recipe")
	half := 1500 * time.Microsecond
	require.Equal(t, &half, histories["example.com/g"].Median, "to the microsecond")
	require.False(t, histories["example.com/h"].Failed, "a later run")
	require.True(t, failed(runOf("check", ""), "example.com/h"), "without a line, the recipe's newest earlier run")
	require.True(t, failed(runOf("check", strings.Repeat("3", 64)), "example.com/h"), "a line's first run, too")
	require.False(t, failed(elsewhere, "example.com/h"), "never a later run's")
}

// A hand-out takes units of the oldest runs of each project, a red one as if queued the penalty
// later, never more runs than the project has slots, only of the runs named (B124, B139).
func TestAHandOutTakesTheOldestRunsARedOneLater(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	stored := unitRepository(t, pool)
	start := time.Date(2026, 12, 23, 1, 0, 0, 0, time.UTC)
	var all []uuid.UUID
	running := func(queued time.Duration, red bool) *model.Run {
		run := queuedOf(t, repositories)
		_, err := pool.Exec(t.Context(),
			"UPDATE runs SET state = 'running', started_at = $2, queued_at = $2 WHERE id = $1", run.ID, start.Add(queued))
		require.NoError(t, err)
		unit := model.NewRunUnit(*run, "example.com/a", "a")
		units := []model.RunUnit{unit}
		if red {
			failed := model.NewRunUnit(*run, "example.com/b", "b")
			failed.State, failed.Decision = model.UnitDecided, &model.UnitDecision{Outcome: model.VerdictRed, Source: model.UnitExecuted}
			units = append(units, failed)
		}
		require.NoError(t, stored.Insert(t.Context(), units))
		all = append(all, run.ID)
		return run
	}
	red := running(0, true)
	soon := running(time.Minute, false)
	late := running(3*time.Minute, false)
	quota := func(free int) map[uuid.UUID]int { return map[uuid.UUID]int{red.ProjectID: free} }
	handed := func(runs []uuid.UUID, free int) []uuid.UUID {
		found, err := stored.ToHandOut(t.Context(), runs, quota(free), 2*time.Minute)
		require.NoError(t, err)
		return found
	}

	require.Equal(t, []uuid.UUID{soon.ID, red.ID, late.ID}, handed(all, 5),
		"a run queued within the penalty goes first, one queued after it does not")
	require.Equal(t, []uuid.UUID{soon.ID}, handed(all, 1), "no more runs than slots")
	require.Equal(t, []uuid.UUID{red.ID}, handed([]uuid.UUID{red.ID, late.ID}, 1), "a steady stream of younger runs passes it no longer")
	require.Equal(t, []uuid.UUID{late.ID}, handed([]uuid.UUID{late.ID}, 5), "only the runs named")
	require.Equal(t, []uuid.UUID{red.ID}, handed([]uuid.UUID{red.ID}, 5), "a red run alone is not passed over")

	waiting, err := stored.Waiting(t.Context(), []uuid.UUID{red.ID, late.ID})
	require.NoError(t, err)
	require.Len(t, waiting, 1)
	require.Equal(t, 2, waiting[0].Units)
	require.WithinDuration(t, start, waiting[0].Since, 0, "as old as the oldest")
	require.False(t, waiting[0].First)

	_, err = pool.Exec(t.Context(), "UPDATE runs SET first_in_project = true WHERE id = $1", late.ID)
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{late.ID, soon.ID, red.ID}, handed(all, 5), "a first run as if queued model.FirstLead earlier (B174)")
	waiting, err = stored.Waiting(t.Context(), []uuid.UUID{red.ID, late.ID})
	require.NoError(t, err)
	require.Len(t, waiting, 2, "the units of first runs and the others apart")
	require.Equal(t, []bool{false, true}, []bool{waiting[0].First, waiting[1].First})
	require.Equal(t, []int{1, 1}, []int{waiting[0].Units, waiting[1].Units})
	require.WithinDuration(t, start, waiting[0].Since, 0)
	require.WithinDuration(t, start.Add(3*time.Minute), waiting[1].Since, 0, "each with its own age")

	_, err = pool.Exec(t.Context(), "UPDATE runs SET last_of_all = true, first_in_project = false WHERE id = $1", soon.ID)
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{late.ID, red.ID, soon.ID}, handed(all, 5), "a run that goes last behind all others (B174)")
	require.Equal(t, []uuid.UUID{late.ID, red.ID}, handed(all, 2), "and only into a slot they leave")
	waiting, err = stored.Waiting(t.Context(), []uuid.UUID{soon.ID, late.ID})
	require.NoError(t, err)
	require.ElementsMatch(t, []bool{false, true}, []bool{waiting[0].Last, waiting[1].Last}, "its units wait apart")
}
