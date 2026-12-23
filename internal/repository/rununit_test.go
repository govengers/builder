package repository_test

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"slices"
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
		page, err := stored.Queued(t.Context(), after, 1)
		require.NoError(t, err)
		if len(page) == 0 {
			break
		}
		queued = append(queued, page[0].Run.String()+" "+page[0].Unit)
		after = &page[0]
	}
	require.Len(t, queued, 3)
	require.Less(t, slices.Index(queued, first.ID.String()+" example.com/a"), slices.Index(queued, first.ID.String()+" example.com/b"))

	cancelled, err := stored.CancelQueued(t.Context(), first.ID)
	require.NoError(t, err)
	require.Equal(t, 2, cancelled, "the decided unit stays")
	page, err := stored.Queued(t.Context(), nil, 10)
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.Equal(t, second.ID, page[0].Run)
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
