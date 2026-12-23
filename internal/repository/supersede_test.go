package repository_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/secret"
	"github.com/govengers/builder/internal/testapplication"
)

// A run queued with a line replaces the older runs of its key, project, recipe and line that
// wait for their push or a slot, and no other: not one that executes, not one of another line,
// recipe or key, not a newer one, and none when it has no line.
func TestAQueuedRunReplacesTheRunsOfItsLineThatHaveNotStarted(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	ctx := asAdmin(t, repositories.Keys)
	caller, err := actor.Caller(ctx)
	require.NoError(t, err)
	agent := agentKey(t, repositories)
	lint := checkRecipe()
	lint.Name = "lint"
	_, err = repositories.Projects.Create(ctx, model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{checkRecipe(), lint}})
	require.NoError(t, err)
	line, otherLine := strings.Repeat("a", 64), strings.Repeat("b", 64)
	requested := func(line string, recipe model.Recipe) *model.Run {
		run, err := repositories.Runs.Create(ctx, "builder", func(project model.Project) (repository.NewRunParameters, error) {
			return repository.NewRunParameters{
				Recipe: recipe, Image: project.Image, State: model.RunStateWaiting, PushTokenHash: []byte(strings.ReplaceAll(uuid.NewString(), "-", "")), RequestedBy: caller.KeyID, Line: line,
			}, nil
		})
		require.NoError(t, err)
		return run
	}
	queue := func(run *model.Run) *model.Run {
		moved, err := queueIn(ctx, repositories.Runs, run.ID, func(current model.Run) (model.Run, error) {
			return current.Queued(model.Snapshot{Commit: commitHash, Tree: commitHash})
		})
		require.NoError(t, err)
		return moved
	}

	running := queue(requested(line, checkRecipe()))
	_, err = repositories.Runs.Move(ctx, running.ID, "assign", func(current model.Run) (model.Run, error) {
		return current.Assigned(model.Take{Agent: agent, Session: uuid.New()})
	})
	require.NoError(t, err)
	queued := queue(requested(line, checkRecipe()))
	waiting := requested(line, checkRecipe())
	other, err := secret.Generate(secret.PrefixAPIKey)
	require.NoError(t, err)
	second, err := repositories.Keys.Create(ctx, model.NewAPIKey{Name: "second", Role: model.RoleAdmin}, other.Hash)
	require.NoError(t, err)
	others, err := repositories.Runs.Create(ctx, "builder", func(project model.Project) (repository.NewRunParameters, error) {
		return repository.NewRunParameters{
			Recipe: checkRecipe(), Image: project.Image, State: model.RunStateWaiting, PushTokenHash: []byte(strings.ReplaceAll(uuid.NewString(), "-", "")),
			RequestedBy: second.ID, Line: line,
		}, nil
	})
	require.NoError(t, err)
	kept := []*model.Run{
		queue(others), running, queue(requested(otherLine, checkRecipe())), queue(requested(line, lint)), queue(requested("", checkRecipe())),
	}

	newer := requested(line, checkRecipe())
	newest := requested(line, checkRecipe())
	require.Equal(t, model.RunStateWaiting, newest.State, "a request alone replaces nothing")
	stored, err := repositories.Runs.ByID(ctx, queued.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, stored.State)

	require.Equal(t, model.RunStateQueued, queue(newer).State)

	for _, run := range []*model.Run{queued, waiting} {
		stored, err := repositories.Runs.ByID(ctx, run.ID)
		require.NoError(t, err)
		require.Equal(t, model.RunStateCancelled, stored.State)
		require.Equal(t, model.SummarySuperseded(newer.ID), stored.Summary)
		require.NotNil(t, stored.CancelledAt)
	}
	for _, run := range append(kept, newest) {
		stored, err := repositories.Runs.ByID(ctx, run.ID)
		require.NoError(t, err)
		require.NotEqual(t, model.RunStateCancelled, stored.State, "run %s of recipe %s", run.ID, run.Recipe.Name)
	}
}

// A run queued after a newer one of its line is the one replaced: also one whose request had not
// committed when the newer was queued, and one that queues while the newer's queue still runs.
func TestARunQueuedAfterANewerOneOfItsLineIsReplaced(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	ctx := asAdmin(t, repositories.Keys)
	caller, err := actor.Caller(ctx)
	require.NoError(t, err)
	_, err = repositories.Projects.Create(ctx, model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{checkRecipe()}})
	require.NoError(t, err)
	line := strings.Repeat("c", 64)
	request := func(ctx context.Context) *model.Run {
		run, err := repositories.Runs.Create(ctx, "builder", func(project model.Project) (repository.NewRunParameters, error) {
			return repository.NewRunParameters{
				Recipe: checkRecipe(), Image: project.Image, State: model.RunStateWaiting, PushTokenHash: []byte(strings.ReplaceAll(uuid.NewString(), "-", "")),
				RequestedBy: caller.KeyID, Line: line,
			}, nil
		})
		require.NoError(t, err)
		return run
	}
	queue := func(ctx context.Context, run *model.Run) (*model.Run, error) {
		return queueIn(ctx, repositories.Runs, run.ID, func(current model.Run) (model.Run, error) {
			return current.Queued(model.Snapshot{Commit: commitHash, Tree: commitHash})
		})
	}
	inTransaction := func(work func(ctx context.Context)) {
		require.NoError(t, database.InTransaction(ctx, pool, func(transaction pgx.Tx) error {
			work(livewire.WithTransaction(ctx, transaction))
			return nil
		}))
	}

	// the older request commits after the newer run is queued
	var late, newer *model.Run
	inTransaction(func(held context.Context) {
		late = request(held)
		newer = request(ctx)
		queued, err := queue(ctx, newer)
		require.NoError(t, err)
		require.Equal(t, model.RunStateQueued, queued.State)
	})
	moved, err := queue(ctx, late)
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, moved.State)
	require.Equal(t, model.SummarySuperseded(newer.ID), moved.Summary)

	// the older one queues while the newer one's queue is not committed: it waits for the line
	older, newest := request(ctx), request(ctx)
	done := make(chan *model.Run, 1)
	inTransaction(func(held context.Context) {
		_, err := queue(held, newest)
		require.NoError(t, err)
		go func() {
			moved, err := queue(context.WithoutCancel(ctx), older)
			if err != nil {
				moved = &model.Run{Summary: err.Error()}
			}
			done <- moved
		}()
		require.Eventually(t, func() bool {
			var waiting int
			err := pool.QueryRow(context.WithoutCancel(ctx), "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'").Scan(&waiting)
			return err == nil && waiting > 0
		}, testapplication.AwaitDeadline, 20*time.Millisecond)
	})
	moved = <-done
	// the newer queue cancelled it while it waited, so its own move found it gone
	require.Contains(t, moved.Summary, "cancelled")
	for _, run := range []*model.Run{older, newer} {
		stored, err := repositories.Runs.ByID(ctx, run.ID)
		require.NoError(t, err)
		require.Equal(t, model.RunStateCancelled, stored.State)
	}
	stored, err := repositories.Runs.ByID(ctx, newest.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, stored.State)
}

// Every older run of the line is replaced, however many there are.
func TestAQueueReplacesMoreRunsThanOneStatementTakes(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	ctx := asAdmin(t, repositories.Keys)
	caller, err := actor.Caller(ctx)
	require.NoError(t, err)
	_, err = repositories.Projects.Create(ctx, model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{checkRecipe()}})
	require.NoError(t, err)
	line := strings.Repeat("d", 64)
	request := func() *model.Run {
		run, err := repositories.Runs.Create(ctx, "builder", func(project model.Project) (repository.NewRunParameters, error) {
			return repository.NewRunParameters{
				Recipe: checkRecipe(), Image: project.Image, State: model.RunStateWaiting, PushTokenHash: []byte(strings.ReplaceAll(uuid.NewString(), "-", "")),
				RequestedBy: caller.KeyID, Line: line,
			}, nil
		})
		require.NoError(t, err)
		return run
	}
	first := request()
	// copies of the first run, older than it, past one statement's share
	const copies = 1000
	_, err = pool.Exec(ctx, `INSERT INTO runs
		SELECT copy.* FROM runs AS source, generate_series(1, $2) AS number,
			jsonb_populate_record(source, jsonb_build_object(
				'id', '00000000-0000-7000-8000-' || lpad(number::text, 12, '0'),
				'request_id', NULL, 'push_token_hash', NULL)) AS copy
		WHERE source.id = $1`, first.ID, copies)
	require.NoError(t, err)
	newest := request()

	_, err = queueIn(ctx, repositories.Runs, newest.ID, func(current model.Run) (model.Run, error) {
		return current.Queued(model.Snapshot{Commit: commitHash, Tree: commitHash})
	})

	require.NoError(t, err)
	var replaced int
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM runs WHERE state = 'cancelled' AND line = $1", line).Scan(&replaced))
	require.Equal(t, copies+1, replaced)
}

// Two newer runs of a line queued at once, an older one queued already, do not wait for each other:
// the newer queue stands and the other one finds its run replaced.
func TestTwoNewerRunsOfALineQueuedAtOnceDoNotDeadlock(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	ctx := asAdmin(t, repositories.Keys)
	caller, err := actor.Caller(ctx)
	require.NoError(t, err)
	_, err = repositories.Projects.Create(ctx, model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{checkRecipe()}})
	require.NoError(t, err)
	request := func() *model.Run {
		run, err := repositories.Runs.Create(ctx, "builder", func(project model.Project) (repository.NewRunParameters, error) {
			return repository.NewRunParameters{
				Recipe: checkRecipe(), Image: project.Image, State: model.RunStateWaiting, PushTokenHash: []byte(strings.ReplaceAll(uuid.NewString(), "-", "")),
				RequestedBy: caller.KeyID, Line: strings.Repeat("e", 64),
			}, nil
		})
		require.NoError(t, err)
		return run
	}
	queue := func(run *model.Run) error {
		_, err := queueIn(context.WithoutCancel(ctx), repositories.Runs, run.ID, func(current model.Run) (model.Run, error) {
			return current.Queued(model.Snapshot{Commit: commitHash, Tree: commitHash})
		})
		return err
	}
	queued, older, newer := request(), request(), request()
	require.NoError(t, queue(queued))

	// the queued run's row is held, so the newer queue stops under its line's lock
	holding, err := pool.Begin(ctx)
	require.NoError(t, err)
	_, err = holding.Exec(ctx, "SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", queued.ID)
	require.NoError(t, err)
	awaitWaiting := func(sessions int) {
		require.Eventually(t, func() bool {
			var waiting int
			err := pool.QueryRow(context.WithoutCancel(ctx), "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'").Scan(&waiting)
			return err == nil && waiting >= sessions
		}, testapplication.AwaitDeadline, 20*time.Millisecond)
	}
	first, second := make(chan error, 1), make(chan error, 1)
	go func() { second <- queue(newer) }()
	awaitWaiting(1)
	go func() { first <- queue(older) }()
	awaitWaiting(2)
	require.NoError(t, holding.Rollback(ctx))

	require.NoError(t, <-second)
	require.ErrorIs(t, <-first, model.ErrConflict)
	for run, state := range map[*model.Run]model.RunState{queued: model.RunStateCancelled, older: model.RunStateCancelled, newer: model.RunStateQueued} {
		stored, err := repositories.Runs.ByID(ctx, run.ID)
		require.NoError(t, err)
		require.Equal(t, state, stored.State)
	}
}

// queueIn queues a run as its intake does, with no parts to begin.
func queueIn(ctx context.Context, runs *repository.RunRepository, id uuid.UUID, move func(model.Run) (model.Run, error)) (*model.Run, error) {
	return runs.Queue(ctx, id, repository.QueueSteps{
		Move: move, Unreadable: move,
		PartsOf: func(run model.Run) ([]model.Run, error) { return run.PartRuns(run.Commit), nil },
	})
}

// A newer run that was ever queued replaces the older one that queues late, also when it has ended
// errored meanwhile; a newer run refused at its intake replaces none.
func TestOnlyARunThatWasQueuedReplacesAnOlderOne(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	ctx := asAdmin(t, repositories.Keys)
	caller, err := actor.Caller(ctx)
	require.NoError(t, err)
	_, err = repositories.Projects.Create(ctx, model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{checkRecipe()}})
	require.NoError(t, err)
	request := func(ctx context.Context, line string) *model.Run {
		run, err := repositories.Runs.Create(ctx, "builder", func(project model.Project) (repository.NewRunParameters, error) {
			return repository.NewRunParameters{
				Recipe: checkRecipe(), Image: project.Image, State: model.RunStateWaiting, PushTokenHash: []byte(strings.ReplaceAll(uuid.NewString(), "-", "")),
				RequestedBy: caller.KeyID, Line: line,
			}, nil
		})
		require.NoError(t, err)
		return run
	}
	queued := func(current model.Run) (model.Run, error) {
		return current.Queued(model.Snapshot{Commit: commitHash, Tree: commitHash})
	}
	errored := func(current model.Run) (model.Run, error) {
		return current.Finished(model.Errored("no sandbox"))
	}
	for name, test := range map[string]struct {
		line    string
		newer   func(id uuid.UUID) error
		becomes model.RunState
	}{
		"ended errored after its queue": {
			line: strings.Repeat("1", 64), becomes: model.RunStateCancelled,
			newer: func(id uuid.UUID) error {
				if _, err := queueIn(ctx, repositories.Runs, id, queued); err != nil {
					return err
				}
				_, err := repositories.Runs.Move(ctx, id, "finishRun", errored)
				return err
			},
		},
		"refused at its intake": {
			line: strings.Repeat("2", 64), becomes: model.RunStateQueued,
			newer: func(id uuid.UUID) error {
				_, err := repositories.Runs.MoveRefused(ctx, id, queued, errored)
				return err
			},
		},
	} {
		// the older request commits only after the newer run has had its intake
		var older *model.Run
		require.NoError(t, database.InTransaction(ctx, pool, func(transaction pgx.Tx) error {
			older = request(livewire.WithTransaction(ctx, transaction), test.line)
			return test.newer(request(ctx, test.line).ID)
		}), name)

		moved, err := queueIn(ctx, repositories.Runs, older.ID, queued)

		require.NoError(t, err, name)
		require.Equal(t, test.becomes, moved.State, name)
	}
}
