package service_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/govengers/livewire"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// A split run is replaced by a newer run of its line while none of its parts has started, its
// open parts with it; once one has, it is left to end (B142).
func TestASplitRunIsReplacedOnlyBeforeItsPartsStart(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	projectID, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	caller := testapplication.NewCheckout(t)
	caller.Git("fetch", "--quiet", application.Execution.Remote.Path(projectID), "refs/bases/seed")
	line := strings.Repeat("a", 64)
	// take requests a run of the line, pushes to its ref and takes the push, as the remote would
	take := func() *model.Run {
		requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Line: &line}, nil)
		require.NoError(t, err)
		caller.Git("push", "--quiet", application.Execution.Remote.Path(projectID), commit+":"+requested.RefName)
		waiting, err := application.Runs.ByID(t.Context(), requested.ID)
		require.NoError(t, err)
		taken, err := application.Execution.Intake.Reconcile(t.Context(), *waiting)
		require.NoError(t, err)
		require.True(t, taken.Decided())
		run, err := application.Runs.ByID(t.Context(), requested.ID)
		require.NoError(t, err)
		require.Equal(t, model.RunStateRunning, run.State)
		return run
	}
	stored := func(run *model.Run) model.Run {
		current, err := application.Runs.ByID(t.Context(), run.ID)
		require.NoError(t, err)
		return *current
	}

	unstarted := take()
	started := take()

	require.Equal(t, model.RunStateCancelled, stored(unstarted).State)
	require.Equal(t, model.SummarySuperseded(started.ID), stored(unstarted).Summary)
	for _, part := range partsOfRun(t, application, unstarted.ID) {
		require.Equal(t, model.RunStateCancelled, part.State)
		require.Equal(t, model.SummaryParentEnded(stored(unstarted)), part.Summary)
	}

	_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET started_at = clock_timestamp() WHERE parent_run = $1 AND part = 'lint'", started.ID)
	require.NoError(t, err)
	take()

	require.Equal(t, model.RunStateRunning, stored(started).State)
	for _, part := range partsOfRun(t, application, started.ID) {
		require.Equal(t, model.RunStateQueued, part.State)
	}
}

// A cancel of a split run and then of a part, in one transaction, and a newer run's queue that
// replaces it take their row locks in one order: neither is aborted for a deadlock (B142).
func TestACancelOfASplitRunAndItsPartDoesNotDeadlockWithItsReplacement(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	line := strings.Repeat("b", 64)
	request := func() uuid.UUID {
		requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Line: &line}, nil)
		require.NoError(t, err)
		return requested.ID
	}
	queue := func(ctx context.Context, id uuid.UUID) error {
		_, err := application.Runs.Queue(ctx, id, model.Snapshot{Commit: commit, Tree: commit}, model.TreeTotals{Files: 1}, model.Stages{})
		return err
	}
	older, newer := request(), request()
	require.NoError(t, queue(t.Context(), older))
	parts, err := application.Runs.Parts(t.Context(), older)
	require.NoError(t, err)
	cancel := func(ctx context.Context, id uuid.UUID) error {
		_, err := application.Runs.Abort(ctx, id, "cancelled by the test")
		return err
	}
	replaced := make(chan error, 1)
	require.NoError(t, database.InTransaction(t.Context(), application.Pool, func(transaction pgx.Tx) error {
		held := livewire.WithTransaction(t.Context(), transaction)
		if err := cancel(held, older); err != nil {
			return err
		}
		go func() { replaced <- queue(context.WithoutCancel(t.Context()), newer) }()
		require.Eventually(t, func() bool {
			var waiting int
			err := application.Pool.QueryRow(context.WithoutCancel(t.Context()), "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'").Scan(&waiting)
			return err == nil && waiting > 0
		}, testapplication.AwaitDeadline, 20*time.Millisecond)
		return cancel(held, parts[0].ID)
	}))

	require.NoError(t, testapplication.Receive(t, replaced, testapplication.AwaitDeadline, "the newer queue"))
	stored, err := application.Runs.ByID(t.Context(), newer)
	require.NoError(t, err)
	require.Equal(t, model.RunStateRunning, stored.State)
}

// A part's end writes its row twice, the run and then its files' manifest, and the second write
// takes a key share of the split run's row: the queue of a newer run of the line, which holds
// that row while it waits for the part's, does not refuse it (B142).
func TestAPartWrittenTwiceDoesNotDeadlockWithItsRunsReplacement(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	line := strings.Repeat("c", 64)
	request := func() uuid.UUID {
		requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Line: &line}, nil)
		require.NoError(t, err)
		return requested.ID
	}
	queue := func(ctx context.Context, id uuid.UUID) error {
		_, err := application.Runs.Queue(ctx, id, model.Snapshot{Commit: commit, Tree: commit}, model.TreeTotals{Files: 1}, model.Stages{})
		return err
	}
	older, newer := request(), request()
	require.NoError(t, queue(t.Context(), older))
	parts, err := application.Runs.Parts(t.Context(), older)
	require.NoError(t, err)
	replaced := make(chan error, 1)
	require.NoError(t, database.InTransaction(t.Context(), application.Pool, func(transaction pgx.Tx) error {
		write := func() error {
			_, err := transaction.Exec(t.Context(), "UPDATE runs SET files_manifest = 'manifest' WHERE id = $1", parts[0].ID)
			return err
		}
		if err := write(); err != nil {
			return err
		}
		go func() { replaced <- queue(context.WithoutCancel(t.Context()), newer) }()
		require.Eventually(t, func() bool {
			var waiting int
			err := application.Pool.QueryRow(context.WithoutCancel(t.Context()), "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'").Scan(&waiting)
			return err == nil && waiting > 0
		}, testapplication.AwaitDeadline, 20*time.Millisecond)
		return write()
	}))

	require.NoError(t, testapplication.Receive(t, replaced, testapplication.AwaitDeadline, "the newer queue"))
	stored, err := application.Runs.ByID(t.Context(), newer)
	require.NoError(t, err)
	require.Equal(t, model.RunStateRunning, stored.State)
}

// A queue that PostgreSQL aborts to break a deadlock is tried once more, so a push does not fail
// for it: the transaction here asks for the split run the queue holds while the queue waits for
// its part.
func TestAQueueAbortedForADeadlockIsTriedAgain(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	line := strings.Repeat("e", 64)
	request := func() uuid.UUID {
		requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Line: &line}, nil)
		require.NoError(t, err)
		return requested.ID
	}
	queue := func(ctx context.Context, id uuid.UUID) error {
		_, err := application.Runs.Queue(ctx, id, model.Snapshot{Commit: commit, Tree: commit}, model.TreeTotals{Files: 1}, model.Stages{})
		return err
	}
	older, newer := request(), request()
	require.NoError(t, queue(t.Context(), older))
	parts, err := application.Runs.Parts(t.Context(), older)
	require.NoError(t, err)
	replaced := make(chan error, 1)
	require.NoError(t, database.InTransaction(t.Context(), application.Pool, func(transaction pgx.Tx) error {
		if _, err := transaction.Exec(t.Context(), "SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", parts[0].ID); err != nil {
			return err
		}
		go func() { replaced <- queue(context.WithoutCancel(t.Context()), newer) }()
		require.Eventually(t, func() bool {
			var waiting int
			err := application.Pool.QueryRow(context.WithoutCancel(t.Context()), "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'").Scan(&waiting)
			return err == nil && waiting > 0
		}, testapplication.AwaitDeadline, 20*time.Millisecond)
		// the queue waited first, so its deadlock check finds the cycle and it is the one aborted
		_, err := transaction.Exec(t.Context(), "SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", older)
		return err
	}))

	require.NoError(t, testapplication.Receive(t, replaced, testapplication.AwaitDeadline, "the newer queue"))
	stored, err := application.Runs.ByID(t.Context(), newer)
	require.NoError(t, err)
	require.Equal(t, model.RunStateRunning, stored.State)
}

// The audit row of a queue that was tried again names only what the try that committed replaced:
// the older run here is cancelled by the transaction the first try is aborted for.
func TestAQueueTriedAgainAuditsOnlyWhatItReplaced(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	line := strings.Repeat("f", 64)
	request := func() uuid.UUID {
		requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Line: &line}, nil)
		require.NoError(t, err)
		return requested.ID
	}
	older, newer := request(), request()
	queued := make(chan error, 1)
	require.NoError(t, database.InTransaction(t.Context(), application.Pool, func(transaction pgx.Tx) error {
		if _, err := transaction.Exec(t.Context(), "LOCK TABLE livewire_audit IN SHARE MODE"); err != nil {
			return err
		}
		go func() {
			_, err := application.Runs.Queue(context.WithoutCancel(t.Context()), newer, model.Snapshot{Commit: commit, Tree: commit}, model.TreeTotals{Files: 1}, model.Stages{})
			queued <- err
		}()
		require.Eventually(t, func() bool {
			var waiting int
			err := application.Pool.QueryRow(context.WithoutCancel(t.Context()), "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'").Scan(&waiting)
			return err == nil && waiting > 0
		}, testapplication.AwaitDeadline, 20*time.Millisecond)
		// the queue has replaced the older run and waits to audit it: this cancel closes the cycle
		_, err := application.Runs.Abort(livewire.WithTransaction(t.Context(), transaction), older, "cancelled by the test")
		return err
	}))
	require.NoError(t, testapplication.Receive(t, queued, testapplication.AwaitDeadline, "the newer queue"))

	var audit string
	require.NoError(t, application.Pool.QueryRow(t.Context(),
		"SELECT parameters::text FROM livewire_audit WHERE mutation = 'queueRun' AND parameters->>'id' = $1", newer.String()).Scan(&audit))
	require.NotContains(t, audit, older.String())
}
