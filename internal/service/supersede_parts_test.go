package service_test

import (
	"context"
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

// abortFirstQueue makes the next queue of a run fail as PostgreSQL's victim of a deadlock does,
// at its audit row, after everything it wrote. A real cycle would leave the choice of the victim
// to the time each side starts to wait. The sequence survives the rollback, so only one try fails.
func abortFirstQueue(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	_, err := pool.Exec(t.Context(), `
		CREATE SEQUENCE queue_tries;
		CREATE FUNCTION abort_first_queue() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF nextval('queue_tries') = 1 THEN
				RAISE EXCEPTION 'deadlock detected' USING ERRCODE = 'deadlock_detected';
			END IF;
			RETURN NEW;
		END $$;
		CREATE TRIGGER abort_first_queue BEFORE INSERT ON livewire_audit
			FOR EACH ROW WHEN (NEW.mutation = 'queueRun') EXECUTE FUNCTION abort_first_queue();`)
	require.NoError(t, err)
}

// A queue that PostgreSQL aborts to break a deadlock is tried once more, so a push does not fail
// for it.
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
	queue := func(id uuid.UUID) error {
		_, err := application.Runs.Queue(t.Context(), id, model.Snapshot{Commit: commit, Tree: commit}, model.TreeTotals{Files: 1}, model.Stages{})
		return err
	}
	older, newer := request(), request()
	require.NoError(t, queue(older))
	abortFirstQueue(t, application.Pool)

	require.NoError(t, queue(newer))

	stored, err := application.Runs.ByID(t.Context(), newer)
	require.NoError(t, err)
	require.Equal(t, model.RunStateRunning, stored.State)
	replaced, err := application.Runs.ByID(t.Context(), older)
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, replaced.State)
}

// The audit row of a queue that was tried again names only what the try that committed replaced:
// the older run here is cancelled between the two tries.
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
	abortFirstQueue(t, application.Pool)
	// the second try stops where it writes its run, before it looks for what it replaces
	_, err := application.Pool.Exec(t.Context(), `
		CREATE FUNCTION hold_second_queue() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF (SELECT is_called FROM queue_tries) THEN
				PERFORM pg_advisory_xact_lock(1);
			END IF;
			RETURN NEW;
		END $$;
		CREATE TRIGGER hold_second_queue BEFORE UPDATE ON runs
			FOR EACH ROW WHEN (NEW.id = '`+newer.String()+`') EXECUTE FUNCTION hold_second_queue();`)
	require.NoError(t, err)
	queued := make(chan error, 1)
	require.NoError(t, database.InTransaction(t.Context(), application.Pool, func(transaction pgx.Tx) error {
		if _, err := transaction.Exec(t.Context(), "SELECT pg_advisory_xact_lock(1)"); err != nil {
			return err
		}
		go func() {
			_, err := application.Runs.Queue(context.WithoutCancel(t.Context()), newer, model.Snapshot{Commit: commit, Tree: commit}, model.TreeTotals{Files: 1}, model.Stages{})
			queued <- err
		}()
		require.Eventually(t, func() bool {
			var waiting int
			err := application.Pool.QueryRow(context.WithoutCancel(t.Context()), "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event = 'advisory'").Scan(&waiting)
			return err == nil && waiting > 0
		}, testapplication.AwaitDeadline, 20*time.Millisecond)
		_, err := application.Runs.Abort(t.Context(), older, "cancelled by the test")
		return err
	}))
	require.NoError(t, testapplication.Receive(t, queued, testapplication.AwaitDeadline, "the newer queue"))

	var audit string
	require.NoError(t, application.Pool.QueryRow(t.Context(),
		"SELECT parameters::text FROM livewire_audit WHERE mutation = 'queueRun' AND parameters->>'id' = $1", newer.String()).Scan(&audit))
	require.NotContains(t, audit, older.String())
}
