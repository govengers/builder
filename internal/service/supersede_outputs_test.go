package service_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// A part with outputs that ends while a newer run of its split run's line is queued (B140, B142):
// neither transaction is aborted.
func TestAPartWithOutputsEndsWhileItsLineIsQueuedAgain(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint", Outputs: []string{"cover.out"}}, api.RecipePart{Name: "test"})
	line := strings.Repeat("d", 64)
	request := func() uuid.UUID {
		requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Line: &line}, nil)
		require.NoError(t, err)
		return requested.ID
	}
	queue := func(ctx context.Context, id uuid.UUID) error {
		_, err := application.Runs.Queue(ctx, id, model.Snapshot{Commit: commit, Tree: commit}, model.TreeTotals{Files: 1}, model.Stages{})
		return err
	}
	start := func(run uuid.UUID) uuid.UUID {
		part := partsOfRun(t, application, run)["lint"]
		_, err := application.Runs.Start(t.Context(), part.ID, model.Start{
			ImageDigest: "sha256:" + strings.Repeat("0", 64), Tree: commit, WorkspaceCommit: commit, ExecutionPolicy: "sha256:" + strings.Repeat("1", 64),
		}, model.Stages{})
		require.NoError(t, err)
		return part.ID
	}
	// two running split runs of the line, each with a started part
	first, second, third := request(), request(), request()
	require.NoError(t, queue(t.Context(), first))
	running := start(first)
	require.NoError(t, queue(t.Context(), second))
	start(second)
	waiting := func(count int) {
		require.Eventually(t, func() bool {
			var waiting int
			err := application.Pool.QueryRow(context.WithoutCancel(t.Context()), "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'").Scan(&waiting)
			return err == nil && waiting >= count
		}, 15*time.Second, 10*time.Millisecond)
	}
	// holds the part's finish between its move and the write of its files' manifest
	files, err := application.Pool.Begin(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = files.Rollback(context.WithoutCancel(t.Context())) }) // else a failure hangs the test
	_, err = files.Exec(t.Context(), "LOCK TABLE run_blobs IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)
	queued, finished := make(chan error, 1), make(chan error, 1)
	require.NoError(t, database.InTransaction(t.Context(), application.Pool, func(transaction pgx.Tx) error {
		// holds the queue between its lock of the older split runs and its lock of their parts
		if _, err := transaction.Exec(t.Context(), "SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", second); err != nil {
			return err
		}
		go func() {
			exit := 0
			_, err := application.Runs.Finish(context.WithoutCancel(t.Context()), running, model.Outcome{Verdict: model.VerdictGreen, ExitCode: &exit}, model.Stages{})
			finished <- err
		}()
		waiting(1)
		go func() { queued <- queue(context.WithoutCancel(t.Context()), third) }()
		waiting(2)
		return nil
	}))
	// the queue is through, or it waits for the part
	require.Eventually(t, func() bool {
		var blocked int
		err := application.Pool.QueryRow(context.WithoutCancel(t.Context()), "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'").Scan(&blocked)
		return len(queued) == 1 || err == nil && blocked >= 2
	}, 15*time.Second, 10*time.Millisecond)
	require.NoError(t, files.Rollback(t.Context()))

	assert.NoError(t, testapplication.Receive(t, queued, testapplication.AwaitDeadline, "the newer queue"))
	assert.NoError(t, testapplication.Receive(t, finished, testapplication.AwaitDeadline, "the part's finish"))
}
